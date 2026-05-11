#!/usr/bin/env python3
"""
db/mongo_setup.py
Real-Time Crime Analytics & Intelligent Alert System

Creates MongoDB collections, indexes, and TTL policies for the
crime_analytics database.  Safe to run multiple times (idempotent).

Usage:
    python3 db/mongo_setup.py

Environment variables (override config.yaml values):
    MONGO_URI      Full MongoDB URI, e.g. mongodb://mongo:27017
    MONGO_HOST     Host only (used if MONGO_URI is not set)
    MONGO_PORT     Port (default 27017)
    MONGO_DB       Database name (default crime_analytics)

Config file (config/config.yaml) is read as a fallback when env
vars are not set.
"""

import os
import sys
import textwrap
from pathlib import Path

# ---------------------------------------------------------------------------
# Dependency check
# ---------------------------------------------------------------------------
try:
    import pymongo
    from pymongo import MongoClient, ASCENDING, DESCENDING
    from pymongo.errors import CollectionInvalid, OperationFailure
except ImportError:
    sys.exit(
        "pymongo is not installed.  Run: pip install pymongo\n"
        "Or inside Docker the requirements.txt handles this automatically."
    )

# ---------------------------------------------------------------------------
# Config loading (yaml optional; env vars always win)
# ---------------------------------------------------------------------------

def _load_yaml_config() -> dict:
    """Load config/config.yaml relative to the project root.  Returns empty
    dict if the file is missing or pyyaml is not installed."""
    try:
        import yaml
    except ImportError:
        return {}

    # Walk up from this file's directory to find config/config.yaml
    search_dir = Path(__file__).resolve().parent
    for _ in range(4):  # search up to 4 levels up
        candidate = search_dir / "config" / "config.yaml"
        if candidate.exists():
            with candidate.open() as fh:
                return yaml.safe_load(fh) or {}
        search_dir = search_dir.parent
    return {}


def _resolve_connection_params() -> tuple[str, str]:
    """Return (mongo_uri, database_name) resolved from env > config.yaml > defaults.

    Looks for the canonical `mongo:` block in config.yaml; falls back to the
    legacy `mongodb:` block for backwards compatibility.
    """
    cfg = _load_yaml_config()
    mongo_cfg = cfg.get("mongo") or cfg.get("mongodb") or {}

    # Database name
    db_name = (
        os.environ.get("MONGO_DB")
        or mongo_cfg.get("database")
        or "crime_analytics"
    )

    # URI takes precedence over host/port
    uri = os.environ.get("MONGO_URI") or mongo_cfg.get("uri")
    if not uri:
        host = (
            os.environ.get("MONGO_HOST")
            or mongo_cfg.get("host")
            or "localhost"
        )
        port = int(
            os.environ.get("MONGO_PORT")
            or mongo_cfg.get("port")
            or 27017
        )
        uri = f"mongodb://{host}:{port}"

    return uri, db_name


# ---------------------------------------------------------------------------
# Collection + index setup helpers
# ---------------------------------------------------------------------------

def _ensure_collection(db, name: str) -> pymongo.collection.Collection:
    """Create collection if it does not exist; return it either way."""
    if name not in db.list_collection_names():
        db.create_collection(name)
        print(f"  [create] collection '{name}' created")
    else:
        print(f"  [exists] collection '{name}' already exists")
    return db[name]


def _create_index_safe(
    collection: pymongo.collection.Collection,
    keys: list,
    **kwargs,
) -> str | None:
    """Create an index, ignoring harmless 'already exists' errors.
    Returns the index name on success, None if skipped."""
    try:
        name = collection.create_index(keys, **kwargs)
        return name
    except OperationFailure as exc:
        # Code 85: IndexOptionsConflict -- same keys, different options (not safe to ignore)
        # Code 86: IndexKeySpecsConflict -- treated as already existing
        if exc.code in (85, 86) or "already exists" in str(exc).lower():
            return None
        raise


# ---------------------------------------------------------------------------
# Main setup
# ---------------------------------------------------------------------------

def setup_mongodb(uri: str, db_name: str) -> None:
    print(f"\nConnecting to MongoDB at {uri} ...")
    client = MongoClient(uri, serverSelectionTimeoutMS=10_000)

    # Verify connectivity
    try:
        client.admin.command("ping")
        print("  Connection OK")
    except Exception as exc:
        sys.exit(f"  ERROR: Cannot reach MongoDB at {uri}: {exc}")

    db = client[db_name]
    print(f"  Database: {db_name}\n")

    # ------------------------------------------------------------------
    # Collection: alert_logs
    # Stores full alert payloads written by Storm AlertBolt.
    #
    # Document shape (mirrors storm/bolts/alert_bolt.py):
    # {
    #   "alert_id":       "uuid-string",
    #   "district":       "08",          # string (leading-zero safe)
    #   "timestamp":      ISODate,       # when the alert was generated
    #   "event_count":    25,
    #   "threshold":      10,
    #   "severity":       "HIGH",        # LOW | MEDIUM | HIGH | CRITICAL
    #   "window_seconds": 300,
    #   "window": {
    #       "start": ISODate,
    #       "end":   ISODate,
    #       "size_seconds": 300
    #   },
    #   "raw_events": [                  # case numbers that triggered alert
    #       "JG123456", ...
    #   ],
    #   "events": [                      # detail dicts for context
    #       { "case_number": ..., "primary_type": ..., "block": ...,
    #         "latitude": ..., "longitude": ... }
    #   ],
    #   "created_at": ISODate
    # }
    # ------------------------------------------------------------------
    print("--- alert_logs ---")
    alert_logs = _ensure_collection(db, "alert_logs")

    idx = _create_index_safe(
        alert_logs,
        [("district", ASCENDING), ("timestamp", DESCENDING)],
        name="idx_alert_logs_district_ts",
        background=True,
    )
    print(f"  [index] district + timestamp DESC -> {idx or 'already exists'}")

    idx = _create_index_safe(
        alert_logs,
        [("severity", ASCENDING)],
        name="idx_alert_logs_severity",
        background=True,
    )
    print(f"  [index] severity               -> {idx or 'already exists'}")

    idx = _create_index_safe(
        alert_logs,
        [("created_at", DESCENDING)],
        name="idx_alert_logs_created_at",
        background=True,
    )
    print(f"  [index] created_at DESC        -> {idx or 'already exists'}")

    # ------------------------------------------------------------------
    # Collection: raw_events
    # Stores every crime event consumed from Kafka (last 24 h via TTL).
    #
    # Document shape (mirrors kafka/producer.py JSON output):
    # {
    #   "case_number":     "JF123456",
    #   "date":            ISODate,      # original crime timestamp from CSV
    #   "block":           "001XX N STATE ST",
    #   "primary_type":    "BATTERY",
    #   "district":        "08",
    #   "arrest":          false,
    #   "latitude":        41.8827,
    #   "longitude":       -87.6233,
    #   "ingested_at":     ISODate,      # wall-clock ingestion time (TTL field)
    # }
    #
    # TTL strategy: index on "ingested_at" with expireAfterSeconds=86400.
    # MongoDB's TTL monitor removes documents where ingested_at < (NOW - 24h).
    # ------------------------------------------------------------------
    print("\n--- raw_events ---")
    raw_events = _ensure_collection(db, "raw_events")

    idx = _create_index_safe(
        raw_events,
        [("ingested_at", ASCENDING)],
        expireAfterSeconds=86400,
        name="idx_raw_events_ttl",
        background=True,
    )
    print(f"  [TTL index] ingested_at (expire after 86400s) -> {idx or 'already exists'}")

    idx = _create_index_safe(
        raw_events,
        [("case_number", ASCENDING)],
        name="idx_raw_events_case_number",
        background=True,
    )
    print(f"  [index] case_number            -> {idx or 'already exists'}")

    idx = _create_index_safe(
        raw_events,
        [("district", ASCENDING), ("ingested_at", DESCENDING)],
        name="idx_raw_events_district_ts",
        background=True,
    )
    print(f"  [index] district + ingested_at -> {idx or 'already exists'}")

    # ------------------------------------------------------------------
    # Collection: correlations_full
    # Overflow store for correlation payloads that are too wide for the
    # relational correlations table (e.g. per-community-area vectors).
    #
    # Document shape:
    # {
    #   "correlation_name": "violence_vs_arrest_rate_by_district",
    #   "computed_at":       ISODate,
    #   "group_by":          "district",
    #   "data_points": [
    #       { "group_value": "08", "metric_a": 0.72, "metric_b": 14.3, ... }
    #   ],
    #   "pearson_r":         0.61,
    #   "extra_json":        { ... }   # arbitrary overflow payload
    # }
    # ------------------------------------------------------------------
    print("\n--- correlations_full ---")
    correlations_full = _ensure_collection(db, "correlations_full")

    idx = _create_index_safe(
        correlations_full,
        [("correlation_name", ASCENDING)],
        name="idx_corr_full_name",
        background=True,
    )
    print(f"  [index] correlation_name       -> {idx or 'already exists'}")

    idx = _create_index_safe(
        correlations_full,
        [("computed_at", DESCENDING)],
        name="idx_corr_full_computed_at",
        background=True,
    )
    print(f"  [index] computed_at DESC       -> {idx or 'already exists'}")

    # ------------------------------------------------------------------
    # Summary report
    # ------------------------------------------------------------------
    _print_summary(db)

    client.close()
    print("\nMongoDB setup complete.")


def _print_summary(db) -> None:
    """Print a table of collections and their indexes."""
    print("\n" + "=" * 62)
    print(f"  Database: {db.name}")
    print("=" * 62)
    collections = sorted(db.list_collection_names())
    for coll_name in collections:
        coll = db[coll_name]
        indexes = list(coll.list_indexes())
        print(f"\n  Collection: {coll_name}  ({coll.estimated_document_count()} docs)")
        print(f"  {'Name':<40} {'Key'}")
        print(f"  {'-'*40} {'-'*18}")
        for idx in indexes:
            key_str = str(dict(idx["key"]))
            expire = idx.get("expireAfterSeconds")
            ttl_tag = f"  [TTL {expire}s]" if expire is not None else ""
            print(f"  {idx['name']:<40} {key_str}{ttl_tag}")
    print("\n" + "=" * 62)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    mongo_uri, mongo_db = _resolve_connection_params()
    setup_mongodb(mongo_uri, mongo_db)
