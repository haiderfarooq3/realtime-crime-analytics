"""
Database client factories for the Storm topology.

Provides ``get_postgres_conn()`` and ``get_mongo_client()`` which wrap
psycopg2 and pymongo respectively.  Both accept the top-level config dict
and return ready-to-use connections.  A simple module-level cache is used
so that repeated calls within the same process reuse the same connection.
"""

from __future__ import annotations

import logging
import threading
from typing import Any, Optional

import psycopg2
import psycopg2.extras
from pymongo import MongoClient
from pymongo.database import Database

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
# The cached connection is shared across bolt threads (AlertBolt is the only
# writer today, but tests and future bolts may also touch Postgres). All
# access to the cache is guarded by ``_pg_lock`` so the liveness probe and
# reconnect cycle are atomic.

_pg_conn: Optional[psycopg2.extensions.connection] = None
_pg_lock = threading.Lock()


def get_postgres_conn(
    config: dict[str, Any],
) -> psycopg2.extensions.connection:
    """Return a psycopg2 connection, creating one if necessary.

    Thread-safe: the module-level cached connection is protected by a lock so
    multiple bolt threads can call this concurrently without racing on the
    liveness check or the reconnect.

    Args:
        config: Full application config dict (must contain a ``postgres`` key).

    Returns:
        An open psycopg2 connection with autocommit disabled.
    """
    global _pg_conn

    with _pg_lock:
        if _pg_conn is not None:
            try:
                # Fast liveness check — use cursor as context manager so the
                # server-side resources are released after each probe.
                with _pg_conn.cursor() as cur:
                    cur.execute("SELECT 1")
                return _pg_conn
            except Exception:
                logger.warning("Postgres connection stale — reconnecting")
                try:
                    _pg_conn.close()
                except Exception:
                    pass
                _pg_conn = None

        pg_cfg = config["postgres"]
        logger.info(
            "Connecting to PostgreSQL at %s:%s db=%s",
            pg_cfg.get("host", "postgres"),
            pg_cfg.get("port", 5432),
            pg_cfg.get("database", "crime_analytics"),
        )
        _pg_conn = psycopg2.connect(
            host=pg_cfg.get("host", "postgres"),
            port=int(pg_cfg.get("port", 5432)),
            dbname=pg_cfg.get("database", "crime_analytics"),
            user=pg_cfg.get("user", "crime_admin"),
            password=pg_cfg.get("password", "crime_pass"),
            connect_timeout=10,
        )
        _pg_conn.autocommit = False
        return _pg_conn


def reset_postgres_conn() -> None:
    """Close and discard the cached Postgres connection (for testing / cleanup)."""
    global _pg_conn
    with _pg_lock:
        if _pg_conn is not None:
            try:
                _pg_conn.close()
            except Exception:
                pass
            _pg_conn = None


# ---------------------------------------------------------------------------
# MongoDB
# ---------------------------------------------------------------------------

_mongo_client: Optional[MongoClient] = None  # type: ignore[type-arg]


def get_mongo_client(config: dict[str, Any]) -> Database:  # type: ignore[type-arg]
    """Return a pymongo Database object, creating the client if necessary.

    Args:
        config: Full application config dict (must contain a ``mongo`` key).

    Returns:
        A ``pymongo.database.Database`` instance for the configured database.
    """
    global _mongo_client

    if _mongo_client is None:
        mongo_cfg = config["mongo"]
        uri = mongo_cfg.get("uri", "mongodb://mongo:27017")
        logger.info("Connecting to MongoDB at %s", uri)
        _mongo_client = MongoClient(
            uri,
            serverSelectionTimeoutMS=10_000,
            connectTimeoutMS=10_000,
        )

    mongo_cfg = config["mongo"]
    db_name = mongo_cfg.get("database", "crime_analytics")
    return _mongo_client[db_name]


def reset_mongo_client() -> None:
    """Close and discard the cached MongoDB client (for testing / cleanup)."""
    global _mongo_client
    if _mongo_client is not None:
        try:
            _mongo_client.close()
        except Exception:
            pass
        _mongo_client = None
