"""
Kafka Crime Event Producer
==========================
Reads crimes.csv row-by-row and publishes JSON messages to the crime_events Kafka topic.

Usage:
    python kafka/producer.py [--config CONFIG] [--rate RATE] [--limit N]
                             [--start-offset N] [--dry-run]
"""

import argparse
import csv
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

import yaml

# ---------------------------------------------------------------------------
# Embedded sample data used when crimes.csv is absent and --dry-run is active
# ---------------------------------------------------------------------------
_SAMPLE_ROWS = [
    {
        "id": "1", "case_number": "JG100001",
        "date": "2024-03-15T14:23:00.000", "block": "001XX N STATE ST",
        "iucr": "0810", "primary_type": "THEFT", "description": "RETAIL THEFT",
        "location_description": "COMMERCIAL / BUSINESS OFFICE",
        "arrest": "false", "domestic": "false",
        "beat": "0112", "district": "01", "ward": "42",
        "community_area": "32", "fbi_code": "06",
        "x_coordinate": "1176217", "y_coordinate": "1902270",
        "year": "2024", "updated_on": "2024-03-20T15:42:16.000",
        "latitude": "41.8781", "longitude": "-87.6298",
        "location": "(41.8781, -87.6298)",
    },
    {
        "id": "2", "case_number": "JG100002",
        "date": "2024-03-15T15:00:00.000", "block": "046XX S DREXEL BLVD",
        "iucr": "0460", "primary_type": "BATTERY", "description": "SIMPLE",
        "location_description": "APARTMENT",
        "arrest": "true", "domestic": "true",
        "beat": "0222", "district": "002", "ward": "4",
        "community_area": "39", "fbi_code": "08B",
        "x_coordinate": "1183103", "y_coordinate": "1874341",
        "year": "2024", "updated_on": "2024-03-20T15:42:16.000",
        "latitude": "41.8104", "longitude": "-87.6039",
        "location": "(41.8104, -87.6039)",
    },
    {
        "id": "3", "case_number": "JG100003",
        "date": "2024-03-16T09:30:00.000", "block": "010XX W MADISON ST",
        "iucr": "1310", "primary_type": "CRIMINAL DAMAGE",
        "description": "TO PROPERTY",
        "location_description": "STREET",
        "arrest": "false", "domestic": "false",
        "beat": "1111", "district": "011", "ward": "27",
        "community_area": "28", "fbi_code": "14",
        "x_coordinate": "", "y_coordinate": "",
        "year": "2024", "updated_on": "2024-03-20T15:42:16.000",
        "latitude": "", "longitude": "",
        "location": "",
    },
    {
        "id": "4", "case_number": "JG100004",
        "date": "2024-03-16T22:15:00.000", "block": "071XX S STONY ISLAND AVE",
        "iucr": "0110", "primary_type": "HOMICIDE",
        "description": "FIRST DEGREE MURDER",
        "location_description": "STREET",
        "arrest": "false", "domestic": "false",
        "beat": "0323", "district": "003", "ward": "5",
        "community_area": "43", "fbi_code": "01A",
        "x_coordinate": "1187011", "y_coordinate": "1855876",
        "year": "2024", "updated_on": "2024-03-20T15:42:16.000",
        "latitude": "41.7591", "longitude": "-87.5869",
        "location": "(41.7591, -87.5869)",
    },
    {
        "id": "5", "case_number": "JG100005",
        "date": "2024-03-17T08:00:00.000", "block": "055XX N LINCOLN AVE",
        "iucr": "0620", "primary_type": "BURGLARY",
        "description": "UNLAWFUL ENTRY",
        "location_description": "RESIDENCE",
        "arrest": "false", "domestic": "false",
        "beat": "2012", "district": "020", "ward": "40",
        "community_area": "2", "fbi_code": "05",
        "x_coordinate": "1155264", "y_coordinate": "1934912",
        "year": "2024", "updated_on": "2024-03-20T15:42:16.000",
        "latitude": "41.9834", "longitude": "-87.7014",
        "location": "(41.9834, -87.7014)",
    },
]

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

def _configure_logging(level_str: str = "INFO") -> logging.Logger:
    level = getattr(logging, level_str.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    return logging.getLogger("crime.producer")


# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------

_DEFAULT_CONFIG = {
    "kafka": {
        "bootstrap_servers": "localhost:9092",
        "crime_events_topic": "crime_events",
        "producer": {
            "rate_per_second": 1.0,
            "log_every_n": 100,
            "acks": "all",
            "retries": 3,
        },
    },
    "data": {
        "crimes_csv": "data/raw/crimes.csv",
    },
    "logging": {
        "level": "INFO",
    },
}


def _deep_merge(base: dict, override: dict) -> dict:
    """Merge override into base, returning a new dict. Nested dicts are merged recursively."""
    result = base.copy()
    for k, v in override.items():
        if k in result and isinstance(result[k], dict) and isinstance(v, dict):
            result[k] = _deep_merge(result[k], v)
        else:
            result[k] = v
    return result


def load_config(path: str) -> dict:
    """Load config.yaml, merging with defaults for any missing keys."""
    if not os.path.exists(path):
        return _DEFAULT_CONFIG

    with open(path, "r") as fh:
        raw = yaml.safe_load(fh) or {}

    return _deep_merge(_DEFAULT_CONFIG, raw)


def _ensure_config_yaml(path: str, logger: logging.Logger) -> None:
    """Write config/config.yaml with Kafka section if not present."""
    if os.path.exists(path):
        return

    os.makedirs(os.path.dirname(path), exist_ok=True)
    defaults = {
        "kafka": {
            "bootstrap_servers": "localhost:9092",
            "crime_events_topic": "crime_events",
            "producer": {
                "rate_per_second": 1.0,
                "log_every_n": 100,
                "acks": "all",
                "retries": 3,
            },
        },
        "data": {
            "crimes_csv": "data/raw/crimes.csv",
        },
    }
    with open(path, "w") as fh:
        yaml.dump(defaults, fh, default_flow_style=False, sort_keys=False)
    logger.info("Created default config at %s", path)


# ---------------------------------------------------------------------------
# Type coercion helpers
# ---------------------------------------------------------------------------

def _coerce_bool(value: str) -> bool:
    """Coerce various truthy string representations to Python bool."""
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("true", "1", "y", "yes")


def _coerce_float(value: str):
    """Coerce to float; return None on failure."""
    try:
        v = float(value)
        return v if v == v else None  # reject NaN
    except (TypeError, ValueError):
        return None


def _coerce_str(value: str) -> str:
    """Strip whitespace; preserve leading zeros."""
    return str(value).strip() if value is not None else ""


# ---------------------------------------------------------------------------
# Message building
# ---------------------------------------------------------------------------

def build_message(row: dict, source_row: int, source_file: str) -> dict:
    """Build the JSON envelope from a raw CSV row dict."""
    event_timestamp = datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    lat = _coerce_float(row.get("latitude", ""))
    lon = _coerce_float(row.get("longitude", ""))

    msg = {
        "schema_version": "1.0",
        "event_timestamp": event_timestamp,
        "case_number": _coerce_str(row.get("case_number", "")),
        "date": _coerce_str(row.get("date", "")),
        "block": _coerce_str(row.get("block", "")),
        "primary_type": _coerce_str(row.get("primary_type", "")),
        "description": _coerce_str(row.get("description", "")),
        "district": _coerce_str(row.get("district", "")),
        "ward": _coerce_str(row.get("ward", "")),
        "community_area": _coerce_str(row.get("community_area", "")),
        "arrest": _coerce_bool(row.get("arrest", "false")),
        "domestic": _coerce_bool(row.get("domestic", "false")),
        "latitude": lat,
        "longitude": lon,
        "fbi_code": _coerce_str(row.get("fbi_code", "")),
        "iucr": _coerce_str(row.get("iucr", "")),
        "_meta": {
            "source_row": source_row,
            "source_file": source_file,
        },
    }
    return msg


def _validate_row(row: dict, source_row: int, logger: logging.Logger) -> bool:
    """Return False (with WARN log) for malformed rows that must be skipped."""
    case_number = row.get("case_number", "").strip()
    date = row.get("date", "").strip()

    if not case_number:
        logger.warning("Row %d skipped: missing CASE_NUMBER", source_row)
        return False
    if not date:
        logger.warning("Row %d skipped: missing DATE (case_number=%s)", source_row, case_number)
        return False
    return True


# ---------------------------------------------------------------------------
# CrimeProducer class
# ---------------------------------------------------------------------------

class CrimeProducer:
    """Streams crimes.csv to the crime_events Kafka topic."""

    def __init__(self, config: dict, logger: logging.Logger, dry_run: bool = False):
        self.config = config
        self.logger = logger
        self.dry_run = dry_run
        self._producer = None
        self._shutdown_requested = False

        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

    # ------------------------------------------------------------------
    # Signal handling
    # ------------------------------------------------------------------

    def _handle_signal(self, signum, frame):
        self.logger.info("Signal %d received — initiating graceful shutdown", signum)
        self._shutdown_requested = True

    # ------------------------------------------------------------------
    # Kafka producer lifecycle
    # ------------------------------------------------------------------

    def _create_kafka_producer(self, bootstrap_servers: str):
        """Create KafkaProducer with retry on BrokerNotAvailable."""
        from kafka import KafkaProducer
        from kafka.errors import NoBrokersAvailable

        max_attempts = 5
        for attempt in range(1, max_attempts + 1):
            try:
                kafka_cfg = self.config["kafka"].get("producer", {})
                producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8") if k else None,
                    acks=kafka_cfg.get("acks", "all"),
                    retries=int(kafka_cfg.get("retries", 3)),
                    batch_size=16384,
                    linger_ms=10,
                )
                self.logger.info(
                    "Connected to Kafka broker(s): %s", bootstrap_servers
                )
                return producer
            except NoBrokersAvailable:
                if attempt < max_attempts:
                    self.logger.warning(
                        "Broker not available (attempt %d/%d). Retrying in 5s...",
                        attempt, max_attempts,
                    )
                    time.sleep(5)
                else:
                    self.logger.error(
                        "Could not connect to Kafka after %d attempts. Exiting.",
                        max_attempts,
                    )
                    sys.exit(1)

    def _close(self):
        if self._producer is not None:
            self.logger.info("Flushing and closing Kafka producer...")
            try:
                self._producer.flush(timeout=10)
            except Exception as exc:
                self.logger.warning("Flush error on close: %s", exc)
            try:
                self._producer.close(timeout=10)
            except Exception as exc:
                self.logger.warning("Close error: %s", exc)
            self._producer = None

    # ------------------------------------------------------------------
    # Send with retry
    # ------------------------------------------------------------------

    def _send(self, topic: str, key: str, message: dict) -> bool:
        """Send one message; retry once on KafkaError. Returns True on success."""
        from kafka.errors import KafkaError

        for attempt in range(1, 3):  # 1 send + 1 retry
            try:
                future = self._producer.send(topic, key=key, value=message)
                future.get(timeout=10)
                return True
            except KafkaError as exc:
                self.logger.error(
                    "KafkaError on send (attempt %d/2): %s", attempt, exc
                )
                if attempt == 1:
                    try:
                        self._producer.flush(timeout=5)
                    except Exception:
                        pass
            except Exception as exc:
                self.logger.error("Unexpected send error (attempt %d/2): %s", attempt, exc)
                break
        return False

    # ------------------------------------------------------------------
    # Main run loop
    # ------------------------------------------------------------------

    def run(
        self,
        csv_path: str,
        rate: float,
        topic: str,
        bootstrap_servers: str,
        limit: int = None,
        start_offset: int = 0,
    ) -> None:
        """
        Stream crimes.csv row-by-row to Kafka.

        Args:
            csv_path:          Path to crimes.csv
            rate:              Rows per second (float)
            topic:             Kafka topic name
            bootstrap_servers: Kafka broker string
            limit:             Stop after N published messages (None = unlimited)
            start_offset:      Skip first N CSV rows before publishing
        """
        log_every_n = int(
            self.config["kafka"].get("producer", {}).get("log_every_n", 100)
        )

        if not self.dry_run:
            self._producer = self._create_kafka_producer(bootstrap_servers)

        # Determine row source
        if not os.path.exists(csv_path):
            if self.dry_run:
                self.logger.warning(
                    "CSV not found at %s — using embedded sample data (dry-run mode)", csv_path
                )
                rows = _SAMPLE_ROWS
                use_sample = True
            else:
                self.logger.error(
                    "CSV file not found: %s\nHint: run scripts/download_data.sh first.", csv_path
                )
                self._close()
                sys.exit(2)
        else:
            rows = None
            use_sample = False

        sleep_interval = 1.0 / rate if rate > 0 else 0.0
        published = 0
        skipped = 0
        csv_row_index = 0  # counts ALL rows in the file (0-based after header)

        try:
            if use_sample:
                published, skipped = self._stream_rows(
                    _SAMPLE_ROWS, csv_path, topic,
                    sleep_interval, limit, start_offset, log_every_n,
                    published, skipped,
                )
            else:
                with open(csv_path, newline="", encoding="utf-8", errors="replace") as fh:
                    reader = csv.DictReader(fh)
                    published, skipped = self._stream_rows(
                        reader, csv_path, topic,
                        sleep_interval, limit, start_offset, log_every_n,
                        0, 0,
                    )
        except KeyboardInterrupt:
            pass
        finally:
            self._close()

        self.logger.info("Producer finished. Published: %d, Skipped: %d", published, skipped)

    def _stream_rows(
        self,
        row_iter,
        csv_path: str,
        topic: str,
        sleep_interval: float,
        limit,
        start_offset: int,
        log_every_n: int,
        published: int,
        skipped: int,
    ) -> tuple:
        """Inner loop — shared between real CSV reader and embedded sample list.

        Returns:
            (published, skipped) counts.
        """
        for csv_row_index, row in enumerate(row_iter):
            if self._shutdown_requested:
                self.logger.info("Shutdown requested — stopping after row %d", csv_row_index)
                break

            # Skip rows before start_offset
            if csv_row_index < start_offset:
                continue

            # Validate required fields
            if not _validate_row(row, csv_row_index, self.logger):
                skipped += 1
                continue

            # Build message envelope
            try:
                message = build_message(row, csv_row_index, csv_path)
            except Exception as exc:
                self.logger.warning("Row %d: message build error (%s) — skipping", csv_row_index, exc)
                skipped += 1
                continue

            case_number = message["case_number"]

            if self.dry_run:
                self.logger.info(
                    "[DRY-RUN] Would publish row=%d key=%s topic=%s msg=%s",
                    csv_row_index, case_number, topic,
                    json.dumps(message, indent=None)[:120] + "...",
                )
                published += 1
            else:
                success = self._send(topic, case_number, message)
                if success:
                    published += 1
                else:
                    # Don't count failed sends toward `published` (the limit
                    # cap counts real throughput) and don't double-count them
                    # against `skipped` either; they're tracked by the warning
                    # logger plus the producer's internal retry counter.
                    self.logger.warning("Row %d: send failed, continuing", csv_row_index)

            if published % log_every_n == 0:
                self.logger.info(
                    "Published %d rows (last case_number=%s)", published, case_number
                )

            if limit is not None and published >= limit:
                self.logger.info("Reached --limit %d — stopping", limit)
                break

            if sleep_interval > 0:
                time.sleep(sleep_interval)

        return published, skipped


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kafka Crime Event Producer — streams crimes.csv to crime_events topic",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/config.yaml",
        help="Path to config.yaml",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Override producer.rate_per_second from config",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        metavar="N",
        help="Stop after N published messages (useful for testing)",
    )
    parser.add_argument(
        "--start-offset",
        type=int,
        default=0,
        metavar="N",
        help="Skip first N rows of CSV before publishing (useful for resuming demos)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log what would be sent without actually publishing to Kafka",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()

    # Ensure config exists (write defaults if not)
    _ensure_config_yaml(args.config, logging.getLogger("crime.producer.init"))

    config = load_config(args.config)

    logger = _configure_logging(
        config.get("logging", {}).get("level", "INFO")
    )

    # Resolve settings — CLI flags override config
    kafka_cfg = config.get("kafka", {})
    bootstrap_servers = kafka_cfg.get("bootstrap_servers", "localhost:9092")
    topic = kafka_cfg.get("crime_events_topic", "crime_events")
    rate = args.rate if args.rate is not None else float(
        kafka_cfg.get("producer", {}).get("rate_per_second", 1.0)
    )
    csv_path = config.get("data", {}).get("crimes_csv", "data/raw/crimes.csv")

    logger.info(
        "Starting producer | topic=%s broker=%s rate=%.2f/s dry_run=%s limit=%s start_offset=%d",
        topic, bootstrap_servers, rate, args.dry_run, args.limit, args.start_offset,
    )

    producer = CrimeProducer(config=config, logger=logger, dry_run=args.dry_run)
    producer.run(
        csv_path=csv_path,
        rate=rate,
        topic=topic,
        bootstrap_servers=bootstrap_servers,
        limit=args.limit,
        start_offset=args.start_offset,
    )

    sys.exit(0)


if __name__ == "__main__":
    main()
