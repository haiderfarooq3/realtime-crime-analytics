"""
AlertBolt — persists anomaly alerts to PostgreSQL and MongoDB.

Receives ``"anomaly"`` tuples from AnomalyBolt and writes each one to:

1. **PostgreSQL** ``alerts`` table — one row per alert, matching the DDL in
   ``db/postgres_init.sql``.
2. **MongoDB** ``alert_logs`` collection — one document per alert, including
   the list of recent case numbers from the triggering window.

On any database error the bolt logs the failure and increments an error
counter but does NOT re-raise — the topology keeps running.  Failed alerts
are written to a ``dead_letter`` logger for offline analysis.
"""

from __future__ import annotations

import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg2
import psycopg2.extras

from storm.utils.base_bolt import BaseBolt
from storm.utils.db_clients import get_postgres_conn, get_mongo_client

logger = logging.getLogger(__name__)
dead_letter_logger = logging.getLogger("storm.dead_letter")


class AlertBolt(BaseBolt):
    """Write anomaly alerts to both PostgreSQL and MongoDB.

    Both writes happen synchronously inside ``process()``.  If the Postgres
    write succeeds but Mongo fails (or vice versa), the error is logged and
    the topology continues — partial persistence is acceptable for a
    student project under development.  A production system would use a
    distributed transaction or an outbox pattern.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__("AlertBolt")
        self._config = config

        storm_cfg = config.get("storm", {})
        window_cfg = storm_cfg.get("window", {})
        self._window_seconds: int = int(window_cfg.get("size_seconds", 300))

        # Pre-read collection / table names from config
        mongo_cfg = config.get("mongo", {})
        pg_cfg = config.get("postgres", {})
        self._alert_collection: str = mongo_cfg.get(
            "alert_logs_collection", "alert_logs"
        )
        self._alerts_table: str = pg_cfg.get("alerts_table", "alerts")

        logger.info(
            "AlertBolt: pg_table=%s mongo_collection=%s",
            self._alerts_table,
            self._alert_collection,
        )

    # ------------------------------------------------------------------
    # BaseBolt interface
    # ------------------------------------------------------------------

    def process(self, tuple_: dict[str, Any]) -> list[dict[str, Any]]:
        """Persist an anomaly tuple to PostgreSQL and MongoDB independently.

        The two writes are isolated: a Postgres failure must not skip the Mongo
        write, and vice versa. Each store is responsible for its own retry and
        dead-letter logging.

        Args:
            tuple_: An ``"anomaly"`` dict with keys: ``district``, ``count``,
                ``threshold``, ``timestamp``, ``severity``, ``window_start``,
                ``window_end``, ``baseline``, ``recent_events``.

        Returns:
            Always an empty list — AlertBolt is a sink with no downstream.
        """
        self._inc_processed()
        try:
            alert = self._build_alert(tuple_)
        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.error(
                "AlertBolt: failed to construct alert — %s", exc, exc_info=True
            )
            dead_letter_logger.error(
                "DEAD_LETTER alert_build tuple=%r error=%s", tuple_, exc
            )
            return []

        # Independent writes — each one catches its own exception so a
        # Postgres failure does not skip the Mongo write (and vice versa).
        try:
            self._write_postgres(alert)
        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.error("AlertBolt: PostgreSQL pathway crashed — %s", exc, exc_info=True)
        try:
            self._write_mongo(alert)
        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.error("AlertBolt: MongoDB pathway crashed — %s", exc, exc_info=True)
        return []

    # ------------------------------------------------------------------
    # Alert construction
    # ------------------------------------------------------------------

    def _build_alert(self, tuple_: dict[str, Any]) -> dict[str, Any]:
        """Assemble a unified alert dict from an anomaly tuple."""
        now_utc = datetime.now(tz=timezone.utc)
        now_iso = now_utc.isoformat()

        # district is a TEXT column in Postgres — preserve it as a string so
        # leading-zero codes ("01", "08") survive the round-trip.
        district_str = str(tuple_.get("district", "UNKNOWN"))

        recent_events: list[dict[str, Any]] = tuple_.get("recent_events", [])
        case_numbers = [
            ev.get("case_number") for ev in recent_events if ev.get("case_number")
        ]

        # Convert epoch floats from WindowBolt into timezone-aware datetimes
        # so psycopg2 can bind them to TIMESTAMPTZ columns directly.
        ws_epoch = float(tuple_.get("window_start", 0.0))
        we_epoch = float(tuple_.get("window_end", 0.0))
        window_start_dt = (
            datetime.fromtimestamp(ws_epoch, tz=timezone.utc) if ws_epoch > 0 else None
        )
        window_end_dt = (
            datetime.fromtimestamp(we_epoch, tz=timezone.utc) if we_epoch > 0 else None
        )

        # alert_timestamp: prefer tuple's timestamp if it's a real datetime/iso,
        # otherwise fall back to wall clock.
        ts_raw = tuple_.get("timestamp")
        if isinstance(ts_raw, datetime):
            alert_ts = ts_raw if ts_raw.tzinfo else ts_raw.replace(tzinfo=timezone.utc)
        else:
            alert_ts = now_utc

        return {
            "alert_id": str(uuid.uuid4()),
            "district": district_str,
            "district_str": district_str,
            "alert_timestamp": alert_ts,        # tz-aware datetime for psycopg2
            "timestamp": str(ts_raw) if ts_raw else now_iso,  # ISO string for Mongo
            "event_count": int(tuple_.get("count", 0)),
            "threshold": int(tuple_.get("threshold", 0)),
            "severity": str(tuple_.get("severity", "LOW")),
            "baseline": float(tuple_.get("baseline", 0.0)),
            "window_start": window_start_dt,    # tz-aware datetime or None
            "window_end": window_end_dt,
            "window_seconds": self._window_seconds,
            "recent_events": recent_events,
            "case_numbers": case_numbers,
            "created_at": now_iso,
        }

    # ------------------------------------------------------------------
    # PostgreSQL write
    # ------------------------------------------------------------------

    def _write_postgres(self, alert: dict[str, Any]) -> None:
        """Insert one row into the ``alerts`` table.

        Schema (from db/postgres_init.sql):
            id, district, alert_timestamp, event_count, threshold,
            severity, window_seconds, baseline, window_start, window_end,
            message, created_at
        """
        from psycopg2 import sql as pg_sql  # local import to keep top imports tidy

        # Use psycopg2.sql.Identifier so the table name is properly quoted.
        query = pg_sql.SQL(
            "INSERT INTO {table} "
            "(district, alert_timestamp, event_count, threshold, "
            " severity, window_seconds, baseline, window_start, window_end, message) "
            "VALUES "
            "(%(district)s, %(alert_timestamp)s, %(event_count)s, "
            " %(threshold)s, %(severity)s, %(window_seconds)s, "
            " %(baseline)s, %(window_start)s, %(window_end)s, %(message)s)"
        ).format(table=pg_sql.Identifier(self._alerts_table))

        message = (
            f"Anomaly in district {alert['district_str']}: "
            f"{alert['event_count']} events in {alert['window_seconds']}s "
            f"(threshold {alert['threshold']}, severity {alert['severity']})"
        )
        params = {
            "district": alert["district"],
            "alert_timestamp": alert["alert_timestamp"],
            "event_count": alert["event_count"],
            "threshold": alert["threshold"],
            "severity": alert["severity"],
            "window_seconds": alert["window_seconds"],
            "baseline": alert["baseline"],
            "window_start": alert["window_start"],
            "window_end": alert["window_end"],
            "message": message,
        }
        # Capture the connection reference once so rollback targets the same one.
        conn = get_postgres_conn(self._config)
        try:
            with conn.cursor() as cur:
                cur.execute(query, params)
            conn.commit()
            logger.info(
                "AlertBolt: wrote alert to PostgreSQL district=%s severity=%s",
                alert["district_str"],
                alert["severity"],
            )
        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.error(
                "AlertBolt: PostgreSQL write failed — %s. Alert dropped to dead_letter.",
                exc,
                exc_info=True,
            )
            dead_letter_logger.error(
                "DEAD_LETTER pg_write alert_id=%s district=%s error=%s",
                alert["alert_id"],
                alert["district_str"],
                exc,
            )
            # Roll back the SAME connection, not whatever get_postgres_conn returns now.
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------------------------
    # MongoDB write
    # ------------------------------------------------------------------

    def _write_mongo(self, alert: dict[str, Any]) -> None:
        """Insert one document into the ``alert_logs`` collection.

        Document shape (from architecture §2.3):
            alert_id, district, timestamp, event_count, threshold,
            severity, window_seconds, events (list of case-number dicts),
            created_at
        """
        doc = {
            "_id": alert["alert_id"],
            "district": alert["district"],
            "timestamp": alert["timestamp"],
            "event_count": alert["event_count"],
            "threshold": alert["threshold"],
            "severity": alert["severity"],
            "baseline": alert["baseline"],
            "window_start": alert["window_start"],
            "window_end": alert["window_end"],
            "window_seconds": alert["window_seconds"],
            "raw_events": alert["case_numbers"],  # list of CASE_NUMBERs
            "events": [
                {
                    "case_number": ev.get("case_number"),
                    "primary_type": ev.get("primary_type"),
                    "block": ev.get("block"),
                    "latitude": ev.get("latitude"),
                    "longitude": ev.get("longitude"),
                }
                for ev in alert["recent_events"]
            ],
            "created_at": alert["created_at"],
        }
        try:
            db = get_mongo_client(self._config)
            db[self._alert_collection].insert_one(doc)
            logger.info(
                "AlertBolt: wrote alert to MongoDB district=%s severity=%s",
                alert["district_str"],
                alert["severity"],
            )
        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.error(
                "AlertBolt: MongoDB write failed — %s. Alert dropped to dead_letter.",
                exc,
                exc_info=True,
            )
            dead_letter_logger.error(
                "DEAD_LETTER mongo_write alert_id=%s district=%s error=%s",
                alert["alert_id"],
                alert["district_str"],
                exc,
            )
