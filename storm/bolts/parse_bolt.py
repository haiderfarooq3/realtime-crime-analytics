"""
ParseBolt — deserializes and validates incoming Kafka message payloads.

Each raw message from the KafkaSpout is a dict matching the Kafka envelope
schema (see architecture §4.3).  ParseBolt extracts the ``payload`` field,
validates required fields, coerces types, and emits a ``ParsedTuple`` dict
on the ``"parsed"`` stream.  Malformed records are dropped with a WARN log
and an incremented error counter — they never crash the topology.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from storm.utils.base_bolt import BaseBolt

logger = logging.getLogger(__name__)

# Required fields that must be present and non-empty in the payload section.
_REQUIRED_FIELDS: tuple[str, ...] = ("case_number", "district", "date")


class ParseBolt(BaseBolt):
    """Validate and normalise raw crime-event tuples from the Kafka spout.

    Receives raw dicts that contain a ``"payload"`` key (the Kafka envelope
    format).  Extracts the payload, checks required fields, and emits a
    normalised ``ParsedTuple`` dict.  Records missing required fields or with
    un-parseable types are dropped with a WARN-level log entry.
    """

    def __init__(self) -> None:
        super().__init__("ParseBolt")

    # ------------------------------------------------------------------
    # BaseBolt interface
    # ------------------------------------------------------------------

    def process(self, tuple_: dict[str, Any]) -> list[dict[str, Any]]:
        """Validate a raw Kafka envelope and emit a normalised parsed record.

        Args:
            tuple_: Raw dict from KafkaSpout — expected to have a ``"payload"``
                key containing the crime-event fields.

        Returns:
            A single-element list containing the ``"parsed"`` stream tuple, or
            an empty list if the record is malformed.
        """
        self._inc_processed()
        try:
            record = self._extract_and_validate(tuple_)
            if record is None:
                return []
            out = self._make_tuple("parsed", {"event": record})
            logger.debug(
                "ParseBolt: emitting case_number=%s district=%s",
                record.get("case_number"),
                record.get("district"),
            )
            return [out]

        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.warning(
                "ParseBolt: unexpected error — dropping tuple. Error: %s",
                exc,
                exc_info=True,
            )
            return []

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _extract_and_validate(
        self, raw: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Extract, validate, and coerce the crime-event payload.

        Returns the cleaned record dict, or ``None`` if it must be dropped.
        """
        # Support both the full Kafka envelope {metadata:…, payload:…}
        # and a bare payload dict (useful for unit testing).
        if "payload" in raw:
            payload: dict[str, Any] = raw["payload"]
        else:
            payload = raw

        # ── Required-field validation ──────────────────────────────────
        for field in _REQUIRED_FIELDS:
            val = payload.get(field)
            if val is None or str(val).strip() == "":
                self._inc_error()
                logger.warning(
                    "ParseBolt: dropping record — required field '%s' "
                    "is missing or empty. Record keys: %s",
                    field,
                    list(payload.keys()),
                )
                return None

        # ── Type coercions ──────────────────────────────────────────────
        record: dict[str, Any] = {}

        record["case_number"] = str(payload["case_number"]).strip()

        # district: keep as a normalized STRING to preserve leading zeros
        # (DDL stores `district TEXT`; converting to int would lose "01" → 1).
        # Strip a trailing ".0" that arrives from CSV/JSON float coercion.
        try:
            district_raw = str(payload["district"]).strip()
            if district_raw.endswith(".0"):
                district_raw = district_raw[:-2]
            if not district_raw:
                raise ValueError("empty district")
            # Validate it's numeric-ish without changing the textual form
            int(float(district_raw))
            record["district"] = district_raw
        except (ValueError, TypeError):
            self._inc_error()
            logger.warning(
                "ParseBolt: dropping record %s — district is not a valid code: %r",
                payload.get("case_number"),
                payload.get("district"),
            )
            return None

        # date / timestamp: keep as string; also store epoch float
        date_str = str(payload["date"]).strip()
        record["date"] = date_str
        record["timestamp"] = self._parse_timestamp(date_str)

        # Optional fields — coerce gracefully
        record["block"] = str(payload.get("block", "")).strip() or None
        record["primary_type"] = (
            str(payload.get("primary_type", "")).strip().upper() or None
        )
        record["description"] = str(payload.get("description", "")).strip() or None
        record["arrest"] = bool(payload.get("arrest", False))

        lat = payload.get("latitude")
        lon = payload.get("longitude")
        record["latitude"] = float(lat) if lat is not None else None
        record["longitude"] = float(lon) if lon is not None else None

        record["beat"] = self._safe_int(payload.get("beat"))
        record["ward"] = self._safe_int(payload.get("ward"))
        record["year"] = self._safe_int(payload.get("year"))

        return record

    # ------------------------------------------------------------------
    # Small helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_timestamp(date_str: str) -> float:
        """Attempt to parse a date string to a Unix epoch float.

        Supports:
        - ISO 8601 (``2024-03-15T14:25:00Z``)
        - Chicago Crime CSV format (``03/15/2024 02:25:00 PM``)
        Falls back to the current wall-clock time on failure.
        """
        formats = [
            "%Y-%m-%dT%H:%M:%SZ",
            "%Y-%m-%dT%H:%M:%S",
            "%m/%d/%Y %I:%M:%S %p",
            "%m/%d/%Y %H:%M:%S",
            "%m/%d/%Y",
        ]
        for fmt in formats:
            try:
                dt = datetime.strptime(date_str, fmt)
                return dt.replace(tzinfo=timezone.utc).timestamp()
            except ValueError:
                continue
        logger.debug(
            "ParseBolt: could not parse date string %r; using wall clock", date_str
        )
        import time
        return time.time()

    @staticmethod
    def _safe_int(value: Any) -> int | None:
        if value is None:
            return None
        try:
            return int(float(str(value).strip()))
        except (ValueError, TypeError):
            return None
