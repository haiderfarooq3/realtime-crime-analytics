"""
DistrictBolt — tags each parsed crime event with its police district.

Receives ``"parsed"`` stream tuples from ParseBolt and emits
``"district_event"`` tuples keyed by district.  If the district is absent
or cannot be coerced to a string, the event is tagged as ``"UNKNOWN"`` rather
than dropped, ensuring downstream bolts always receive a routing key.
"""

from __future__ import annotations

import logging
from typing import Any

from storm.utils.base_bolt import BaseBolt

logger = logging.getLogger(__name__)


class DistrictBolt(BaseBolt):
    """Route parsed crime events by police district.

    Receives tuples on the ``"parsed"`` stream (produced by ParseBolt) and
    re-emits them on the ``"district_event"`` stream with an explicit
    ``district`` routing key.  Unknown or null districts are mapped to the
    string ``"UNKNOWN"`` so that downstream windowing logic always has a
    non-null grouping key.
    """

    def __init__(self) -> None:
        super().__init__("DistrictBolt")

    # ------------------------------------------------------------------
    # BaseBolt interface
    # ------------------------------------------------------------------

    def process(self, tuple_: dict[str, Any]) -> list[dict[str, Any]]:
        """Tag a parsed event with its district and emit on district_event stream.

        Args:
            tuple_: A ``"parsed"`` stream tuple containing an ``"event"`` key
                with the normalised crime-event dict from ParseBolt.

        Returns:
            A single-element list with the ``"district_event"`` tuple, or an
            empty list if the input tuple is malformed beyond recovery.
        """
        self._inc_processed()
        try:
            event: dict[str, Any] = tuple_.get("event", {})
            if not event:
                self._inc_error()
                logger.warning(
                    "DistrictBolt: received empty or missing 'event' key — dropping"
                )
                return []

            district = self._resolve_district(event)
            out = self._make_tuple(
                "district_event",
                {
                    "district": district,
                    "event": event,
                },
            )
            logger.debug(
                "DistrictBolt: emitting district=%s case_number=%s",
                district,
                event.get("case_number"),
            )
            return [out]

        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.warning(
                "DistrictBolt: unexpected error — dropping tuple. Error: %s",
                exc,
                exc_info=True,
            )
            return []

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_district(event: dict[str, Any]) -> str:
        """Return the district as a canonical string, or ``'UNKNOWN'`` if absent.

        ParseBolt already validates and normalizes the district as a string with
        leading zeros preserved (e.g. ``"08"``). We pass it through unchanged so
        the textual form survives every downstream consumer (Postgres TEXT
        column, Mongo document field, dashboard joins).
        """
        district_raw = event.get("district")
        if district_raw is None:
            return "UNKNOWN"
        s = str(district_raw).strip()
        return s if s else "UNKNOWN"
