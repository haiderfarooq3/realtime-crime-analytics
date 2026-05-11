"""
AnomalyBolt — compares window counts against configurable thresholds.

Receives ``"window_count"`` tuples from WindowBolt and emits an
``"anomaly"`` tuple whenever the event count for a district exceeds the
configured threshold.  Severity is determined by the ratio of the observed
count to the per-district baseline (or the absolute threshold, whichever is
smaller), following the four-tier scale from architecture §3.5.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any

from storm.utils.base_bolt import BaseBolt

logger = logging.getLogger(__name__)


class AnomalyBolt(BaseBolt):
    """Detect count anomalies in per-district sliding windows.

    Threshold logic (both conditions are evaluated; the higher severity wins):

    * **Absolute threshold**: emit if ``count >= absolute_threshold``
    * **Relative threshold**: emit if ``count >= relative_threshold × baseline``

    Severity tiers (based on the ratio ``count / effective_threshold``):

    * LOW:      1.0× – 1.5× (or ratio 1.0–1.5)
    * MEDIUM:   1.5× – 2.0×
    * HIGH:     2.0× – 3.0×
    * CRITICAL: > 3.0×

    Per-district baselines are maintained internally as a rolling mean
    supplied by WindowBolt.  The AnomalyBolt trusts the ``baseline`` value
    in the incoming tuple.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__("AnomalyBolt")

        storm_cfg = config.get("storm", {})
        anomaly_cfg = storm_cfg.get("anomaly", {})
        severity_cfg = storm_cfg.get("severity", {})

        self._absolute_threshold: int = int(
            anomaly_cfg.get("absolute_threshold", 50)
        )
        self._relative_threshold: float = float(
            anomaly_cfg.get("relative_threshold", 1.5)
        )

        # Severity multiplier boundaries
        self._sev_low: float = float(severity_cfg.get("low", 1.0))
        self._sev_medium: float = float(severity_cfg.get("medium", 1.5))
        self._sev_high: float = float(severity_cfg.get("high", 2.0))
        self._sev_critical: float = float(severity_cfg.get("critical", 3.0))

        logger.info(
            "AnomalyBolt: abs_threshold=%d rel_threshold=%.2f "
            "severity_levels=[%.1f, %.1f, %.1f, %.1f]",
            self._absolute_threshold,
            self._relative_threshold,
            self._sev_low,
            self._sev_medium,
            self._sev_high,
            self._sev_critical,
        )

    # ------------------------------------------------------------------
    # BaseBolt interface
    # ------------------------------------------------------------------

    def process(self, tuple_: dict[str, Any]) -> list[dict[str, Any]]:
        """Evaluate a window_count tuple and emit an anomaly tuple if warranted.

        Args:
            tuple_: A ``"window_count"`` dict with keys: ``district``, ``count``,
                ``window_start``, ``window_end``, ``baseline``, ``recent_events``.

        Returns:
            A single-element list with the ``"anomaly"`` tuple if an anomaly is
            detected, otherwise an empty list.
        """
        self._inc_processed()
        try:
            district: str = str(tuple_.get("district", "UNKNOWN"))
            count: int = int(tuple_.get("count", 0))
            window_start: float = float(tuple_.get("window_start", 0.0))
            window_end: float = float(tuple_.get("window_end", time.time()))
            baseline: float = float(tuple_.get("baseline", 0.0))
            recent_events: list[dict[str, Any]] = tuple_.get("recent_events", [])

            # Determine the effective threshold
            effective_threshold = self._effective_threshold(count, baseline)
            severity = self._compute_severity(count, effective_threshold)

            if severity is None:
                logger.debug(
                    "AnomalyBolt: district=%s count=%d — no anomaly "
                    "(effective_threshold=%d)",
                    district,
                    count,
                    effective_threshold,
                )
                return []

            alert_ts = datetime.fromtimestamp(window_end, tz=timezone.utc).isoformat()
            out = self._make_tuple(
                "anomaly",
                {
                    "district": district,
                    "count": count,
                    "threshold": effective_threshold,
                    "timestamp": alert_ts,
                    "severity": severity,
                    "window_start": window_start,
                    "window_end": window_end,
                    "baseline": baseline,
                    "recent_events": recent_events,
                },
            )
            logger.warning(
                "AnomalyBolt: ANOMALY detected district=%s count=%d "
                "threshold=%d severity=%s",
                district,
                count,
                effective_threshold,
                severity,
            )
            return [out]

        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.warning(
                "AnomalyBolt: error processing tuple — %s", exc, exc_info=True
            )
            return []

    # ------------------------------------------------------------------
    # Threshold and severity helpers
    # ------------------------------------------------------------------

    def _effective_threshold(self, count: int, baseline: float) -> int:
        """Return the lower of the absolute threshold and the relative one.

        Using the lower value means the bolt is more sensitive — it triggers
        if *either* threshold condition is breached, and the severity ratio
        is computed against whichever threshold was actually crossed first.
        """
        if baseline > 0:
            relative = int(self._relative_threshold * baseline)
        else:
            relative = self._absolute_threshold
        return min(self._absolute_threshold, relative)

    def _compute_severity(self, count: int, threshold: int) -> str | None:
        """Return a severity string or None if no anomaly is detected.

        Args:
            count: Observed event count in this window.
            threshold: The effective threshold for this district.

        Returns:
            ``"LOW"``, ``"MEDIUM"``, ``"HIGH"``, ``"CRITICAL"``, or ``None``.
        """
        if threshold <= 0:
            threshold = self._absolute_threshold  # safety guard

        ratio = count / threshold

        if ratio < self._sev_low:
            return None  # below threshold — no anomaly
        if ratio < self._sev_medium:
            return "LOW"
        if ratio < self._sev_high:
            return "MEDIUM"
        if ratio < self._sev_critical:
            return "HIGH"
        return "CRITICAL"
