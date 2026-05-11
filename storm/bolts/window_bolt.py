"""
WindowBolt — sliding-window event counter per police district.

Maintains a per-district ``deque`` of ``(ingestion_timestamp, event)`` pairs.
A background ticker thread fires every ``slide_seconds`` and, for each
district that has accumulated any events, evicts stale entries and emits a
``"window_count"`` tuple with the current count, window boundaries, and
a running baseline (rolling average over the last ``baseline_window_seconds``).

Window semantics use **wall-clock ingestion time** (``time.time()``) rather
than the event's own timestamp, because the producer replays historical CSV
data whose timestamps are in the past.  This matches the recommendation in
architecture §3.4.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque, defaultdict
from typing import Any

from storm.utils.base_bolt import BaseBolt

logger = logging.getLogger(__name__)


class WindowBolt(BaseBolt):
    """Compute sliding-window event counts per district.

    Configuration (read from the ``storm.window`` section of config.yaml):

    * ``size_seconds``  — how long each window spans (default 300 s / 5 min)
    * ``slide_seconds`` — how often a new window is computed (default 60 s / 1 min)

    The bolt also maintains a per-district **baseline** — the average count
    per window computed over the last ``baseline_window_seconds`` of windows.
    This baseline is passed to AnomalyBolt so it can compute relative thresholds.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__("WindowBolt")

        storm_cfg = config.get("storm", {})
        window_cfg = storm_cfg.get("window", {})
        self._window_size: float = float(window_cfg.get("size_seconds", 300))
        self._slide_interval: float = float(window_cfg.get("slide_seconds", 60))

        anomaly_cfg = storm_cfg.get("anomaly", {})
        self._baseline_window: float = float(
            anomaly_cfg.get("baseline_window_seconds", 1800)
        )

        # Per-district deques of (ingestion_ts: float, event: dict) pairs
        self._state: dict[str, deque[tuple[float, dict[str, Any]]]] = defaultdict(deque)
        # Per-district historical window counts for baseline computation
        self._history: dict[str, deque[float]] = defaultdict(deque)

        self._lock = threading.Lock()
        self._output_queue: list[dict[str, Any]] = []  # populated by ticker
        self._output_lock = threading.Lock()

        # Start the ticker thread (runs until stop_event is set)
        self._ticker = threading.Thread(
            target=self._tick_loop,
            daemon=True,
            name="WindowBolt-ticker",
        )
        self._ticker.start()
        logger.info(
            "WindowBolt started: window_size=%.0fs slide=%.0fs baseline_window=%.0fs",
            self._window_size,
            self._slide_interval,
            self._baseline_window,
        )

    # ------------------------------------------------------------------
    # BaseBolt interface
    # ------------------------------------------------------------------

    def process(self, tuple_: dict[str, Any]) -> list[dict[str, Any]]:
        """Append an incoming district event to the window state.

        Does NOT emit immediately — emission happens on the slide interval
        via ``_tick_loop``.  Returns any window tuples that the ticker has
        accumulated since the last ``process()`` call (acting as a pass-through
        drain for the topology runner's queue).

        Args:
            tuple_: A ``"district_event"`` tuple with keys ``"district"`` and
                ``"event"``.

        Returns:
            A (possibly empty) list of ``"window_count"`` tuples ready to route
            to AnomalyBolt.
        """
        self._inc_processed()
        try:
            district: str = str(tuple_.get("district", "UNKNOWN"))
            event: dict[str, Any] = tuple_.get("event", {})
            now: float = time.time()

            with self._lock:
                self._state[district].append((now, event))

            logger.debug(
                "WindowBolt: appended event for district=%s (buffer size=%d)",
                district,
                len(self._state[district]),
            )
        except Exception as exc:  # noqa: BLE001
            self._inc_error()
            logger.warning(
                "WindowBolt: error appending event — %s", exc, exc_info=True
            )

        # Drain any tuples the ticker thread has produced
        return self._drain_output()

    def signal_stop(self) -> None:
        """Stop the ticker thread and shut down the bolt."""
        super().signal_stop()
        logger.info("WindowBolt: stop signalled — waiting for ticker to finish")

    # ------------------------------------------------------------------
    # Ticker (slide interval) — runs in a background daemon thread
    # ------------------------------------------------------------------

    def _tick_loop(self) -> None:
        """Fire every slide_interval seconds and emit window counts."""
        while not self.should_stop:
            time.sleep(self._slide_interval)
            if self.should_stop:
                break
            try:
                self._emit_windows()
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "WindowBolt ticker error — %s", exc, exc_info=True
                )

    def _emit_windows(self) -> None:
        """Evict stale entries and enqueue window_count tuples for all districts."""
        now = time.time()
        window_start = now - self._window_size
        window_end = now

        with self._lock:
            districts = list(self._state.keys())

        for district in districts:
            with self._lock:
                buf = self._state[district]
                # Evict entries older than the window
                while buf and buf[0][0] < window_start:
                    buf.popleft()

                count = len(buf)
                # Collect recent events for alert payload (up to 20)
                recent_events = [ev for (_, ev) in list(buf)[-20:]]

            if count == 0:
                continue  # nothing to report for this district this tick

            # Update baseline history
            baseline = self._update_baseline(district, count, now)

            tuple_ = self._make_tuple(
                "window_count",
                {
                    "district": district,
                    "count": count,
                    "window_start": window_start,
                    "window_end": window_end,
                    "baseline": baseline,
                    "recent_events": recent_events,
                },
            )
            with self._output_lock:
                self._output_queue.append(tuple_)

            logger.debug(
                "WindowBolt: district=%s count=%d baseline=%.2f",
                district,
                count,
                baseline,
            )

    def _update_baseline(
        self, district: str, count: float, now: float
    ) -> float:
        """Compute the rolling baseline, then append this window's count.

        Baseline is the average of *prior* windows so the current observation
        cannot self-dampen (an anomalous count would otherwise inflate its
        own baseline and hide subsequent anomalies).
        """
        hist_buf = self._history[district]

        # Compute baseline from history BEFORE appending the current count.
        if hist_buf:
            baseline = sum(hist_buf) / len(hist_buf)
        else:
            # First observation: treat current as its own baseline so the
            # relative-threshold check returns a multiplier of 1.0.
            baseline = float(count)

        # Now append the current count and trim to the rolling window length.
        hist_buf.append(count)
        max_hist = max(1, int(self._baseline_window / max(self._slide_interval, 1)))
        while len(hist_buf) > max_hist:
            hist_buf.popleft()

        return baseline

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _drain_output(self) -> list[dict[str, Any]]:
        """Return and clear any window tuples the ticker has produced."""
        with self._output_lock:
            if not self._output_queue:
                return []
            out = list(self._output_queue)
            self._output_queue.clear()
            return out
