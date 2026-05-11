"""
Base class for all Storm-style bolts.

Provides shared logging, error counting, and a graceful shutdown hook.
All concrete bolts must inherit from BaseBolt and implement process().
"""

from __future__ import annotations

import logging
import threading
from abc import ABC, abstractmethod
from typing import Any, Optional


class BaseBolt(ABC):
    """Abstract base class for every bolt in the crime-analytics topology.

    Subclasses implement ``process()``, which receives one input tuple (a dict)
    and returns a list of output tuples (dicts) to be forwarded to the next stage.
    The topology runner calls ``process()`` in a dedicated thread and routes the
    returned tuples into the downstream queue.
    """

    def __init__(self, bolt_name: str) -> None:
        self.bolt_name: str = bolt_name
        self.logger: logging.Logger = logging.getLogger(
            f"storm.bolt.{bolt_name}"
        )
        self._error_count: int = 0
        self._processed_count: int = 0
        self._stop_event: threading.Event = threading.Event()

    # ------------------------------------------------------------------
    # Interface
    # ------------------------------------------------------------------

    @abstractmethod
    def process(self, tuple_: dict[str, Any]) -> list[dict[str, Any]]:
        """Process one input tuple and return zero or more output tuples.

        Args:
            tuple_: Input tuple as a plain dict (stream type embedded in key
                ``"_stream"`` by convention, though bolts may ignore it).

        Returns:
            A list of output dicts.  Return an empty list to drop the tuple.
        """

    # ------------------------------------------------------------------
    # Lifecycle helpers
    # ------------------------------------------------------------------

    def signal_stop(self) -> None:
        """Request this bolt to stop processing (called by topology runner)."""
        self._stop_event.set()

    @property
    def should_stop(self) -> bool:
        """True when a shutdown has been requested."""
        return self._stop_event.is_set()

    # ------------------------------------------------------------------
    # Counters (useful for metrics / debugging)
    # ------------------------------------------------------------------

    def _inc_error(self) -> None:
        self._error_count += 1
        self.logger.debug(
            "Error count for %s is now %d", self.bolt_name, self._error_count
        )

    def _inc_processed(self) -> None:
        self._processed_count += 1

    @property
    def error_count(self) -> int:
        return self._error_count

    @property
    def processed_count(self) -> int:
        return self._processed_count

    # ------------------------------------------------------------------
    # Emit helper (thin wrapper — topology runner does the actual routing)
    # ------------------------------------------------------------------

    def _make_tuple(
        self,
        stream: str,
        data: dict[str, Any],
    ) -> dict[str, Any]:
        """Attach stream metadata to an outgoing dict."""
        out = dict(data)
        out["_stream"] = stream
        return out

    def __repr__(self) -> str:  # pragma: no cover
        return (
            f"<{self.__class__.__name__} bolt_name={self.bolt_name!r} "
            f"processed={self._processed_count} errors={self._error_count}>"
        )
