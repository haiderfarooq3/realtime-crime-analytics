"""
Kafka spout — reads raw JSON messages from the ``crime_events`` topic.

``KafkaSpout`` wraps a ``kafka-python`` KafkaConsumer and yields one
message at a time as a dict.  It handles consumer-group rebalances,
JSON decode errors, and SIGINT shutdown gracefully.
"""

from __future__ import annotations

import json
import logging
import signal
import threading
from typing import Any, Generator, Iterator

from kafka import KafkaConsumer  # type: ignore[import]
from kafka.errors import KafkaError  # type: ignore[import]

logger = logging.getLogger(__name__)


class KafkaSpout:
    """Consumes from a Kafka topic and yields parsed JSON payloads.

    Each call to ``read()`` returns an iterator that runs until ``stop()``
    is called (e.g. on SIGINT).  Malformed JSON messages are logged and
    skipped — they do NOT crash the spout.

    Args:
        topic: Kafka topic name (default ``"crime_events"``).
        bootstrap_servers: Broker address string (default ``"kafka:9092"``).
        group_id: Consumer group id (default ``"storm-topology"``).
        auto_offset_reset: Where to start consuming if no committed offset
            exists; ``"latest"`` or ``"earliest"`` (default ``"latest"``).
        poll_timeout_ms: Milliseconds to block in each poll call (default 1000).
    """

    def __init__(
        self,
        topic: str = "crime_events",
        bootstrap_servers: str = "kafka:9092",
        group_id: str = "storm-topology",
        auto_offset_reset: str = "latest",
        poll_timeout_ms: int = 1_000,
    ) -> None:
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.auto_offset_reset = auto_offset_reset
        self.poll_timeout_ms = poll_timeout_ms

        self._stop_event: threading.Event = threading.Event()
        self._consumer: KafkaConsumer | None = None

        self._malformed_count: int = 0
        self._emitted_count: int = 0

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _build_consumer(self) -> KafkaConsumer:
        logger.info(
            "Creating KafkaConsumer: topic=%s brokers=%s group=%s offset=%s",
            self.topic,
            self.bootstrap_servers,
            self.group_id,
            self.auto_offset_reset,
        )
        return KafkaConsumer(
            self.topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset=self.auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=5_000,
            value_deserializer=None,  # raw bytes; we decode manually below
            consumer_timeout_ms=-1,  # block indefinitely (we manage our own stop)
        )

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def read(self) -> Iterator[dict[str, Any]]:
        """Yield one parsed dict per Kafka message until ``stop()`` is called.

        Each yielded dict is the parsed JSON value of the Kafka message.
        Messages that fail JSON parsing are counted and skipped.
        """
        self._consumer = self._build_consumer()
        logger.info("KafkaSpout started, consuming from topic '%s'", self.topic)

        try:
            while not self._stop_event.is_set():
                raw_batch = self._consumer.poll(
                    timeout_ms=self.poll_timeout_ms, max_records=100
                )
                for _tp, messages in raw_batch.items():
                    for msg in messages:
                        if self._stop_event.is_set():
                            return
                        try:
                            payload: dict[str, Any] = json.loads(
                                msg.value.decode("utf-8")
                            )
                            self._emitted_count += 1
                            yield payload
                        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                            self._malformed_count += 1
                            logger.warning(
                                "KafkaSpout: malformed message at offset %d "
                                "(partition %d) — %s. Total malformed: %d",
                                msg.offset,
                                msg.partition,
                                exc,
                                self._malformed_count,
                            )
                        except Exception as exc:  # noqa: BLE001
                            self._malformed_count += 1
                            logger.warning(
                                "KafkaSpout: unexpected error processing message: %s",
                                exc,
                                exc_info=True,
                            )
        except KafkaError as exc:
            logger.error("KafkaSpout: KafkaError — %s", exc, exc_info=True)
        finally:
            self._close_consumer()

    def stop(self) -> None:
        """Signal the spout to stop consuming and close the consumer."""
        logger.info("KafkaSpout: stop requested")
        self._stop_event.set()

    def _close_consumer(self) -> None:
        if self._consumer is not None:
            try:
                self._consumer.close()
                logger.info("KafkaSpout: consumer closed cleanly")
            except Exception as exc:  # noqa: BLE001
                logger.warning("KafkaSpout: error closing consumer — %s", exc)
            finally:
                self._consumer = None

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------

    @property
    def emitted_count(self) -> int:
        return self._emitted_count

    @property
    def malformed_count(self) -> int:
        return self._malformed_count
