"""
CrimeTopology — wires all Storm-style bolts into a running pipeline.

Architecture
------------

The topology models Apache Storm semantics using Python threads and
``queue.Queue`` objects:

::

    KafkaSpout (thread)
        |  spout_q  (raw Kafka payloads)
        v
    ParseBolt (thread)
        |  parse_q  (parsed/validated events)
        v
    DistrictBolt (thread)
        |  district_q  (district-tagged events)
        v
    WindowBolt (thread, has internal ticker)
        |  window_q  (window_count tuples)
        v
    AnomalyBolt (thread)
        |  anomaly_q  (anomaly tuples)
        v
    AlertBolt (thread, DB sink)

Each worker thread reads from its input queue, calls ``bolt.process()``, and
puts every returned tuple into the next queue.  A shared ``threading.Event``
(``_stop_event``) coordinates graceful shutdown on SIGINT/SIGTERM: the event
is set, threads drain their queues, and the topology joins all threads before
exiting.

SIGINT / SIGTERM handling
--------------------------
Both signals call ``topology.stop()``, which sets the shared event.  Threads
check the event after each queue ``get()`` and exit their loops gracefully.

Equivalent Apache Storm topology definition (for reference only)
-----------------------------------------------------------------
::

    TopologyBuilder builder = new TopologyBuilder();
    builder.setSpout("kafka-spout", new KafkaSpout(...), 1);
    builder.setBolt("parse-bolt",    new ParseBolt(),    2).shuffleGrouping("kafka-spout");
    builder.setBolt("district-bolt", new DistrictBolt(), 2).shuffleGrouping("parse-bolt");
    builder.setBolt("window-bolt",   new WindowBolt(),   1).fieldsGrouping("district-bolt", new Fields("district"));
    builder.setBolt("anomaly-bolt",  new AnomalyBolt(),  1).shuffleGrouping("window-bolt");
    builder.setBolt("alert-bolt",    new AlertBolt(),    1).shuffleGrouping("anomaly-bolt");

CLI usage
---------
::

    python -m storm.topology.crime_topology --config config/config.yaml
"""

from __future__ import annotations

import argparse
import logging
import queue
import signal
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any

from storm.bolts.alert_bolt import AlertBolt
from storm.bolts.anomaly_bolt import AnomalyBolt
from storm.bolts.district_bolt import DistrictBolt
from storm.bolts.parse_bolt import ParseBolt
from storm.bolts.window_bolt import WindowBolt
from storm.spouts.kafka_spout import KafkaSpout
from storm.utils.base_bolt import BaseBolt
from storm.utils.config_loader import load_config
from storm.utils.db_clients import reset_mongo_client, reset_postgres_conn

logger = logging.getLogger(__name__)

# Sentinel used to signal worker threads to stop
_STOP_SENTINEL = object()

# Queue size cap — prevents unbounded memory growth if a bolt stalls
_QUEUE_MAX = 10_000


def _configure_logging(level: str = "INFO") -> None:
    """Set up root and topology-specific loggers."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    # Dead-letter alerts go to a separate handler for easy review
    dl_handler = logging.StreamHandler(sys.stderr)
    dl_handler.setFormatter(
        logging.Formatter(
            "%(asctime)s DEAD_LETTER %(name)s — %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
    )
    dead_logger = logging.getLogger("storm.dead_letter")
    dead_logger.addHandler(dl_handler)
    dead_logger.propagate = False


# ---------------------------------------------------------------------------
# Worker helpers
# ---------------------------------------------------------------------------


def _bolt_worker(
    bolt: BaseBolt,
    in_queue: "queue.Queue[Any]",
    out_queue: "queue.Queue[Any] | None",
    stop_event: threading.Event,
) -> None:
    """Read tuples from in_queue, call bolt.process(), push results to out_queue.

    Restarts automatically on uncaught exceptions (topology-resilience rule
    from PDF §8.4): logs the full traceback, waits 1 s, then resumes.
    Exits cleanly when the stop_event is set and the queue is drained.
    """
    bolt_name = bolt.bolt_name
    logger.info("%s worker thread started", bolt_name)

    while True:
        try:
            try:
                item = in_queue.get(timeout=0.5)
            except queue.Empty:
                if stop_event.is_set():
                    logger.info("%s: stop_event set and queue empty — exiting", bolt_name)
                    break
                continue

            if item is _STOP_SENTINEL:
                logger.info("%s: received stop sentinel — exiting", bolt_name)
                if out_queue is not None:
                    out_queue.put(_STOP_SENTINEL)
                break

            # Call the bolt
            try:
                results = bolt.process(item)
            except Exception:  # noqa: BLE001
                logger.error(
                    "%s: uncaught exception in process() — dropping tuple:\n%s",
                    bolt_name,
                    traceback.format_exc(),
                )
                in_queue.task_done()
                continue

            # Route output tuples
            if out_queue is not None and results:
                for result in results:
                    out_queue.put(result)

            in_queue.task_done()

        except Exception:  # noqa: BLE001
            # Outer safety net — restart after a short pause
            logger.error(
                "%s: fatal worker error — restarting in 1 s:\n%s",
                bolt_name,
                traceback.format_exc(),
            )
            time.sleep(1)


def _spout_worker(
    spout: KafkaSpout,
    out_queue: "queue.Queue[Any]",
    stop_event: threading.Event,
) -> None:
    """Feed raw Kafka payloads into the first queue.

    Wraps each yielded dict in a minimal envelope and pushes it to out_queue.
    Stops when stop_event is set or the spout raises.
    """
    logger.info("KafkaSpout worker thread started")
    try:
        for payload in spout.read():
            if stop_event.is_set():
                break
            out_queue.put({"_stream": "raw", "payload": payload})
    except Exception:  # noqa: BLE001
        logger.error("KafkaSpout worker error:\n%s", traceback.format_exc())
    finally:
        logger.info(
            "KafkaSpout worker exiting — emitted=%d malformed=%d",
            spout.emitted_count,
            spout.malformed_count,
        )
        out_queue.put(_STOP_SENTINEL)


# ---------------------------------------------------------------------------
# Topology class
# ---------------------------------------------------------------------------


class CrimeTopology:
    """Pure-Python Storm-style topology for real-time crime analytics.

    Instantiate with a config dict (loaded from config.yaml).  Call
    ``run()`` to start all threads.  The topology runs until ``stop()`` is
    called (e.g. from a SIGINT handler) or until the KafkaSpout exhausts
    its iterator.

    Args:
        config: Full application configuration dict.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._stop_event = threading.Event()

        # ── Queues ─────────────────────────────────────────────────────
        self._spout_q: queue.Queue[Any] = queue.Queue(maxsize=_QUEUE_MAX)
        self._parse_q: queue.Queue[Any] = queue.Queue(maxsize=_QUEUE_MAX)
        self._district_q: queue.Queue[Any] = queue.Queue(maxsize=_QUEUE_MAX)
        self._window_q: queue.Queue[Any] = queue.Queue(maxsize=_QUEUE_MAX)
        self._anomaly_q: queue.Queue[Any] = queue.Queue(maxsize=_QUEUE_MAX)

        # ── Bolts ──────────────────────────────────────────────────────
        self._parse_bolt = ParseBolt()
        self._district_bolt = DistrictBolt()
        self._window_bolt = WindowBolt(config)
        self._anomaly_bolt = AnomalyBolt(config)
        self._alert_bolt = AlertBolt(config)

        # ── Spout ──────────────────────────────────────────────────────
        kafka_cfg = config.get("kafka", {})
        consumer_cfg = kafka_cfg.get("consumer", {})
        self._spout = KafkaSpout(
            topic=kafka_cfg.get("crime_events_topic", "crime_events"),
            bootstrap_servers=kafka_cfg.get("bootstrap_servers", "kafka:9092"),
            group_id=consumer_cfg.get("group_id", "storm-topology"),
            auto_offset_reset=consumer_cfg.get("auto_offset_reset", "latest"),
        )

        self._threads: list[threading.Thread] = []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def run(self) -> None:
        """Start all bolt and spout threads; block until topology stops."""
        logger.info("CrimeTopology starting …")

        self._threads = [
            threading.Thread(
                target=_spout_worker,
                args=(self._spout, self._spout_q, self._stop_event),
                daemon=True,
                name="spout-kafka",
            ),
            threading.Thread(
                target=_bolt_worker,
                args=(
                    self._parse_bolt,
                    self._spout_q,
                    self._parse_q,
                    self._stop_event,
                ),
                daemon=True,
                name="bolt-parse",
            ),
            threading.Thread(
                target=_bolt_worker,
                args=(
                    self._district_bolt,
                    self._parse_q,
                    self._district_q,
                    self._stop_event,
                ),
                daemon=True,
                name="bolt-district",
            ),
            threading.Thread(
                target=_bolt_worker,
                args=(
                    self._window_bolt,
                    self._district_q,
                    self._window_q,
                    self._stop_event,
                ),
                daemon=True,
                name="bolt-window",
            ),
            threading.Thread(
                target=_bolt_worker,
                args=(
                    self._anomaly_bolt,
                    self._window_q,
                    self._anomaly_q,
                    self._stop_event,
                ),
                daemon=True,
                name="bolt-anomaly",
            ),
            threading.Thread(
                target=_bolt_worker,
                args=(
                    self._alert_bolt,
                    self._anomaly_q,
                    None,  # sink — no downstream queue
                    self._stop_event,
                ),
                daemon=True,
                name="bolt-alert",
            ),
        ]

        for t in self._threads:
            t.start()
            logger.info("Started thread: %s", t.name)

        # Block the main thread until stop is requested
        try:
            while not self._stop_event.is_set():
                # Print a periodic status heartbeat every 60 s
                time.sleep(60)
                self._log_status()
        except KeyboardInterrupt:
            self.stop()

        self._shutdown()

    def stop(self) -> None:
        """Signal the topology to stop cleanly."""
        logger.info("CrimeTopology: stop requested")
        self._stop_event.set()
        self._spout.stop()

    def _shutdown(self) -> None:
        """Wait for all threads to finish and release DB connections."""
        logger.info("CrimeTopology: waiting for threads to finish …")
        for t in self._threads:
            t.join(timeout=15)
            if t.is_alive():
                logger.warning("Thread %s did not exit within timeout", t.name)

        # Release DB connections
        reset_postgres_conn()
        reset_mongo_client()

        logger.info(
            "CrimeTopology stopped. Stats: parse=%d district=%d window=%d "
            "anomaly=%d alert=%d",
            self._parse_bolt.processed_count,
            self._district_bolt.processed_count,
            self._window_bolt.processed_count,
            self._anomaly_bolt.processed_count,
            self._alert_bolt.processed_count,
        )

    def _log_status(self) -> None:
        """Log a brief heartbeat with per-bolt counters."""
        logger.info(
            "Topology heartbeat — "
            "spout_q=%d parse_q=%d district_q=%d window_q=%d anomaly_q=%d | "
            "parse(ok=%d err=%d) district(ok=%d err=%d) "
            "window(ok=%d err=%d) anomaly(ok=%d err=%d) alert(ok=%d err=%d)",
            self._spout_q.qsize(),
            self._parse_q.qsize(),
            self._district_q.qsize(),
            self._window_q.qsize(),
            self._anomaly_q.qsize(),
            self._parse_bolt.processed_count,
            self._parse_bolt.error_count,
            self._district_bolt.processed_count,
            self._district_bolt.error_count,
            self._window_bolt.processed_count,
            self._window_bolt.error_count,
            self._anomaly_bolt.processed_count,
            self._anomaly_bolt.error_count,
            self._alert_bolt.processed_count,
            self._alert_bolt.error_count,
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def _install_signal_handlers(topology: CrimeTopology) -> None:
    """Register SIGINT and SIGTERM handlers for graceful shutdown."""

    def _handler(signum: int, frame: Any) -> None:
        logger.info("Received signal %d — initiating graceful shutdown", signum)
        topology.stop()

    signal.signal(signal.SIGINT, _handler)
    signal.signal(signal.SIGTERM, _handler)


def main(argv: list[str] | None = None) -> None:
    """Parse CLI arguments, load config, and run the topology."""
    parser = argparse.ArgumentParser(
        description="Crime Analytics Storm-style Topology"
    )
    parser.add_argument(
        "--config",
        default="config/config.yaml",
        help="Path to config.yaml (default: config/config.yaml)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )
    args = parser.parse_args(argv)

    _configure_logging(args.log_level)

    config_path = Path(args.config)
    config = load_config(config_path)

    topology = CrimeTopology(config)
    _install_signal_handlers(topology)

    logger.info(
        "Starting CrimeTopology with config=%s log_level=%s",
        config_path.resolve(),
        args.log_level,
    )
    topology.run()
    logger.info("CrimeTopology exited cleanly")


if __name__ == "__main__":
    main()
