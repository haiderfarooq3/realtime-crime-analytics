# Storm Topology — Pure-Python Implementation

## Design Rationale

This topology implements Apache Storm semantics using **pure Python** rather
than the actual Storm JVM runtime.  The architecture document (§3.1) evaluated
three approaches and recommended this path for a student project:

| Approach | Verdict |
|---|---|
| Apache Storm JVM + Python ShellBolts (multilang) | Requires Java topology definition; stdin/stdout JSON protocol is error-prone; doubles Docker complexity |
| `streamparse` | Depends on Leiningen (Clojure/JVM build tool); sparse maintenance since 2020; fragile with Storm 2.x |
| **Pure-Python simulator (this implementation)** | Zero JVM dependency; identical DAG structure; easy to debug; every line explainable in a viva |

The Python implementation faithfully mirrors Storm semantics:

- Each **Spout** and **Bolt** is a Python class with `process()` / `read()` methods that map 1:1 to their Storm counterparts.
- Bolts are connected via `queue.Queue` objects — equivalent to Storm's internal tuple routing.
- One `threading.Thread` per bolt — equivalent to Storm's executor threads.
- `WindowBolt` uses `collections.deque` for per-district sliding-window state, with a background ticker thread firing every `slide_seconds`.
- Graceful shutdown propagates via a shared `threading.Event` + a sentinel object on each queue.

A `docker-compose.yml` service for Storm Nimbus/UI is defined separately in
`docker/docker-compose.yml` so the live Storm UI can be shown during the demo.

---

## File Layout

```
storm/
  __init__.py
  runner.py                        # python -m storm.runner
  README.md                        # this file
  spouts/
    __init__.py
    kafka_spout.py                 # KafkaConsumer wrapper
  bolts/
    __init__.py
    parse_bolt.py                  # JSON validation + type coercion
    district_bolt.py               # District routing/tagging
    window_bolt.py                 # Sliding-window counter (deque + ticker thread)
    anomaly_bolt.py                # Threshold comparison + severity assignment
    alert_bolt.py                  # Postgres + MongoDB persistence sink
  utils/
    __init__.py
    base_bolt.py                   # Abstract base class for all bolts
    config_loader.py               # load_config(path) -> dict
    db_clients.py                  # get_postgres_conn(), get_mongo_client()
  topology/
    __init__.py
    crime_topology.py              # Main topology builder + CLI entry point
```

---

## Topology DAG

```
KafkaSpout  ──[spout_q]──>  ParseBolt  ──[parse_q]──>  DistrictBolt
    ──[district_q]──>  WindowBolt  ──[window_q]──>  AnomalyBolt
    ──[anomaly_q]──>  AlertBolt (DB sink)
```

### Tuple shapes

| Stream | Keys |
|---|---|
| `raw` | `payload` (raw Kafka JSON) |
| `parsed` | `event` (validated dict) |
| `district_event` | `district` (str), `event` (dict) |
| `window_count` | `district`, `count`, `window_start`, `window_end`, `baseline`, `recent_events` |
| `anomaly` | `district`, `count`, `threshold`, `timestamp`, `severity`, `baseline`, `window_start`, `window_end`, `recent_events` |

---

## How to Run

### Prerequisites (Docker)

All services must be running:

```bash
cd docker
docker compose up -d zookeeper kafka postgres mongo
```

### Start the topology

```bash
# from the crime_analytics/ root
python -m storm.topology.crime_topology --config config/config.yaml

# or via the convenience runner
python -m storm.runner --config config/config.yaml
```

### Log levels

```bash
python -m storm.runner --log-level DEBUG   # verbose bolt-by-bolt tracing
python -m storm.runner --log-level WARNING # alerts + errors only
```

---

## Configuration Keys (config/config.yaml)

```yaml
kafka:
  bootstrap_servers: "kafka:9092"
  crime_events_topic: "crime_events"
  consumer:
    group_id: "storm-topology"
    auto_offset_reset: "latest"

storm:
  window:
    size_seconds: 300      # 5-minute sliding window
    slide_seconds: 60      # emit counts every 1 minute
  anomaly:
    absolute_threshold: 50      # fire if count >= 50
    relative_threshold: 1.5     # fire if count >= 1.5x baseline
    baseline_window_seconds: 1800
  severity:
    low: 1.0
    medium: 1.5
    high: 2.0
    critical: 3.0
```

---

## Severity Logic

| Severity | Ratio (count / effective_threshold) |
|---|---|
| LOW | 1.0 – 1.5 |
| MEDIUM | 1.5 – 2.0 |
| HIGH | 2.0 – 3.0 |
| CRITICAL | > 3.0 |

The *effective threshold* is `min(absolute_threshold, relative_threshold × baseline)`.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `NoBrokersAvailable` on startup | Kafka not ready | Wait for `kafka` container healthcheck to pass; use `scripts/wait_for_services.sh` |
| `OperationalError` on Postgres | DB not initialised | Run `docker compose up postgres` and wait for init SQL to complete |
| Topology exits immediately | Kafka topic empty | Start the Kafka producer first: `python -m kafka.producer` |
| No anomalies firing | Threshold too high | Lower `storm.anomaly.absolute_threshold` in config.yaml |
| Dead-letter messages in stderr | DB write failures | Check DB container logs; topology continues without crashing |

---

## Technical Report Note

In the technical report, describe this component as:

> The Storm topology is implemented as a pure-Python multi-threaded pipeline
> that faithfully replicates Apache Storm's bolt/spout DAG model.  Each bolt
> runs in a dedicated `threading.Thread`; inter-bolt communication uses
> bounded `queue.Queue` objects (equivalent to Storm's internal tuple routing).
> The `WindowBolt` maintains per-district sliding windows using
> `collections.deque` with wall-clock ingestion timestamps, consistent with
> the architecture document recommendation (§3.4).  This approach was chosen
> over `streamparse` and the native multilang ShellBolt protocol because it
> eliminates JVM dependency in the Docker topology container while preserving
> identical semantics for educational demonstration.
