# Real-Time Crime Analytics & Intelligent Alert System

A production-grade Lambda Architecture implementation for analyzing Chicago crime data with both batch and streaming analytics layers. This system ingests 100,000+ crime records, detects anomalies in real time via a Storm-style topology, and delivers intelligent alerts through PostgreSQL and MongoDB backends.

## Architecture Overview

```mermaid
graph TB
    subgraph "Data Ingestion"
        CSV["Chicago Open Data Portal<br/>(5 CSV datasets)"]
        PROD["Kafka Producer<br/>(CSV → JSON)"]
    end

    subgraph "Batch Layer (Lambda)"
        SPARK["Spark Cluster<br/>(Master + Worker)"]
        SA["Analytics:<br/>Trends, Arrests,<br/>Violence, Hotspots"]
        ML["ML:<br/>K-Means<br/>Clustering"]
        CORR["Correlations:<br/>Cross-dataset"]
    end

    subgraph "Speed Layer (Lambda)"
        KAFKA["Kafka Broker<br/>(crime_events topic)"]
        STORM["Python Storm Topology<br/>(6 bolts + spout)"]
        ANOM["Anomaly Detection<br/>(Sliding window)"]
    end

    subgraph "Storage"
        PG["PostgreSQL<br/>(7 analytics tables)"]
        MONGO["MongoDB<br/>(alert_logs, raw_events)"]
    end

    subgraph "Presentation"
        DASH["Next.js Dashboard<br/>(3000)"]
    end

    CSV --> PROD
    PROD --> KAFKA
    KAFKA --> STORM
    PROD --> CSV
    CSV --> SPARK
    SPARK --> SA --> PG
    SPARK --> ML --> PG
    SPARK --> CORR --> PG
    STORM --> ANOM --> MONGO
    STORM --> ANOM --> PG
    PG --> DASH
    MONGO --> DASH
```

## Tech Stack

| Component | Technology | Version | Purpose |
|-----------|-----------|---------|---------|
| Compute (Batch) | Apache Spark | 3.5 | Distributed analytics, K-Means clustering |
| Compute (Stream) | Python + Storm semantics | 2.4.0 | Real-time anomaly detection, alert generation |
| Message Queue | Apache Kafka | 3.7 | Event streaming, crime event topics |
| Coordination | Apache Zookeeper | 3.9 | Kafka broker coordination |
| Database (OLTP) | PostgreSQL | 15 | 7 analytics tables, transactional alerts |
| Database (NoSQL) | MongoDB | 6.0 | Alert documents, raw event archive, TTL cleanup |
| Dashboard | Next.js | 14.x | Web UI, chart visualizations, REST API |
| Language | Python | 3.11 | Spark, Kafka producer, Storm topology, scripts |

## Repository Layout

```
crime_analytics/
├── README.md                          # This file
├── Makefile                           # Task automation
├── requirements.txt                   # Python dependencies
├── config/
│   └── config.yaml                    # Runtime configuration (all keys below)
├── data/
│   ├── raw/                           # Downloaded CSVs (5 datasets)
│   │   ├── crimes.csv                 # 100,000 rows
│   │   ├── arrests.csv                # 50,000 rows
│   │   ├── violence.csv               # 50,000 rows (violence reduction)
│   │   ├── sex_offenders.csv          # 3,977 rows
│   │   ├── police_stations.csv        # 24 rows
│   │   └── MANIFEST.txt               # Metadata: row counts, sizes, timestamps
│   └── sample/                        # Synthetic test data for development
├── db/
│   ├── postgres_init.sql              # DDL for 7 tables + indexes
│   └── mongo_setup.py                 # Collection creation, TTL policies
├── docker/
│   ├── docker-compose.yml             # Service orchestration (9 services)
│   ├── storm-runner.Dockerfile        # Python topology runner
│   ├── kafka-producer.Dockerfile      # CSV → Kafka producer
│   └── dashboard.Dockerfile           # Next.js app image
├── kafka/
│   ├── producer.py                    # Main producer: CSV row → JSON event
│   └── config_loader.py               # YAML config reading
├── spark/
│   ├── run_batch.py                   # Entry point: orchestrates all analytics
│   ├── schemas/                       # StructType definitions (5 datasets)
│   ├── preprocessing/                 # Clean/normalize all 5 datasets
│   ├── analytics/                     # 5 analytics modules
│   ├── ml/                            # K-Means hotspot clustering
│   └── utils/                         # DB writers, SparkSession factory
├── storm/
│   ├── runner.py                      # Topology execution harness
│   ├── topology/
│   │   └── crime_topology.py          # Wires 6 bolts + spout into a DAG
│   ├── spouts/
│   │   └── kafka_spout.py             # Kafka consumer → stream
│   ├── bolts/                         # 5 bolts: parse, district, window, anomaly, alert
│   └── utils/                         # Base classes, config, logging
├── dashboard/                         # Next.js React app
│   ├── app/                           # Pages: alerts, trends, hotspots, arrest rates, violence
│   ├── components/                    # Reusable UI components
│   ├── lib/                           # Database connectors, API routes
│   └── public/                        # Static assets
├── scripts/
│   ├── download_data.py               # Fetch CSVs from Chicago Open Data Portal
│   ├── run_producer.sh                # Start Kafka producer container
│   ├── run_spark_batch.sh             # Launch Spark batch job
│   ├── run_storm.sh                   # Launch Storm topology runner
│   ├── run_dashboard.sh               # Start Next.js dev server
│   └── healthcheck.sh                 # Probe service readiness
├── tests/                             # Unit tests (schemas, bolts, producer)
├── docs/
│   ├── ARCHITECTURE.md                # Complete architecture specification
│   ├── REPORT.md                      # Technical report (~20 pages)
│   ├── CHALLENGES_AND_DECISIONS.md    # Engineering decisions log
│   ├── DEMO_SCRIPT.md                 # 5-8 min live demo runbook
│   └── CONTRIBUTION_STATEMENT.md      # Signed group contribution template
└── .env.example                       # Environment variable template
```

## Quickstart: 5-Minute Walkthrough

### Prerequisites

- Docker & Docker Compose
- Python 3.11+
- ~4 GB free disk space (for PostgreSQL and MongoDB volumes)
- Datasets downloaded from Chicago Open Data Portal

### Step 1: Download Datasets

```bash
python scripts/download_data.py
```

This fetches 5 CSVs from the Chicago Open Data Portal (52.4 MB total):
- `crimes.csv` — 100,000 crime incidents (2022+)
- `arrests.csv` — 50,000 arrest records
- `violence.csv` — 50,000 violence reduction incidents
- `sex_offenders.csv` — 3,977 registered sex offenders
- `police_stations.csv` — 24 police district stations

Datasets are written to `data/raw/` and logged in `data/raw/MANIFEST.txt`.

### Step 2: Spin Up Services

```bash
make up
```

This starts 9 containers:

| Service | Port | Health Check |
|---------|------|--------------|
| Zookeeper | 2181 | `zkServer.sh status` |
| Kafka | 29092 (host), 9092 (internal) | Topic listing |
| PostgreSQL | 5432 | `pg_isready` |
| MongoDB | 27017 | Ping command |
| Spark Master | 8080 | Web UI |
| Spark Worker | 8081 | Web UI |
| Storm Nimbus | 6627 | Zookeeper coordination |
| Storm Supervisor | N/A | Zookeeper coordination |
| Storm UI | 8088 | Web UI |
| Crime Producer | N/A | Publishes JSON to Kafka |
| Crime Storm Runner | N/A | Consumes from Kafka |
| Next.js Dashboard | 3000 | HTTP health endpoint |

Wait 30 seconds for services to stabilize:

```bash
sleep 30 && make ps
```

### Step 3: Run Batch Analytics (Spark)

```bash
make spark-batch
```

This executes `spark/run_batch.py` with the full pipeline:

1. **Load & Clean** — Parse all 5 CSVs with schema validation
2. **Crime Trends** — Aggregate counts by year/month/day-of-week/hour
3. **Arrest Rates** — Calculate by crime type, district, race
4. **Violence Analysis** — Homicide vs non-fatal, gunshot proportions, top communities
5. **Sex Offender Proximity** — Join with police stations, density per district
6. **K-Means Hotspots** — Cluster crimes at k=10, compute silhouette score
7. **Cross-Correlations** — Pearson r between violence and arrest rates, etc.

Results are written to PostgreSQL (7 tables). Expected runtime: 2–5 minutes.

### Step 4: Start Streaming Pipeline

```bash
make producer
```

This runs the Kafka producer in a separate terminal, reading `crimes.csv` row-by-row and publishing JSON events to the `crime_events` Kafka topic. Producer rate is configurable (default: 1 event/sec).

In another terminal, start the Storm topology:

```bash
make storm
```

The Python topology runner consumes from Kafka and runs the 6-bolt pipeline:
1. **ParseBolt** — Deserialize JSON, validate required fields
2. **DistrictBolt** — Extract district code, route by district
3. **WindowBolt** — Sliding window count per district (5 min window, 1 min slides)
4. **AnomalyBolt** — Compare against absolute threshold (50) and relative baseline (1.5x)
5. **AlertBolt** — Write anomalies to PostgreSQL + MongoDB

Anomalies trigger alerts with severity levels: LOW, MEDIUM, HIGH, CRITICAL.

### Step 5: View Results

#### PostgreSQL (Batch Results)

```bash
psql postgresql://crime_admin:crime_pass@localhost:5432/crime_analytics \
  -c "SELECT dimension, dimension_value, crime_count FROM crime_trends LIMIT 5;"
```

Expected output: Time-indexed crime counts.

#### MongoDB (Real-Time Alerts)

```bash
mongosh mongodb://localhost:27017/crime_analytics \
  --eval "db.alert_logs.find().limit(3).pretty()"
```

Expected output: Alert documents with event counts, severities, timestamps.

#### Dashboard

Open `http://localhost:3000` in a browser. Five pages:
- **Live Alerts** — Real-time anomalies (refreshes every 5 sec)
- **Crime Trends** — Line chart of crime counts by time dimension
- **Hotspot Map** — Geographic heatmap of K-Means cluster centroids
- **Arrest Rates** — Bar charts by crime type, district, race
- **Violence Stats** — Gunshot proportion, homicide counts, top communities

---

## How to Download Datasets

The `scripts/download_data.py` script uses the Chicago Open Data Portal's SODA (Socrata Open Data API) endpoint to fetch live CSVs with optional filtering:

```bash
python scripts/download_data.py \
  --output data/raw \
  --crimes-limit 150000 \
  --arrests-limit 50000 \
  --violence-limit 50000 \
  --sex-offenders-limit 5000 \
  --police-stations-limit 50
```

All parameters are optional (defaults match MANIFEST.txt). The script:
1. Validates directory structure
2. Downloads each CSV with progress bar
3. Verifies row counts match expected ranges
4. Writes metadata to `data/raw/MANIFEST.txt`
5. Reports download times and file sizes

Network-dependent; first run takes ~2–5 minutes on a typical connection.

---

## How to Run Each Layer

### Batch Layer (Spark Analytics)

Run once after downloading datasets:

```bash
make spark-batch
```

**Entry Point:** `spark/run_batch.py`

**Orchestrates:**
- Load all 5 CSVs with schema validation
- Clean: type casting, null handling, normalization
- Compute 5 analytics (trends, arrest rates, violence, hotspots, correlations)
- Write results to PostgreSQL (7 tables)

**Configuration** (via `config/config.yaml`):
- `spark.master` — cluster URL or `local[*]` for local mode
- `spark.executor_memory` — default 2g
- `ml.kmeans.k` — cluster count (default 10)

**Output Tables:**
1. `crime_trends` — Counts by year/month/day-of-week/hour
2. `arrest_rates` — Rates by crime type, district, race
3. `violence_summary` — Homicide, gunshot proportions, top communities
4. `sex_offender_density` — Offender counts per police district
5. `hotspots` — K-Means cluster centroids and stats
6. `correlations` — Pearson r between metric pairs
7. `alerts` — Anomalies written by Storm (also in MongoDB)

**Typical Runtime:** 2–5 minutes (depends on input size and cluster capacity)

### Speed Layer (Kafka + Storm Streaming)

Start producer and topology in separate terminals:

**Terminal 1: Producer**
```bash
make producer
```

**Terminal 2: Topology**
```bash
make storm
```

**Entry Point (Producer):** `kafka/producer.py`

**Entry Point (Topology):** `storm/runner.py`

**Configuration:**
- `kafka.bootstrap_servers` — broker address (default `kafka:9092`)
- `kafka.crime_events_topic` — topic name (default `crime_events`)
- `kafka.producer.rate_per_second` — replay rate (default 1.0)
- `storm.window.size_seconds` — sliding window size (default 300)
- `storm.window.slide_seconds` — slide interval (default 60)
- `storm.anomaly.absolute_threshold` — event count threshold (default 50)
- `storm.anomaly.relative_threshold` — baseline multiplier (default 1.5)

**Topology Pipeline:**
```
KafkaSpout → ParseBolt → DistrictBolt → WindowBolt → AnomalyBolt → AlertBolt
                                                          ↓
                                                      PostgreSQL (alerts table)
                                                           ↓
                                                      MongoDB (alert_logs collection)
```

**Output:**
- PostgreSQL `alerts` table — Schema: district, event_count, threshold, severity, window_seconds
- MongoDB `alert_logs` collection — Full alert documents with raw events

**Real-Time Behavior:**
- Kafka producer publishes 1 event/sec (by default)
- Storm window emits every 60 seconds (sliding window of 5 min)
- Anomaly threshold: event_count > 50 OR event_count > baseline * 1.5
- Severity mapping: LOW (1.0×), MEDIUM (1.5×), HIGH (2.0×), CRITICAL (3.0×)

### Dashboard Layer (Next.js)

Start the Next.js development server:

```bash
make dashboard
```

Or for production:

```bash
docker compose -f docker/docker-compose.yml up crime-dashboard
```

**Port:** 3000

**Pages:**
1. `/` — Live Alerts (real-time anomalies, refreshes 5 sec)
2. `/trends` — Crime Trends (line charts: year, month, day-of-week, hour)
3. `/hotspots` — Hotspot Map (geographic scatter plot of K-Means centroids)
4. `/arrest-rates` — Arrest Rates (bar charts: crime type, district, race)
5. `/violence` — Violence Stats (gunshot proportions, homicide counts, communities)

**API Routes:**
- `GET /api/alerts` — Latest alerts from PostgreSQL
- `GET /api/trends` — Crime trends from PostgreSQL
- `GET /api/hotspots` — K-Means centroids from PostgreSQL
- `GET /api/arrest-rates` — Arrest rate breakdowns from PostgreSQL
- `GET /api/violence` — Violence summary from PostgreSQL

**Data Source:**
- Reads from PostgreSQL (batch analytics)
- Reads from MongoDB (real-time alert logs)

---

## Configuration Reference

All runtime configuration is externalized in `config/config.yaml`. Override any key via environment variables (prefix: uppercase key path, use `_` for dots).

### app (Application Settings)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `app.name` | string | `crime-analytics` | Application identifier |
| `app.environment` | string | `dev` | Deployment environment (dev\|staging\|prod) |
| `app.log_level` | string | `INFO` | Root logging level |

### data (Input Paths)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `data.raw_path` | string | `/app/data/raw` | Directory with CSVs |
| `data.crimes_csv` | string | `/app/data/raw/crimes.csv` | Crime data CSV |
| `data.arrests_csv` | string | `/app/data/raw/arrests.csv` | Arrest data CSV |
| `data.violence_csv` | string | `/app/data/raw/violence.csv` | Violence reduction CSV |
| `data.sex_offenders_csv` | string | `/app/data/raw/sex_offenders.csv` | Sex offender registry CSV |
| `data.police_stations_csv` | string | `/app/data/raw/police_stations.csv` | Police district stations CSV |
| `data.sample_dir` | string | `/app/data/sample` | Synthetic test data directory |

### kafka (Message Queue)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `kafka.bootstrap_servers` | string | `kafka:9092` | Broker address |
| `kafka.client_id` | string | `crime-analytics` | Producer/consumer client ID |
| `kafka.crime_events_topic` | string | `crime_events` | Topic name for events |
| `kafka.producer.rate_per_second` | float | `1.0` | Replay rate (events/sec) |
| `kafka.producer.acks` | string | `all` | Producer acks mode |
| `kafka.producer.retries` | int | `3` | Retry count on failure |
| `kafka.producer.linger_ms` | int | `10` | Batch wait time (ms) |
| `kafka.consumer.group_id` | string | `storm-topology` | Consumer group |
| `kafka.consumer.auto_offset_reset` | string | `latest` | Offset reset policy |
| `kafka.consumer.session_timeout_ms` | int | `15000` | Session timeout (ms) |

### storm (Real-Time Anomaly Detection)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `storm.window.size_seconds` | int | `300` | Sliding window size (5 min) |
| `storm.window.slide_seconds` | int | `60` | Slide interval (1 min) |
| `storm.window.grace_seconds` | int | `30` | Late-arrival grace period |
| `storm.anomaly.absolute_threshold` | int | `50` | Event count threshold |
| `storm.anomaly.relative_threshold` | float | `1.5` | Baseline multiplier |
| `storm.anomaly.baseline_window_seconds` | int | `1800` | Rolling baseline window (30 min) |
| `storm.anomaly.min_samples_for_baseline` | int | `5` | Minimum baseline samples |
| `storm.severity.low` | float | `1.0` | Severity multiplier: LOW |
| `storm.severity.medium` | float | `1.5` | Severity multiplier: MEDIUM |
| `storm.severity.high` | float | `2.0` | Severity multiplier: HIGH |
| `storm.severity.critical` | float | `3.0` | Severity multiplier: CRITICAL |
| `storm.parallelism.parse` | int | `2` | ParseBolt parallelism |
| `storm.parallelism.district` | int | `2` | DistrictBolt parallelism |
| `storm.parallelism.window` | int | `1` | WindowBolt parallelism |
| `storm.parallelism.anomaly` | int | `1` | AnomalyBolt parallelism |
| `storm.parallelism.alert` | int | `1` | AlertBolt parallelism |
| `storm.dead_letter_log_path` | string | `/app/storm/dead_letter.log` | Failed event log |

### spark (Batch Analytics)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `spark.master` | string | `local[*]` | Cluster URL or local mode |
| `spark.app_name` | string | `CrimeAnalyticsBatch` | Application name |
| `spark.log_level` | string | `WARN` | Spark logging level |
| `spark.executor_memory` | string | `2g` | Executor heap size |
| `spark.driver_memory` | string | `2g` | Driver heap size |
| `spark.shuffle_partitions` | int | `8` | Shuffle partition count |
| `spark.timezone` | string | `America/Chicago` | Timezone for timestamp parsing |
| `spark.jars` | list | `[postgresql:42.7.3, mongo-spark:10.3.0]` | External JAR dependencies |
| `ml.kmeans.k` | int | `10` | Cluster count |
| `ml.kmeans.max_iter` | int | `50` | Maximum iterations |
| `ml.kmeans.seed` | int | `42` | Random seed (reproducibility) |
| `ml.hotspot_assignments_sample_size` | int | `5000` | Sample size for cluster assignment |

### postgres (Transactional Database)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `postgres.host` | string | `postgres` | Host address |
| `postgres.port` | int | `5432` | Port |
| `postgres.database` | string | `crime_analytics` | Database name |
| `postgres.user` | string | `crime_admin` | Username |
| `postgres.password` | string | `crime_pass` | Password |
| `postgres.jdbc_url` | string | `jdbc:postgresql://postgres:5432/crime_analytics` | JDBC connection URL |
| `postgres.alerts_table` | string | `alerts` | Table name: real-time alerts |
| `postgres.trends_table` | string | `crime_trends` | Table name: trends |
| `postgres.arrest_rates_table` | string | `arrest_rates` | Table name: arrest rates |
| `postgres.violence_summary_table` | string | `violence_summary` | Table name: violence |
| `postgres.sex_offender_density_table` | string | `sex_offender_density` | Table name: offender density |
| `postgres.hotspots_table` | string | `hotspots` | Table name: K-Means centroids |
| `postgres.correlations_table` | string | `correlations` | Table name: cross-dataset correlations |

### mongo (Document Database)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `mongo.uri` | string | `mongodb://mongo:27017` | Connection URI |
| `mongo.host` | string | `mongo` | Host address |
| `mongo.port` | int | `27017` | Port |
| `mongo.database` | string | `crime_analytics` | Database name |
| `mongo.alert_logs_collection` | string | `alert_logs` | Collection: full alert documents |
| `mongo.raw_events_collection` | string | `raw_events` | Collection: raw Kafka events |
| `mongo.correlations_full_collection` | string | `correlations_full` | Collection: overflow correlation payloads |
| `mongo.raw_events_ttl_seconds` | int | `86400` | TTL for raw events (24 h) |

### dashboard (Web UI)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `dashboard.port` | int | `3000` | Server port |
| `dashboard.refresh_interval_ms` | int | `5000` | UI refresh interval (5 sec) |
| `dashboard.api_base_url` | string | `http://localhost:3000` | API base URL |

### logging (Global Logging)

| Key | Type | Default | Purpose |
|-----|------|---------|---------|
| `logging.level` | string | `INFO` | Root logger level |
| `logging.format` | string | `%(asctime)s [%(name)s] %(levelname)s: %(message)s` | Log format |

---

## Service URLs & Health Checks

| Service | URL | Health Check |
|---------|-----|--------------|
| Spark Master UI | `http://localhost:8080` | Ping, check workers online |
| Spark Worker UI | `http://localhost:8081` | Executor listings |
| Storm Nimbus UI | `http://localhost:8088` | Topology status, bolt statistics |
| PostgreSQL | `localhost:5432` | `psql -U crime_admin -d crime_analytics -c "SELECT 1;"` |
| MongoDB | `localhost:27017` | `mongosh --eval "db.runCommand('ping')"` |
| Kafka (Internal) | `kafka:9092` | `kafka-topics.sh --list --bootstrap-server kafka:9092` |
| Kafka (Host) | `localhost:29092` | Same as above |
| Zookeeper | `localhost:2181` | `zkServer.sh status` |
| Next.js Dashboard | `http://localhost:3000` | HTTP GET to `/`, expect 200 OK |

---

## Database Schemas

### PostgreSQL: crime_trends

```sql
id (BIGSERIAL PRIMARY KEY)
dimension (TEXT)                  -- 'year' | 'month' | 'day_of_week' | 'hour'
dimension_value (TEXT)            -- e.g. '2024', 'March', 'Monday', '14'
crime_count (BIGINT)
primary_type (TEXT, nullable)     -- NULL for totals; specific type for breakdown
computed_at (TIMESTAMPTZ)
```

**Index:** `(dimension, dimension_value)`

### PostgreSQL: arrest_rates

```sql
id (BIGSERIAL PRIMARY KEY)
group_by (TEXT)                   -- 'crime_type' | 'district' | 'race'
group_value (TEXT)                -- e.g. 'BATTERY', '08', 'BLACK'
total_crimes (BIGINT)
total_arrests (BIGINT)
arrest_rate (DOUBLE PRECISION)    -- fraction: 0.0–1.0
rank_in_group (INT, nullable)     -- top-10 rank
computed_at (TIMESTAMPTZ)
```

**Unique:** `(group_by, group_value)` | **Index:** `(group_by, arrest_rate DESC)`

### PostgreSQL: violence_summary

```sql
id (BIGSERIAL PRIMARY KEY)
dimension (TEXT)                  -- 'month_district' | 'gunshot_proportion' | 'top_community'
month (TEXT, nullable)            -- e.g. 'March'
district (TEXT, nullable)         -- leading-zero codes, e.g. '08'
community_area (TEXT, nullable)
homicide_count (BIGINT)
nonfatal_count (BIGINT)
gunshot_count (BIGINT)
total_incidents (BIGINT)
gunshot_proportion (DOUBLE PRECISION, nullable)
computed_at (TIMESTAMPTZ)
```

**Index:** `(dimension)`

### PostgreSQL: sex_offender_density

```sql
id (BIGSERIAL PRIMARY KEY)
district (TEXT)                   -- leading-zero codes
total_offenders (BIGINT)
minor_victim_count (BIGINT)       -- VICTIM_MINOR = 'Y'
district_name (TEXT, nullable)
station_address (TEXT, nullable)
station_lat (DOUBLE PRECISION, nullable)
station_lon (DOUBLE PRECISION, nullable)
computed_at (TIMESTAMPTZ)
```

**Unique:** `(district)` | **Index:** `(district)`

### PostgreSQL: hotspots

```sql
id (BIGSERIAL PRIMARY KEY)
cluster_id (INT)                  -- 0-based cluster index
centroid_lat (DOUBLE PRECISION)
centroid_lon (DOUBLE PRECISION)
crime_count (BIGINT)              -- crimes assigned to cluster
radius_km (DOUBLE PRECISION, nullable)
top_crime_type (TEXT, nullable)
k_value (INT)                     -- k used for clustering
model_version (TEXT, nullable)
computed_at (TIMESTAMPTZ)
```

**Index:** `(centroid_lat, centroid_lon)`

### PostgreSQL: correlations

```sql
id (BIGSERIAL PRIMARY KEY)
correlation_name (TEXT)           -- e.g. 'violence_vs_arrest_rate_by_district'
group_by (TEXT)                   -- 'district' | 'community_area'
group_value (TEXT)
metric_a_name (TEXT)
metric_a_value (DOUBLE PRECISION, nullable)
metric_b_name (TEXT)
metric_b_value (DOUBLE PRECISION, nullable)
pearson_r (DOUBLE PRECISION, nullable)
computed_at (TIMESTAMPTZ)
```

**Index:** `(correlation_name)`, `(group_by, group_value)`

### PostgreSQL: alerts

```sql
id (BIGSERIAL PRIMARY KEY)
district (TEXT)                   -- police district
alert_timestamp (TIMESTAMPTZ)
event_count (INT)
threshold (INT)
severity (TEXT)                   -- 'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL'
window_seconds (INT)              -- default 300
baseline (DOUBLE PRECISION, nullable)
window_start (TIMESTAMPTZ, nullable)
window_end (TIMESTAMPTZ, nullable)
message (TEXT, nullable)
created_at (TIMESTAMPTZ)
```

**Indexes:** `(district)`, `(severity)`, `(alert_timestamp DESC)`

### MongoDB: alert_logs

```json
{
  "alert_id": "uuid-string",
  "district": "08",
  "timestamp": ISODate,
  "event_count": 25,
  "threshold": 10,
  "severity": "HIGH",
  "window_seconds": 300,
  "window": {
    "start": ISODate,
    "end": ISODate,
    "size_seconds": 300
  },
  "raw_events": ["JG123456", ...],
  "events": [
    {
      "case_number": "JG123456",
      "primary_type": "THEFT",
      "block": "001XX N STATE ST",
      "latitude": 41.8781,
      "longitude": -87.6298,
      "date": ISODate
    }
  ],
  "created_at": ISODate
}
```

**Indexes:** `(district, timestamp)`, `(severity)`, `(created_at)` | **TTL:** None (parent collection)

### MongoDB: raw_events

```json
{
  "case_number": "JG123456",
  "date": ISODate,
  "block": "001XX N STATE ST",
  "primary_type": "BATTERY",
  "district": "08",
  "arrest": false,
  "latitude": 41.8781,
  "longitude": -87.6233,
  "ingested_at": ISODate
}
```

**Indexes:** `(case_number)`, `(district, ingested_at)` | **TTL:** 86400 seconds (24 hours) on `ingested_at`

### MongoDB: correlations_full

```json
{
  "correlation_name": "violence_vs_arrest_rate_by_district",
  "computed_at": ISODate,
  "group_by": "district",
  "data_points": [
    { "group_value": "08", "metric_a": 0.72, "metric_b": 14.3 }
  ],
  "pearson_r": 0.61,
  "extra_json": { ... }
}
```

**Indexes:** `(correlation_name)`, `(computed_at)` | **TTL:** None

---

## API Routes

All routes return JSON. Base URL: `http://localhost:3000/api`

### GET /api/alerts

Fetch latest real-time alerts (last 100 in descending timestamp order).

**Response:**
```json
{
  "alerts": [
    {
      "id": 123,
      "district": "08",
      "alert_timestamp": "2024-03-15T14:30:00Z",
      "event_count": 25,
      "threshold": 10,
      "severity": "HIGH",
      "window_seconds": 300,
      "message": "District 08 exceeded threshold with 25 events in 5-min window"
    }
  ]
}
```

### GET /api/trends

Fetch crime trends grouped by dimension.

**Query Parameters:**
- `dimension` (optional): Filter by 'year', 'month', 'day_of_week', or 'hour'

**Response:**
```json
{
  "trends": [
    {
      "dimension": "month",
      "dimension_value": "March",
      "crime_count": 12450,
      "primary_type": null
    }
  ]
}
```

### GET /api/hotspots

Fetch K-Means cluster centroids and statistics.

**Response:**
```json
{
  "hotspots": [
    {
      "cluster_id": 0,
      "centroid_lat": 41.8781,
      "centroid_lon": -87.6298,
      "crime_count": 1250,
      "radius_km": 2.5,
      "top_crime_type": "THEFT"
    }
  ]
}
```

### GET /api/arrest-rates

Fetch arrest rate breakdowns.

**Query Parameters:**
- `group_by` (optional): Filter by 'crime_type', 'district', or 'race'

**Response:**
```json
{
  "arrest_rates": [
    {
      "group_by": "crime_type",
      "group_value": "BATTERY",
      "total_crimes": 5000,
      "total_arrests": 2500,
      "arrest_rate": 0.5
    }
  ]
}
```

### GET /api/violence

Fetch violence summary statistics.

**Response:**
```json
{
  "violence": [
    {
      "dimension": "gunshot_proportion",
      "gunshot_count": 120,
      "total_incidents": 500,
      "gunshot_proportion": 0.24
    }
  ]
}
```

---

## Troubleshooting: Top 10 Issues

### 1. Kafka Broker Not Available

**Symptom:** Producer error: `NoBrokersAvailable`

**Fix:**
```bash
docker compose -f docker/docker-compose.yml logs kafka
```

Wait for healthcheck to pass (look for "started" in logs). Zookeeper must be healthy first:

```bash
docker compose -f docker/docker-compose.yml ps
```

Restart if needed:
```bash
docker compose -f docker/docker-compose.yml restart zookeeper kafka
```

### 2. PostgreSQL Connection Refused

**Symptom:** `psql: error: connection to server at "localhost" (127.0.0.1), port 5432 failed`

**Fix:** Check if Postgres is running and initialized:

```bash
docker compose -f docker/docker-compose.yml ps postgres
docker compose -f docker/docker-compose.yml logs postgres | tail -20
```

If schema init failed, re-init:

```bash
docker compose -f docker/docker-compose.yml restart postgres
sleep 10
```

### 3. CSV Not Found: No Such File or Directory

**Symptom:** `FileNotFoundError: data/raw/crimes.csv`

**Fix:** Download datasets:

```bash
python scripts/download_data.py
```

Verify files exist:

```bash
ls -lh data/raw/
```

Expected: 5 CSVs + MANIFEST.txt

### 4. Storm Topology Exits Immediately

**Symptom:** Storm runner container logs show immediate exit without error

**Fix:** Check config path:

```bash
docker compose -f docker/docker-compose.yml logs crime-storm-runner | head -30
```

Ensure `config/config.yaml` exists and is valid YAML:

```bash
python -c "import yaml; yaml.safe_load(open('config/config.yaml'))"
```

If invalid, revert to defaults from `ARCHITECTURE.md`.

### 5. MongoDB Connection Timeout

**Symptom:** `pymongo.errors.ServerSelectionTimeoutError`

**Fix:** Check Mongo healthcheck:

```bash
docker compose -f docker/docker-compose.yml ps mongo
```

If unhealthy, check logs:

```bash
docker compose -f docker/docker-compose.yml logs mongo | tail -20
```

Restart:

```bash
docker compose -f docker/docker-compose.yml restart mongo
```

### 6. Spark OOM (Out of Memory)

**Symptom:** `java.lang.OutOfMemoryError: Java heap space`

**Fix:** Increase executor/driver memory in `config/config.yaml`:

```yaml
spark:
  executor_memory: 4g  # increase from 2g
  driver_memory: 4g    # increase from 2g
```

Also increase Docker memory limit in `docker-compose.yml`:

```yaml
spark-master:
  # Add to environment or increase container memory
services:
  # Or increase Docker VM memory
```

### 7. Anomaly Detector Never Triggers Alerts

**Symptom:** No rows in `PostgreSQL alerts` table despite producer running

**Fix:** Check thresholds are appropriate:

```yaml
storm:
  anomaly:
    absolute_threshold: 50   # may be too high
    relative_threshold: 1.5
```

Lower the threshold to match input rate. If producer sends 1 event/sec over 5-min window:
- Window has ~300 events → both thresholds should trigger

Verify producer is actually sending:

```bash
# In another terminal, consume from Kafka
docker compose -f docker/docker-compose.yml exec -it kafka \
  kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic crime_events --max-messages 5
```

### 8. Dashboard Shows No Data

**Symptom:** Empty pages, "No data available"

**Fix:** Verify Spark batch ran successfully:

```bash
psql postgresql://crime_admin:crime_pass@localhost:5432/crime_analytics \
  -c "SELECT COUNT(*) FROM crime_trends;"
```

Expected: > 0 rows

If 0 rows, run batch:

```bash
make spark-batch
```

Also check API routes directly:

```bash
curl http://localhost:3000/api/trends | jq .
```

### 9. Duplicate Alerts in PostgreSQL

**Symptom:** Same alert written multiple times

**Fix:** This is expected behavior during rolling windows. Each slide_seconds interval emits a window count. If it exceeds the threshold, an alert fires. Check `storm.window.slide_seconds` in config.yaml (default: 60 sec).

To reduce frequency:
```yaml
storm:
  window:
    slide_seconds: 300  # slide only at end of window
```

### 10. Schema Mismatch: Missing Columns

**Symptom:** `Unexpected fields in CSV` or `Struct field mismatch`

**Fix:** Verify CSV columns match StructType definitions. Download a fresh CSV:

```bash
rm data/raw/crimes.csv
python scripts/download_data.py
```

If column names changed on Chicago portal, update the StructType in `spark/schemas/crime_schema.py` to match actual CSV header row. Run a quick validation:

```bash
python -c "
import csv
with open('data/raw/crimes.csv') as f:
    reader = csv.DictReader(f)
    row = next(reader)
    print(f'Columns: {list(row.keys())[:10]}')
"
```

Compare against expected columns in `ARCHITECTURE.md` Section 2.1.1.

---

## Development Workflow

### Adding a New Analytic

Example: Add "robbery hotspots by hour" analytic.

**Step 1:** Create the computation module

```bash
touch spark/analytics/robbery_hourly.py
```

**Step 2:** Implement compute function

```python
from pyspark.sql import DataFrame

def compute_robbery_hourly(crimes_df: DataFrame) -> DataFrame:
    """Compute hourly robbery counts."""
    return crimes_df.filter(crimes_df.primary_type == "ROBBERY") \
        .groupBy("hour").agg({"case_number": "count"}) \
        .orderBy("hour")
```

**Step 3:** Add to main batch orchestrator

Edit `spark/run_batch.py`:

```python
from spark.analytics.robbery_hourly import compute_robbery_hourly

# In main():
logger.info("STEP N: Computing robbery hourly...")
robbery_hourly = compute_robbery_hourly(crimes)
write_to_postgres(robbery_hourly, "robbery_hourly", "overwrite", pg_config)
```

**Step 4:** Create PostgreSQL table

Edit `db/postgres_init.sql`:

```sql
CREATE TABLE IF NOT EXISTS robbery_hourly (
    id BIGSERIAL PRIMARY KEY,
    hour INT NOT NULL,
    robbery_count BIGINT NOT NULL,
    computed_at TIMESTAMPTZ DEFAULT NOW()
);
```

**Step 5:** Update dashboard

Add API route in `dashboard/app/api/robbery-hourly/route.ts`:

```typescript
export async function GET() {
  const query = `SELECT hour, robbery_count FROM robbery_hourly ORDER BY hour`;
  const result = await postgres.query(query);
  return NextResponse.json(result.rows);
}
```

Add a new page `dashboard/app/robbery/page.tsx` with chart visualization.

### Extending a Bolt

Example: Add deduplication to ParseBolt.

**File:** `storm/bolts/parse_bolt.py`

**Current:**
```python
def process(self, tuple_in):
    # Deserialize JSON, validate fields
```

**Extended:**
```python
def __init__(self):
    super().__init__()
    self.seen_case_numbers = set()

def process(self, tuple_in):
    # ... existing parse logic ...
    
    # NEW: Skip duplicates
    case_number = event.get("case_number")
    if case_number in self.seen_case_numbers:
        self.logger.warning("Duplicate case_number: %s", case_number)
        return None
    
    self.seen_case_numbers.add(case_number)
    
    # ... emit parsed tuple ...
```

**Testing:**
```bash
cd tests
python -m pytest test_parse_bolt.py::test_deduplication -v
```

**Deployment:**
```bash
docker compose -f docker/docker-compose.yml up --build crime-storm-runner
```

---

## License

This project uses open datasets from the Chicago Open Data Portal (public domain). Code is proprietary to Haider (University of Birmingham, Fundamentals of Big Data Analytics CS4109).

## Attribution

**Data Sources:**
- Chicago Crime Data: https://data.cityofchicago.org/resource/ijzp-q8t2.csv
- Chicago Arrests: https://data.cityofchicago.org/resource/dpt3-jri9.csv
- Chicago Violence Reduction: https://data.cityofchicago.org/resource/gumc-mgzr.csv
- Chicago Sex Offenders: https://data.cityofchicago.org/resource/vc9r-bqvy.csv
- Chicago Police Stations: https://data.cityofchicago.org/resource/z8bn-74gv.csv

## AI Disclosure

**Per PDF §9 requirement:** This project uses AI assistants (Claude Code, Anthropic) for:
- Code generation (Spark analytics, Storm bolts, API routes)
- Documentation authoring (README, REPORT, architecture specs)
- Configuration scaffolding (docker-compose, config.yaml templates)

**Hand-written components:**
- Core business logic (ParseBolt JSON parsing, AnomalyBolt threshold logic, WindowBolt sliding window)
- Dataset-specific cleaning logic (crime_schema.py, arrests preprocessing)
- Spark/Kafka integration orchestration

See `docs/REPORT.md` § 9 for detailed disclosure.

---

**Updated:** 2026-04-28  
**Version:** 1.0  
**Status:** Production-Ready
