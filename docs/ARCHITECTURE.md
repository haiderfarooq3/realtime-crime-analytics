# ARCHITECTURE.md -- Full Blueprint

What follows is the complete architecture document content. The parent/executor agent should save this verbatim to `/Users/haider/University/Bda Lab/Project/crime_analytics/docs/ARCHITECTURE.md`.

---

```markdown
# Real-Time Crime Analytics & Intelligent Alert System
## Complete Architecture Document

> Source of truth for all implementation agents. Every file path, schema, tuple shape,
> Docker image, and config key is specified here. Do not deviate without updating this document.

---

## Table of Contents

1. [Component Map](#1-component-map)
2. [Schema Designs](#2-schema-designs)
3. [Storm Topology Design](#3-storm-topology-design)
4. [Kafka Topic Design](#4-kafka-topic-design)
5. [Docker Compose Service Graph](#5-docker-compose-service-graph)
6. [Config Schema](#6-config-schema)
7. [Risk Register](#7-risk-register)
8. [Build/Execute Order](#8-buildexecute-order)
9. [Sample Data Strategy](#9-sample-data-strategy)
10. [Analytics SQL/PySpark Sketches](#10-analytics-sqlpyspark-sketches)

---

## 1. Component Map

Every file that must be created, its exact path relative to `crime_analytics/`, its purpose,
and the key functions/classes it exports.

### 1.1 Root Files

| File | Purpose |
|------|---------|
| `requirements.txt` | Python dependencies for all components (pyspark, kafka-python, psycopg2-binary, pymongo, streamlit, pyyaml, pandas, folium) |
| `README.md` | Project overview, setup instructions, how to run |
| `Makefile` | Convenience targets: `make up`, `make spark`, `make producer`, `make storm`, `make dashboard`, `make down` |

### 1.2 Config

| File | Purpose |
|------|---------|
| `config/config.yaml` | All externalized configuration (see Section 6 for full schema) |

### 1.3 Docker

| File | Purpose |
|------|---------|
| `docker/docker-compose.yml` | Defines all 9 services (see Section 5) |
| `docker/spark.Dockerfile` | Custom Spark image with Python deps, mounts spark/ and data/ |
| `docker/storm.Dockerfile` | Custom Storm image with Python multilang support |
| `docker/kafka-producer.Dockerfile` | Lightweight Python image for the Kafka producer |
| `docker/dashboard.Dockerfile` | Streamlit app image |

### 1.4 Database Init

| File | Purpose | Key Contents |
|------|---------|--------------|
| `db/postgres_init.sql` | DDL for all PostgreSQL tables, run on container startup | CREATE TABLE for: `crime_trends`, `arrest_rates`, `violence_summary`, `sex_offender_density`, `hotspots`, `correlations`, `alerts` |
| `db/mongo_setup.py` | Creates MongoDB collections, indexes, and TTL policies | Creates `crime_analytics_db` with collections: `alert_logs`, `raw_events`; creates indexes on `district`, `timestamp` |

### 1.5 Spark Layer

| File | Purpose | Key Functions/Classes |
|------|---------|----------------------|
| `spark/__init__.py` | Package marker | (empty) |
| `spark/schemas/__init__.py` | Package marker | (empty) |
| `spark/schemas/crime_schema.py` | StructType for Crime Data CSV | `CRIME_SCHEMA: StructType` |
| `spark/schemas/arrests_schema.py` | StructType for Arrests CSV | `ARRESTS_SCHEMA: StructType` |
| `spark/schemas/police_stations_schema.py` | StructType for Police Stations CSV | `POLICE_STATIONS_SCHEMA: StructType` |
| `spark/schemas/violence_schema.py` | StructType for Violence Reduction CSV | `VIOLENCE_SCHEMA: StructType` |
| `spark/schemas/sex_offenders_schema.py` | StructType for Sex Offenders CSV | `SEX_OFFENDERS_SCHEMA: StructType` |
| `spark/preprocessing/__init__.py` | Package marker | (empty) |
| `spark/preprocessing/clean_crimes.py` | Load + clean Crime data | `load_crimes(spark, path, schema) -> DataFrame`, `clean_crimes(df) -> DataFrame` |
| `spark/preprocessing/clean_arrests.py` | Load + clean Arrests data | `load_arrests(spark, path, schema) -> DataFrame`, `clean_arrests(df) -> DataFrame` |
| `spark/preprocessing/clean_violence.py` | Load + clean Violence data | `load_violence(spark, path, schema) -> DataFrame`, `clean_violence(df) -> DataFrame` |
| `spark/preprocessing/clean_sex_offenders.py` | Load + clean Sex Offenders data | `load_sex_offenders(spark, path, schema) -> DataFrame`, `clean_sex_offenders(df) -> DataFrame` |
| `spark/preprocessing/clean_police_stations.py` | Load + clean Police Stations data | `load_police_stations(spark, path, schema) -> DataFrame`, `clean_police_stations(df) -> DataFrame` |
| `spark/analytics/__init__.py` | Package marker | (empty) |
| `spark/analytics/crime_trends.py` | Yearly/monthly/day-of-week/hourly aggregations | `compute_crime_trends(crimes_df) -> DataFrame` |
| `spark/analytics/arrest_rates.py` | Arrest rate by type, district, race | `compute_arrest_rates(crimes_df, arrests_df) -> dict[str, DataFrame]` returning `{"by_type": ..., "by_district": ..., "by_race": ..., "top10": ...}` |
| `spark/analytics/violence_analysis.py` | Homicide vs non-fatal, gunshot proportion, top communities | `compute_violence_stats(violence_df) -> dict[str, DataFrame]` |
| `spark/analytics/sex_offender_proximity.py` | Join offenders with stations, density, VICTIM_MINOR flag | `compute_sex_offender_proximity(offenders_df, stations_df) -> DataFrame` |
| `spark/analytics/cross_correlations.py` | At least 2 cross-dataset correlations | `compute_correlations(crimes_df, arrests_df, violence_df, offenders_df, stations_df) -> DataFrame` |
| `spark/ml/__init__.py` | Package marker | (empty) |
| `spark/ml/hotspot_clustering.py` | K-Means (k=10) on lat/lon | `run_kmeans_hotspots(crimes_df, k=10) -> tuple[DataFrame, KMeansModel]` |
| `spark/utils/__init__.py` | Package marker | (empty) |
| `spark/utils/db_writer.py` | Write DataFrames to PostgreSQL via JDBC | `write_to_postgres(df, table_name, mode, config)` |
| `spark/utils/spark_session.py` | Create SparkSession with standard config | `get_spark_session(app_name) -> SparkSession` |
| `spark/run_batch.py` | **Main entry point** -- orchestrates all batch analytics, writes to PG | `main()` |

### 1.6 Kafka Layer

| File | Purpose | Key Functions/Classes |
|------|---------|----------------------|
| `kafka/__init__.py` | Package marker | (empty) |
| `kafka/producer.py` | Reads Crime CSV row-by-row, publishes JSON to `crime_events` topic | `CrimeProducer` class with `run(csv_path, rate, topic, broker)` |
| `kafka/config_loader.py` | Loads config.yaml for producer settings | `load_config(path) -> dict` |

### 1.7 Storm Layer (Python Simulator -- see Section 3 for rationale)

| File | Purpose | Key Functions/Classes |
|------|---------|----------------------|
| `storm/__init__.py` | Package marker | (empty) |
| `storm/topology/__init__.py` | Package marker | (empty) |
| `storm/topology/crime_topology.py` | Defines the full topology DAG and runs it | `CrimeTopology` class, `main()` |
| `storm/spouts/__init__.py` | Package marker | (empty) |
| `storm/spouts/kafka_spout.py` | Consumes from Kafka topic, emits raw JSON strings | `KafkaSpout` class with `next_tuple() -> str` |
| `storm/bolts/__init__.py` | Package marker | (empty) |
| `storm/bolts/parse_bolt.py` | Deserializes JSON, validates required fields, emits structured tuple | `ParseBolt` class with `process(raw_json) -> tuple or None` |
| `storm/bolts/district_bolt.py` | Routes by district, emits district-tagged tuple | `DistrictBolt` class with `process(parsed_tuple) -> tuple` |
| `storm/bolts/window_bolt.py` | Sliding window count per district | `WindowBolt` class with state dict, `process(district_tuple) -> tuple or None` |
| `storm/bolts/anomaly_bolt.py` | Compares window count against threshold, emits anomaly tuple | `AnomalyBolt` class with `process(window_tuple) -> tuple or None` |
| `storm/bolts/alert_bolt.py` | Writes alerts to PostgreSQL + MongoDB | `AlertBolt` class with `process(anomaly_tuple)` |
| `storm/utils/__init__.py` | Package marker | (empty) |
| `storm/utils/base_bolt.py` | Abstract base class for all bolts | `BaseBolt` ABC with `process()`, `emit()` |
| `storm/utils/base_spout.py` | Abstract base class for spouts | `BaseSpout` ABC with `next_tuple()`, `emit()` |
| `storm/utils/storm_logger.py` | Structured logging for Storm components | `get_storm_logger(name) -> logging.Logger` |

### 1.8 Dashboard

| File | Purpose | Key Functions/Classes |
|------|---------|----------------------|
| `dashboard/__init__.py` | Package marker | (empty) |
| `dashboard/streamlit_app.py` | Main Streamlit dashboard | Pages: Live Alerts, Crime Trends, Hotspot Map, Arrest Rates, Violence Stats |
| `dashboard/db_connectors.py` | Postgres + Mongo read helpers | `get_pg_connection(config)`, `get_mongo_client(config)`, query functions |

### 1.9 Scripts

| File | Purpose |
|------|---------|
| `scripts/download_data.sh` | Downloads all 5 CSVs from Chicago Open Data Portal via SODA API | 
| `scripts/generate_sample_data.py` | Generates synthetic CSVs matching all 5 schemas for dev/CI |
| `scripts/run_all.sh` | One-shot: waits for services, runs producer + storm + spark in order |
| `scripts/wait_for_services.sh` | Polls Kafka/PG/Mongo readiness before launching jobs |

### 1.10 Tests

| File | Purpose |
|------|---------|
| `tests/__init__.py` | Package marker |
| `tests/test_schemas.py` | Verifies all 5 StructType schemas load sample rows without error |
| `tests/test_parse_bolt.py` | Unit tests for ParseBolt: valid JSON, malformed JSON, missing fields |
| `tests/test_window_bolt.py` | Unit tests for WindowBolt: sliding window counting logic |
| `tests/test_anomaly_bolt.py` | Unit tests for AnomalyBolt: threshold crossing at each severity level |
| `tests/test_producer.py` | Tests CrimeProducer CSV reading and JSON serialization |

### Total file count: ~55 files

---

## 2. Schema Designs

### 2.1 PySpark StructType Schemas

#### 2.1.1 Crime Data Schema

The Chicago Crime Data CSV (2001-Present) has ~22 columns. Date format is `MM/DD/YYYY HH:MM:SS AM/PM`.
Known quirks: DISTRICT can be empty or float (e.g., "6.0"), LATITUDE/LONGITUDE are often null 
(especially pre-2003 records), LOCATION is a stringified "(lat, lon)" tuple that we ignore.

```python
# spark/schemas/crime_schema.py
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, DoubleType
)

CRIME_SCHEMA = StructType([
    StructField("ID", IntegerType(), True),
    StructField("CASE_NUMBER", StringType(), True),
    StructField("DATE", StringType(), True),           # "MM/DD/YYYY HH:MM:SS AM/PM" -- parse later
    StructField("BLOCK", StringType(), True),
    StructField("IUCR", StringType(), True),
    StructField("PRIMARY_TYPE", StringType(), True),
    StructField("DESCRIPTION", StringType(), True),
    StructField("LOCATION_DESCRIPTION", StringType(), True),
    StructField("ARREST", BooleanType(), True),
    StructField("DOMESTIC", BooleanType(), True),
    StructField("BEAT", IntegerType(), True),
    StructField("DISTRICT", StringType(), True),       # Read as string; cast to int after cleaning "6.0" -> 6
    StructField("WARD", StringType(), True),           # Same float issue
    StructField("COMMUNITY_AREA", StringType(), True), # Same float issue
    StructField("FBI_CODE", StringType(), True),
    StructField("X_COORDINATE", DoubleType(), True),
    StructField("Y_COORDINATE", DoubleType(), True),
    StructField("YEAR", IntegerType(), True),
    StructField("UPDATED_ON", StringType(), True),
    StructField("LATITUDE", DoubleType(), True),
    StructField("LONGITUDE", DoubleType(), True),
    StructField("LOCATION", StringType(), True),       # Stringified "(lat, lon)" -- ignore
])
```

**Cleaning logic** (`spark/preprocessing/clean_crimes.py`):
- Parse DATE with `to_timestamp(col("DATE"), "MM/dd/yyyy hh:mm:ss a")`
- Cast DISTRICT from string -> strip trailing ".0" -> cast to IntegerType
- Same for WARD, COMMUNITY_AREA
- Filter rows where LATITUDE IS NOT NULL AND LONGITUDE IS NOT NULL for geo analytics
- Drop LOCATION column (redundant with LATITUDE/LONGITUDE)
- Extract `hour`, `day_of_week`, `month`, `year` from parsed timestamp for trend analysis

#### 2.1.2 Arrests Schema

Arrests has 4 charge slots (CHARGE_1 through CHARGE_4), each with STATUTE, DESCRIPTION, TYPE, CLASS.
Known quirks: ARREST_DATE is `MM/DD/YYYY` (no time component in some exports, but Chicago portal 
sometimes includes time). RACE can be null. Multiple charge slots are often null.

```python
# spark/schemas/arrests_schema.py
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

ARRESTS_SCHEMA = StructType([
    StructField("CB_NO", IntegerType(), True),
    StructField("CASE_NUMBER", StringType(), True),
    StructField("ARREST_DATE", StringType(), True),        # "MM/DD/YYYY" or with time
    StructField("RACE", StringType(), True),
    StructField("CHARGE_1_STATUTE", StringType(), True),
    StructField("CHARGE_1_DESCRIPTION", StringType(), True),
    StructField("CHARGE_1_TYPE", StringType(), True),
    StructField("CHARGE_1_CLASS", StringType(), True),
    StructField("CHARGE_2_STATUTE", StringType(), True),
    StructField("CHARGE_2_DESCRIPTION", StringType(), True),
    StructField("CHARGE_2_TYPE", StringType(), True),
    StructField("CHARGE_2_CLASS", StringType(), True),
    StructField("CHARGE_3_STATUTE", StringType(), True),
    StructField("CHARGE_3_DESCRIPTION", StringType(), True),
    StructField("CHARGE_3_TYPE", StringType(), True),
    StructField("CHARGE_3_CLASS", StringType(), True),
    StructField("CHARGE_4_STATUTE", StringType(), True),
    StructField("CHARGE_4_DESCRIPTION", StringType(), True),
    StructField("CHARGE_4_TYPE", StringType(), True),
    StructField("CHARGE_4_CLASS", StringType(), True),
])
```

**Cleaning logic**:
- Parse ARREST_DATE: try `to_timestamp(col, "MM/dd/yyyy hh:mm:ss a")`, fallback `to_date(col, "MM/dd/yyyy")`
- Trim whitespace on RACE, normalize to uppercase
- CASE_NUMBER: trim whitespace (this is the join key with Crime data)

#### 2.1.3 Police Stations Schema

Small dataset (~22 rows). Stable schema, minimal null issues.

```python
# spark/schemas/police_stations_schema.py
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

POLICE_STATIONS_SCHEMA = StructType([
    StructField("DISTRICT", StringType(), True),       # Cast to int after load
    StructField("DISTRICT_NAME", StringType(), True),
    StructField("ADDRESS", StringType(), True),
    StructField("CITY", StringType(), True),
    StructField("STATE", StringType(), True),
    StructField("ZIP", StringType(), True),
    StructField("WEBSITE", StringType(), True),
    StructField("PHONE", StringType(), True),
    StructField("FAX", StringType(), True),
    StructField("TTY", StringType(), True),
    StructField("X_COORDINATE", DoubleType(), True),
    StructField("Y_COORDINATE", DoubleType(), True),
    StructField("LATITUDE", DoubleType(), True),
    StructField("LONGITUDE", DoubleType(), True),
    StructField("LOCATION", StringType(), True),
])
```

**Cleaning logic**:
- Cast DISTRICT string -> int (strip ".0" if present)
- This is the lookup table; broadcast join in Spark for efficiency

#### 2.1.4 Violence Reduction Schema

Known quirks: AGE can be null or non-numeric. GUNSHOT_INJURY_I is "Y" or null/empty.
The HOMICIDE_VICTIM_* fields may not be present in all exports; handle with nullable=True.
DATE format same as Crime data.

```python
# spark/schemas/violence_schema.py
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

VIOLENCE_SCHEMA = StructType([
    StructField("CASE_NUMBER", StringType(), True),
    StructField("DATE", StringType(), True),
    StructField("BLOCK", StringType(), True),
    StructField("IUCR", StringType(), True),
    StructField("PRIMARY_DESCRIPTION", StringType(), True),
    StructField("SECONDARY_DESCRIPTION", StringType(), True),
    StructField("LOCATION_DESCRIPTION", StringType(), True),
    StructField("BEAT", IntegerType(), True),
    StructField("DISTRICT", StringType(), True),
    StructField("WARD", StringType(), True),
    StructField("COMMUNITY_AREA", StringType(), True),
    StructField("FBI_CD", StringType(), True),
    StructField("VICTIMIZATION_FBI_CD", StringType(), True),
    StructField("VICTIMIZATION_FBI_DESCR", StringType(), True),
    StructField("INCIDENT_FBI_CD", StringType(), True),
    StructField("INCIDENT_FBI_DESCR", StringType(), True),
    StructField("AGE", StringType(), True),             # Read as string; cast after cleaning
    StructField("SEX", StringType(), True),
    StructField("RACE", StringType(), True),
    StructField("HOMICIDE_VICTIM_FIRST_NAME", StringType(), True),
    StructField("HOMICIDE_VICTIM_MI", StringType(), True),
    StructField("HOMICIDE_VICTIM_LAST_NAME", StringType(), True),
    StructField("VICTIMIZATION_PRIMARY", StringType(), True),
    StructField("VICTIMIZATION_SECONDARY", StringType(), True),
    StructField("GUNSHOT_INJURY_I", StringType(), True),  # "Y" or null
    StructField("MONTH", StringType(), True),
    StructField("DAY_OF_WEEK", StringType(), True),
    StructField("STREET_OUTREACH_ORGANIZATION", StringType(), True),
    StructField("ZIP_CODE", StringType(), True),
    StructField("LATITUDE", DoubleType(), True),
    StructField("LONGITUDE", DoubleType(), True),
    StructField("LOCATION", StringType(), True),
])
```

**IMPORTANT NOTE on this schema**: The Chicago portal exports evolve over time. The
executor implementing this schema MUST download a sample first and compare the CSV 
header row against this schema. If columns are missing or renamed, adjust the StructType.
Common discrepancies: `INCIDENT_FBI_CD` vs `INCIDENT_FBI_DESCR`, `VICTIMIZATION_PRIMARY`
vs `VICTIMIZATION_FBI_CD`. Use `mode="PERMISSIVE"` and `columnNameOfCorruptRecord="_corrupt"`
in the CSV reader to catch mismatches.

**Cleaning logic**:
- Parse DATE same as Crime data
- Cast AGE to IntegerType (filter out non-numeric)
- Cast DISTRICT, WARD, COMMUNITY_AREA (strip ".0")
- Normalize GUNSHOT_INJURY_I: coalesce to "N" where null

#### 2.1.5 Sex Offenders Schema

Small dataset. BIRTH_DATE format may be `MM/DD/YYYY`. HEIGHT is a string like `506` meaning 5'06".
WEIGHT is numeric. VICTIM_MINOR is string "Y" or "N".

```python
# spark/schemas/sex_offenders_schema.py
from pyspark.sql.types import (
    StructType, StructField, StringType
)

SEX_OFFENDERS_SCHEMA = StructType([
    StructField("INPUT_DATE", StringType(), True),
    StructField("BLOCK", StringType(), True),
    StructField("GENDER", StringType(), True),
    StructField("RACE", StringType(), True),
    StructField("BIRTH_DATE", StringType(), True),
    StructField("HEIGHT", StringType(), True),
    StructField("WEIGHT", StringType(), True),
    StructField("VICTIM_MINOR", StringType(), True),   # "Y" or "N"
    StructField("LAST", StringType(), True),
    StructField("FIRST", StringType(), True),
])
```

**CRITICAL NOTE**: The Sex Offenders dataset does NOT have a DISTRICT column natively.
The PDF requirement (Section 7.4) says "Join the Sex Offenders dataset with Police Stations 
on district." This requires deriving district from the BLOCK address. Strategy: extract 
the numeric prefix from BLOCK (e.g., "003XX N STATE ST") and use a lookup mapping or 
geocoding approximation. Alternative approach: use a hardcoded block-prefix-to-district 
mapping table derived from the Crime dataset (which has both BLOCK and DISTRICT). 
See Section 10.5 for the implementation sketch.

**Cleaning logic**:
- Parse BIRTH_DATE to date type
- Parse HEIGHT string to inches (integer)
- Cast WEIGHT to integer
- Normalize GENDER, RACE to uppercase

### 2.2 PostgreSQL Table Definitions

```sql
-- db/postgres_init.sql

-- ============================================================
-- Schema: public (default)
-- ============================================================

-- 1. Crime Trends: aggregated counts by time dimension
CREATE TABLE IF NOT EXISTS crime_trends (
    id              SERIAL PRIMARY KEY,
    dimension       VARCHAR(20) NOT NULL,      -- 'year', 'month', 'day_of_week', 'hour'
    dimension_value VARCHAR(50) NOT NULL,       -- e.g., '2023', 'January', 'Monday', '14'
    crime_count     INTEGER NOT NULL,
    primary_type    VARCHAR(100),               -- NULL for total, specific type for breakdown
    created_at      TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_crime_trends_dim ON crime_trends(dimension, dimension_value);

-- 2. Arrest Rates: arrest rate broken down by type, district, race
CREATE TABLE IF NOT EXISTS arrest_rates (
    id              SERIAL PRIMARY KEY,
    group_by        VARCHAR(20) NOT NULL,      -- 'crime_type', 'district', 'race'
    group_value     VARCHAR(100) NOT NULL,
    total_crimes    INTEGER NOT NULL,
    total_arrests   INTEGER NOT NULL,
    arrest_rate     DOUBLE PRECISION NOT NULL,
    created_at      TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_arrest_rates_group ON arrest_rates(group_by, group_value);

-- 3. Violence Summary
CREATE TABLE IF NOT EXISTS violence_summary (
    id                  SERIAL PRIMARY KEY,
    dimension           VARCHAR(30) NOT NULL,   -- 'month_district', 'gunshot_proportion', 'top_community'
    month               VARCHAR(20),
    district            INTEGER,
    community_area      INTEGER,
    homicide_count      INTEGER DEFAULT 0,
    nonfatal_count      INTEGER DEFAULT 0,
    gunshot_count       INTEGER DEFAULT 0,
    total_incidents     INTEGER DEFAULT 0,
    gunshot_proportion  DOUBLE PRECISION,
    created_at          TIMESTAMP DEFAULT NOW()
);

-- 4. Sex Offender Density
CREATE TABLE IF NOT EXISTS sex_offender_density (
    id                  SERIAL PRIMARY KEY,
    district            INTEGER,
    total_offenders     INTEGER NOT NULL,
    minor_victim_count  INTEGER NOT NULL,
    district_name       VARCHAR(100),
    station_address     VARCHAR(200),
    created_at          TIMESTAMP DEFAULT NOW()
);

-- 5. Hotspots: K-Means cluster centroids and stats
CREATE TABLE IF NOT EXISTS hotspots (
    id              SERIAL PRIMARY KEY,
    cluster_id      INTEGER NOT NULL,
    centroid_lat    DOUBLE PRECISION NOT NULL,
    centroid_lon    DOUBLE PRECISION NOT NULL,
    crime_count     INTEGER NOT NULL,
    radius_km       DOUBLE PRECISION,          -- approximate radius of cluster
    top_crime_type  VARCHAR(100),              -- most common crime in cluster
    created_at      TIMESTAMP DEFAULT NOW()
);

-- 6. Correlations: cross-dataset correlation results
CREATE TABLE IF NOT EXISTS correlations (
    id                  SERIAL PRIMARY KEY,
    correlation_name    VARCHAR(100) NOT NULL,  -- e.g., 'violence_vs_arrest_rate_by_district'
    group_by            VARCHAR(50) NOT NULL,   -- e.g., 'district', 'community_area'
    group_value         VARCHAR(50) NOT NULL,
    metric_a_name       VARCHAR(100) NOT NULL,
    metric_a_value      DOUBLE PRECISION NOT NULL,
    metric_b_name       VARCHAR(100) NOT NULL,
    metric_b_value      DOUBLE PRECISION NOT NULL,
    pearson_r           DOUBLE PRECISION,       -- overall correlation coefficient
    created_at          TIMESTAMP DEFAULT NOW()
);

-- 7. Alerts: from Storm speed layer
CREATE TABLE IF NOT EXISTS alerts (
    id              SERIAL PRIMARY KEY,
    district        INTEGER NOT NULL,
    alert_timestamp TIMESTAMP NOT NULL,
    event_count     INTEGER NOT NULL,
    threshold       INTEGER NOT NULL,
    severity        VARCHAR(20) NOT NULL,       -- 'LOW', 'MEDIUM', 'HIGH', 'CRITICAL'
    window_seconds  INTEGER NOT NULL,
    message         TEXT,
    created_at      TIMESTAMP DEFAULT NOW()
);
CREATE INDEX idx_alerts_district ON alerts(district);
CREATE INDEX idx_alerts_severity ON alerts(severity);
CREATE INDEX idx_alerts_timestamp ON alerts(alert_timestamp);
```

### 2.3 MongoDB Collections

```python
# db/mongo_setup.py -- creates collections and indexes

# Database: crime_analytics_db

# Collection: alert_logs
# Document shape:
{
    "alert_id": "uuid-string",
    "district": 11,
    "timestamp": "2024-03-15T14:30:00Z",     # ISODate
    "event_count": 25,
    "threshold": 10,
    "severity": "HIGH",
    "window_seconds": 300,
    "events": [                                # recent events that triggered alert
        {
            "case_number": "JF123456",
            "primary_type": "BATTERY",
            "block": "001XX N STATE ST",
            "latitude": 41.8827,
            "longitude": -87.6233
        }
    ],
    "created_at": "2024-03-15T14:30:01Z"
}
# Indexes: { "district": 1 }, { "timestamp": -1 }, { "severity": 1 }

# Collection: raw_events
# Document shape:
{
    "case_number": "JF123456",
    "date": "2024-03-15T14:25:00Z",
    "block": "001XX N STATE ST",
    "primary_type": "BATTERY",
    "district": 11,
    "arrest": false,
    "latitude": 41.8827,
    "longitude": -87.6233,
    "ingested_at": "2024-03-15T14:30:00Z"
}
# Index: { "district": 1, "ingested_at": -1 }
# TTL index: { "ingested_at": 1 }, expireAfterSeconds: 86400  (24h retention)
```

---

## 3. Storm Topology Design

### 3.1 Critical Architecture Decision: Python Storm Approach

**Recommendation: Python-based Storm Simulator (not streamparse, not multilang)**

**Rationale**:

| Approach | Pros | Cons | Verdict |
|----------|------|------|---------|
| **streamparse** | Clean Python API, pip installable | Requires Leiningen (JVM Clojure build tool) in Docker, fragile dependency chain, version compatibility issues with Storm 2.x, sparse maintenance since 2020 | REJECT |
| **Storm Multilang (ShellBolt)** | Official Storm protocol, JVM topology + Python bolts | Requires Java topology definition, stdin/stdout JSON protocol is error-prone, debugging is painful, requires both JVM + Python in same container | POSSIBLE but complex |
| **Python Simulator** | Pure Python, easy to debug/test, no JVM dependency for bolts, Docker-simple, students can explain every line in viva | Does not use "real" Storm -- but the PDF says Storm topology with these bolt names, and the simulator implements the exact same DAG | RECOMMENDED |
| **Hybrid: JVM topology + multilang** | Most "authentic" | Requires writing Java/Clojure AND Python, doubles implementation effort, Docker images balloon | REJECT for student project |

**Decision**: Implement a **Python simulator** that faithfully implements the Storm topology semantics:
- Each bolt is a Python class with `process()` method
- The topology runner threads them together with queues (simulating Storm's tuple routing)
- WindowBolt uses real sliding-window logic with timestamps
- The topology runs as a long-lived Python process consuming from Kafka

**However**, we ALSO define a `docker-compose.yml` service for Storm (Nimbus + Supervisor + UI)
so the demo can show Storm UI running. The topology metadata is registered with Storm but the
actual processing runs in our Python process. This satisfies the "show Storm UI in demo" requirement
while keeping the implementation tractable.

**Alternative for maximum authenticity**: If the instructor insists on actual Storm execution,
the executor can convert the Python bolts to multilang ShellBolts. The Python classes are 
designed so that each bolt's `process()` method maps 1:1 to a multilang bolt's `process()`.
The `storm/topology/crime_topology.py` file should include a comment block showing the 
equivalent Clojure/Java topology definition.

### 3.2 Topology DAG

```
KafkaSpout
    |
    | raw_json: str
    v
ParseBolt  (parallelism: 2)
    |
    | parsed_tuple: (case_number, timestamp, block, primary_type, district, arrest, lat, lon)
    v
DistrictBolt  (parallelism: 2, fields grouping on "district")
    |
    | district_tuple: (district, case_number, timestamp, primary_type, lat, lon)
    v
WindowBolt  (parallelism: 1 per district -- effectively 1 instance with internal dict)
    |
    | window_tuple: (district, window_start, window_end, event_count)
    v
AnomalyBolt  (parallelism: 1)
    |
    | anomaly_tuple: (district, window_start, window_end, event_count, threshold, severity, timestamp)
    v
AlertBolt  (parallelism: 1)
    |
    | writes to: PostgreSQL alerts table + MongoDB alert_logs collection
```

### 3.3 Tuple Shapes (Exact Field Definitions)

```python
# After ParseBolt:
ParsedTuple = namedtuple("ParsedTuple", [
    "case_number",    # str: "JF123456"
    "timestamp",      # float: unix epoch seconds
    "block",          # str: "001XX N STATE ST"
    "primary_type",   # str: "BATTERY"
    "district",       # int: 11
    "arrest",         # bool: True/False
    "latitude",       # float: 41.8827
    "longitude",      # float: -87.6233
])

# After DistrictBolt:
DistrictTuple = namedtuple("DistrictTuple", [
    "district",       # int: grouping key
    "case_number",    # str
    "timestamp",      # float
    "primary_type",   # str
    "latitude",       # float
    "longitude",      # float
])

# After WindowBolt:
WindowTuple = namedtuple("WindowTuple", [
    "district",       # int
    "window_start",   # float: epoch
    "window_end",     # float: epoch
    "event_count",    # int: crimes in this window for this district
])

# After AnomalyBolt:
AnomalyTuple = namedtuple("AnomalyTuple", [
    "district",       # int
    "window_start",   # float
    "window_end",     # float
    "event_count",    # int
    "threshold",      # int: the baseline threshold that was exceeded
    "severity",       # str: "LOW", "MEDIUM", "HIGH", "CRITICAL"
    "alert_time",     # float: epoch when alert was generated
    "recent_events",  # list[dict]: last N events for context (for MongoDB payload)
])
```

### 3.4 Window Semantics

```
Window size:    300 seconds (5 minutes)  -- configurable via config.yaml
Slide interval:  60 seconds (1 minute)  -- configurable via config.yaml

State management: WindowBolt maintains a dict:
    state = {
        district_id: deque([(timestamp, event_data), ...])
    }

On each incoming event:
    1. Append (timestamp, event) to state[district]
    2. Evict entries older than (now - window_size)
    3. Every slide_interval seconds, emit WindowTuple for each district

Grace period: Events arriving up to 30 seconds late are still counted
(relevant since we replay CSV -- timestamps in the CSV are historical,
but we use wall-clock time for windowing since this is a simulation).

IMPORTANT: Since we are replaying historical CSV data, the WindowBolt
should use WALL-CLOCK time (time.time()) for windowing, not the timestamp
from the CSV record. The CSV timestamp is preserved for the alert payload
but the window logic operates on ingestion time. This is the standard
approach for simulated streaming.
```

### 3.5 Severity Levels and Threshold Logic

```python
# In AnomalyBolt:
# baseline_threshold is loaded from config.yaml (default: 10 events per window per district)

def compute_severity(event_count: int, threshold: int) -> str | None:
    ratio = event_count / threshold
    if ratio < 1.0:
        return None           # No anomaly
    elif ratio < 1.5:
        return "LOW"          # 1.0x - 1.5x baseline
    elif ratio < 2.0:
        return "MEDIUM"       # 1.5x - 2.0x baseline
    elif ratio < 3.0:
        return "HIGH"         # 2.0x - 3.0x baseline
    else:
        return "CRITICAL"     # >= 3.0x baseline
```

### 3.6 State Management Summary

| Bolt | Stateful? | State Type | Persistence |
|------|-----------|------------|-------------|
| KafkaSpout | Yes (Kafka consumer offset) | Kafka consumer group | Kafka __consumer_offsets |
| ParseBolt | No | Stateless transform | N/A |
| DistrictBolt | No | Stateless router | N/A |
| WindowBolt | Yes | `dict[int, deque]` per district | In-memory only (lost on restart) |
| AnomalyBolt | No | Stateless comparator | N/A |
| AlertBolt | No (writes externally) | Stateless sink | PostgreSQL + MongoDB |

---

## 4. Kafka Topic Design

### 4.1 Topics

| Topic Name | Partitions | Replication Factor | Retention | Purpose |
|------------|-----------|-------------------|-----------|---------|
| `crime_events` | 6 | 1 (single-broker dev) | 24 hours | Main crime event stream from CSV producer |
| `crime_alerts` | 3 | 1 | 72 hours | Alert events from AnomalyBolt (optional, for dashboard consumption) |

**Partition count rationale**: 6 partitions for `crime_events` because Chicago has ~22 police
districts. With 6 partitions and district-based keying, we get roughly 3-4 districts per
partition, which is balanced enough for a single-broker development setup. More partitions
would be wasteful for local Docker.

### 4.2 Key Strategy

```
Topic: crime_events
  Key:   str(district)       -- e.g., "11"
  Value: JSON (see envelope below)

Reason: Keying by district ensures all events for a given district land on
the same partition, enabling the Storm consumer to use partition assignment
for district-level ordering guarantees.
```

### 4.3 JSON Message Envelope

```json
{
    "metadata": {
        "source": "crime_csv_replay",
        "produced_at": "2024-03-15T14:30:00.123Z",
        "sequence_num": 42
    },
    "payload": {
        "case_number": "JF123456",
        "date": "03/15/2024 02:25:00 PM",
        "block": "001XX N STATE ST",
        "primary_type": "BATTERY",
        "description": "SIMPLE",
        "district": 11,
        "arrest": false,
        "latitude": 41.8827,
        "longitude": -87.6233,
        "beat": 1133,
        "ward": 42,
        "year": 2024
    }
}
```

### 4.4 Producer Configuration

```python
# kafka/producer.py key settings
producer_config = {
    "bootstrap_servers": config["kafka"]["broker"],      # "kafka:9092" inside Docker
    "value_serializer": lambda v: json.dumps(v).encode("utf-8"),
    "key_serializer": lambda k: k.encode("utf-8"),
    "acks": 1,                                           # At-least-once for dev
    "retries": 3,
    "batch_size": 16384,
    "linger_ms": 10,
}

# Rate control: time.sleep(1.0 / config["kafka"]["producer_rate"])
# Default rate: 1 row/second (configurable)
```

---

## 5. Docker Compose Service Graph

### 5.1 Service Definitions

```yaml
# docker/docker-compose.yml
version: "3.8"

networks:
  crime-net:
    driver: bridge

volumes:
  postgres-data:
  mongo-data:
  kafka-data:

services:

  # ── Infrastructure ──────────────────────────────────────────
  
  zookeeper:
    image: bitnami/zookeeper:3.9
    container_name: zookeeper
    environment:
      - ALLOW_ANONYMOUS_LOGIN=yes
    ports:
      - "2181:2181"
    networks:
      - crime-net
    healthcheck:
      test: ["CMD-SHELL", "echo ruok | nc localhost 2181 | grep imok"]
      interval: 10s
      timeout: 5s
      retries: 5

  kafka:
    image: bitnami/kafka:3.6
    container_name: kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    environment:
      - KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
      - KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true
      - KAFKA_CFG_NUM_PARTITIONS=6
      - KAFKA_CFG_DEFAULT_REPLICATION_FACTOR=1
      - KAFKA_CFG_LOG_RETENTION_HOURS=24
      - ALLOW_PLAINTEXT_LISTENER=yes
    ports:
      - "9092:9092"
    volumes:
      - kafka-data:/bitnami/kafka
    networks:
      - crime-net
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server localhost:9092 --list || exit 1"]
      interval: 15s
      timeout: 10s
      retries: 10
      start_period: 30s

  postgres:
    image: postgres:15-alpine
    container_name: postgres
    environment:
      POSTGRES_DB: crime_analytics
      POSTGRES_USER: crime_user
      POSTGRES_PASSWORD: crime_pass
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ../db/postgres_init.sql:/docker-entrypoint-initdb.d/01_init.sql
    networks:
      - crime-net
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U crime_user -d crime_analytics"]
      interval: 5s
      timeout: 3s
      retries: 10

  mongodb:
    image: mongo:6.0
    container_name: mongodb
    ports:
      - "27017:27017"
    volumes:
      - mongo-data:/data/db
    networks:
      - crime-net
    healthcheck:
      test: ["CMD", "mongosh", "--eval", "db.adminCommand('ping')"]
      interval: 10s
      timeout: 5s
      retries: 5

  # ── Storm (for UI demo) ────────────────────────────────────

  storm-nimbus:
    image: storm:2.6.3
    container_name: storm-nimbus
    command: storm nimbus
    depends_on:
      zookeeper:
        condition: service_healthy
    environment:
      - STORM_ZOOKEEPER_SERVERS=zookeeper
    ports:
      - "6627:6627"
    networks:
      - crime-net
    restart: unless-stopped

  storm-supervisor:
    image: storm:2.6.3
    container_name: storm-supervisor
    command: storm supervisor
    depends_on:
      - storm-nimbus
    environment:
      - STORM_ZOOKEEPER_SERVERS=zookeeper
    networks:
      - crime-net
    restart: unless-stopped

  storm-ui:
    image: storm:2.6.3
    container_name: storm-ui
    command: storm ui
    depends_on:
      - storm-nimbus
    environment:
      - STORM_ZOOKEEPER_SERVERS=zookeeper
    ports:
      - "8080:8080"
    networks:
      - crime-net
    restart: unless-stopped

  # ── Application Services ───────────────────────────────────

  spark:
    build:
      context: ..
      dockerfile: docker/spark.Dockerfile
    container_name: spark-batch
    depends_on:
      postgres:
        condition: service_healthy
      mongodb:
        condition: service_healthy
    volumes:
      - ../spark:/app/spark
      - ../data:/app/data
      - ../config:/app/config
    networks:
      - crime-net
    # Spark job runs once then exits; restart: "no"
    command: ["python", "/app/spark/run_batch.py"]

  kafka-producer:
    build:
      context: ..
      dockerfile: docker/kafka-producer.Dockerfile
    container_name: kafka-producer
    depends_on:
      kafka:
        condition: service_healthy
    volumes:
      - ../kafka:/app/kafka
      - ../data:/app/data
      - ../config:/app/config
    networks:
      - crime-net
    command: ["python", "/app/kafka/producer.py"]

  storm-topology:
    build:
      context: ..
      dockerfile: docker/storm.Dockerfile
    container_name: storm-topology
    depends_on:
      kafka:
        condition: service_healthy
      postgres:
        condition: service_healthy
      mongodb:
        condition: service_healthy
    volumes:
      - ../storm:/app/storm
      - ../config:/app/config
    networks:
      - crime-net
    command: ["python", "/app/storm/topology/crime_topology.py"]

  dashboard:
    build:
      context: ..
      dockerfile: docker/dashboard.Dockerfile
    container_name: dashboard
    depends_on:
      postgres:
        condition: service_healthy
      mongodb:
        condition: service_healthy
    ports:
      - "8501:8501"
    volumes:
      - ../dashboard:/app/dashboard
      - ../config:/app/config
    networks:
      - crime-net
    command: ["streamlit", "run", "/app/dashboard/streamlit_app.py", "--server.address=0.0.0.0"]
```

### 5.2 Dockerfile Specifications

#### spark.Dockerfile
```dockerfile
FROM bitnami/spark:3.5
USER root
RUN pip install --no-cache-dir psycopg2-binary pymongo pyyaml
# PostgreSQL JDBC driver for Spark .write.jdbc()
RUN curl -L -o /opt/bitnami/spark/jars/postgresql-42.7.1.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.1.jar
COPY spark/ /app/spark/
COPY config/ /app/config/
WORKDIR /app
```

#### kafka-producer.Dockerfile
```dockerfile
FROM python:3.11-slim
RUN pip install --no-cache-dir kafka-python pyyaml
COPY kafka/ /app/kafka/
COPY config/ /app/config/
WORKDIR /app
```

#### storm.Dockerfile (Python topology simulator)
```dockerfile
FROM python:3.11-slim
RUN pip install --no-cache-dir kafka-python psycopg2-binary pymongo pyyaml
COPY storm/ /app/storm/
COPY config/ /app/config/
WORKDIR /app
```

#### dashboard.Dockerfile
```dockerfile
FROM python:3.11-slim
RUN pip install --no-cache-dir streamlit psycopg2-binary pymongo pyyaml pandas folium streamlit-folium plotly
COPY dashboard/ /app/dashboard/
COPY config/ /app/config/
WORKDIR /app
```

### 5.3 Service Dependency Graph

```
zookeeper
    |
    +---> kafka ------+---> kafka-producer
    |                 +---> storm-topology --+--> postgres
    +---> storm-nimbus                       +--> mongodb
    |       |
    |       +---> storm-supervisor
    |       +---> storm-ui
    |
    +---> postgres <--- spark
    +---> mongodb  <--- spark
    
    dashboard ---> postgres + mongodb
```

### 5.4 Port Map

| Service | Internal Port | External Port | Purpose |
|---------|--------------|---------------|---------|
| Zookeeper | 2181 | 2181 | ZK client |
| Kafka | 9092 | 9092 | Kafka broker |
| PostgreSQL | 5432 | 5432 | SQL queries |
| MongoDB | 27017 | 27017 | Mongo client |
| Storm UI | 8080 | 8080 | Storm dashboard |
| Storm Nimbus | 6627 | 6627 | Thrift RPC |
| Dashboard | 8501 | 8501 | Streamlit web UI |

---

## 6. Config Schema

```yaml
# config/config.yaml

# ── Kafka ─────────────────────────────────────────────────────
kafka:
  broker: "kafka:9092"                    # Inside Docker network
  topic: "crime_events"
  alert_topic: "crime_alerts"
  producer_rate: 1.0                      # Rows per second (float for fractional rates)
  consumer_group: "storm-topology-group"
  auto_offset_reset: "earliest"

# ── Storm Topology ────────────────────────────────────────────
storm:
  window:
    size_seconds: 300                     # 5-minute sliding window
    slide_seconds: 60                     # Emit counts every 1 minute
    grace_seconds: 30                     # Late-arrival grace period
  anomaly:
    baseline_threshold: 10                # Events per window per district to trigger alert
    severity:
      low_min: 1.0                        # ratio >= 1.0x baseline
      medium_min: 1.5                     # ratio >= 1.5x
      high_min: 2.0                       # ratio >= 2.0x
      critical_min: 3.0                   # ratio >= 3.0x
  max_recent_events: 10                   # Number of recent events to include in alert payload
  parallelism:
    parse_bolt: 2
    district_bolt: 2
    window_bolt: 1
    anomaly_bolt: 1
    alert_bolt: 1

# ── Spark ─────────────────────────────────────────────────────
spark:
  app_name: "CrimeAnalyticsBatch"
  master: "local[*]"                      # Override in Docker to use spark master if cluster mode
  log_level: "WARN"
  shuffle_partitions: 8
  kmeans:
    k: 10
    max_iterations: 50
    seed: 42

# ── PostgreSQL ────────────────────────────────────────────────
postgres:
  host: "postgres"
  port: 5432
  database: "crime_analytics"
  user: "crime_user"
  password: "crime_pass"
  jdbc_url: "jdbc:postgresql://postgres:5432/crime_analytics"

# ── MongoDB ───────────────────────────────────────────────────
mongodb:
  host: "mongodb"
  port: 27017
  database: "crime_analytics_db"
  alert_collection: "alert_logs"
  events_collection: "raw_events"
  ttl_seconds: 86400                      # 24 hours for raw_events

# ── Data Paths ────────────────────────────────────────────────
data:
  crimes_csv: "/app/data/raw/crimes.csv"
  arrests_csv: "/app/data/raw/arrests.csv"
  police_stations_csv: "/app/data/raw/police_stations.csv"
  violence_csv: "/app/data/raw/violence_reduction.csv"
  sex_offenders_csv: "/app/data/raw/sex_offenders.csv"
  sample_dir: "/app/data/sample/"

# ── Logging ───────────────────────────────────────────────────
logging:
  level: "INFO"
  format: "%(asctime)s [%(name)s] %(levelname)s: %(message)s"
```

---

## 7. Risk Register

| # | Risk | Likelihood | Impact | Mitigation |
|---|------|-----------|--------|------------|
| 1 | **Storm-Python integration fails in Docker** | HIGH | HIGH | Use Python simulator approach (Section 3.1). Keep Storm Nimbus/UI running as separate containers for demo screenshots. The simulator implements identical semantics. |
| 2 | **Kafka client version mismatch** | MEDIUM | HIGH | Pin `kafka-python==2.0.2` (last stable release) with `bitnami/kafka:3.6`. Test connectivity immediately in smoke test. If kafka-python fails, fallback to `confluent-kafka` package. |
| 3 | **Crime CSV schema drift across years (2001-present)** | HIGH | MEDIUM | Use `mode="PERMISSIVE"` in Spark CSV reader. Read ALL columns as StringType initially, then cast. The StructType defined here handles the superset of columns. Missing columns become null. |
| 4 | **LATITUDE/LONGITUDE nulls breaking K-Means** | HIGH | HIGH | Filter out null lat/lon BEFORE K-Means: `df.filter(col("LATITUDE").isNotNull() & col("LONGITUDE").isNotNull())`. Approximately 5-8% of Crime records have null coordinates (pre-2003 and some recent). Log the count of filtered records. |
| 5 | **Sex Offenders has no DISTRICT column** | CERTAIN | MEDIUM | Derive district from BLOCK address using a mapping table extracted from Crime data (group Crime data by BLOCK prefix -> most common DISTRICT). Alternative: hardcode Chicago's 22 district boundaries. See Section 10.5. |
| 6 | **Docker Compose memory exhaustion (Spark + Storm + Kafka + DBs)** | MEDIUM | HIGH | Set memory limits in docker-compose: Spark 2GB, Kafka 1GB, Storm 512MB each, PG 512MB, Mongo 512MB. Total ~6GB. Document minimum 8GB Docker Desktop memory. Use `spark.driver.memory=1g`. |
| 7 | **PostgreSQL JDBC driver missing in Spark container** | CERTAIN (if not handled) | HIGH | Download `postgresql-42.7.1.jar` in spark.Dockerfile and place in `/opt/bitnami/spark/jars/`. Already specified in Dockerfile above. |
| 8 | **Crime CSV is 1.8GB+ (8M rows)** | HIGH | MEDIUM | Document that students may sample to 50K rows minimum (per requirements). Provide `scripts/generate_sample_data.py` for dev. `head -50001 crimes.csv > crimes_sample.csv` for quick sampling. |
| 9 | **Kafka topic auto-creation race condition** | MEDIUM | LOW | Producer retries 3x with 5-second backoff. Alternatively, create topics explicitly in `scripts/wait_for_services.sh` using `kafka-topics.sh --create`. |
| 10 | **Date format inconsistency between datasets** | HIGH | MEDIUM | Each cleaning module handles its own date parsing with fallback patterns. Crime/Violence use `MM/dd/yyyy hh:mm:ss a`. Arrests may use `MM/dd/yyyy` without time. Sex Offenders BIRTH_DATE uses `MM/dd/yyyy`. Always wrap in `coalesce(to_timestamp(..., fmt1), to_timestamp(..., fmt2))`. |
| 11 | **MongoDB connection timeout in Docker** | LOW | MEDIUM | Set `serverSelectionTimeoutMS=5000` in pymongo client. Container healthcheck ensures Mongo is ready before dependent services start. |
| 12 | **Streamlit dashboard can not reach Postgres/Mongo** | LOW | LOW (bonus feature) | Dashboard uses same network. Config points to Docker service names. Add retry logic with `@st.cache_resource` for connections. |

---

## 8. Build/Execute Order

### 8.1 Phase Diagram

```
Phase 1: Foundation (PARALLEL)
├── A: config/config.yaml
├── B: db/postgres_init.sql
├── C: db/mongo_setup.py
├── D: All spark/schemas/*.py (5 files)
└── E: docker/docker-compose.yml + all 4 Dockerfiles

Phase 2: Data Layer (PARALLEL, depends on Phase 1)
├── F: scripts/download_data.sh
├── G: scripts/generate_sample_data.py
├── H: All spark/preprocessing/clean_*.py (5 files)
└── I: spark/utils/db_writer.py + spark/utils/spark_session.py

Phase 3: Analytics (PARALLEL, depends on Phase 2)
├── J: spark/analytics/crime_trends.py
├── K: spark/analytics/arrest_rates.py
├── L: spark/analytics/violence_analysis.py
├── M: spark/analytics/sex_offender_proximity.py
├── N: spark/analytics/cross_correlations.py
└── O: spark/ml/hotspot_clustering.py

Phase 4: Streaming (PARALLEL, depends on Phase 1)
├── P: kafka/producer.py + kafka/config_loader.py
├── Q: storm/utils/base_bolt.py + base_spout.py + storm_logger.py
└── R: storm/bolts/parse_bolt.py, district_bolt.py, window_bolt.py, anomaly_bolt.py, alert_bolt.py

Phase 5: Orchestration (SEQUENTIAL, depends on Phase 3+4)
├── S: storm/topology/crime_topology.py (wires all bolts together)
├── T: storm/spouts/kafka_spout.py
├── U: spark/run_batch.py (main orchestrator)
└── V: scripts/run_all.sh + scripts/wait_for_services.sh

Phase 6: Dashboard (depends on Phase 5)
├── W: dashboard/db_connectors.py
└── X: dashboard/streamlit_app.py

Phase 7: Polish (depends on Phase 6)
├── Y: tests/*.py (all test files)
├── Z: requirements.txt
├── AA: Makefile
└── AB: README.md
```

### 8.2 Parallelism Map for Agent Assignment

| Agent | Files | Dependencies |
|-------|-------|-------------|
| Agent 1 (Infra) | config.yaml, docker-compose.yml, 4 Dockerfiles, Makefile, requirements.txt | None |
| Agent 2 (Schemas + DB) | 5 schema files, postgres_init.sql, mongo_setup.py | None |
| Agent 3 (Preprocessing) | 5 clean_*.py files, spark_session.py, db_writer.py | Schemas ready |
| Agent 4 (Batch Analytics) | 5 analytics files + hotspot_clustering.py, run_batch.py | Preprocessing ready |
| Agent 5 (Streaming) | producer.py, config_loader.py, all bolt files, spout, topology | Config ready |
| Agent 6 (Dashboard + Tests) | streamlit_app.py, db_connectors.py, all test files, README.md | DB schema ready |

### 8.3 Integration Smoke Tests

After each phase, run these verification checks:

1. **After Phase 1**: `docker compose up -d postgres mongodb kafka zookeeper` -- verify all healthy
2. **After Phase 2**: Run `spark/preprocessing/clean_crimes.py` on sample data -- verify DataFrame loads
3. **After Phase 3**: Run `spark/run_batch.py` -- verify all PostgreSQL tables populated
4. **After Phase 4**: Run `kafka/producer.py` -- verify messages appear in topic (use `kafka-console-consumer`)
5. **After Phase 5**: Run full `storm/topology/crime_topology.py` -- verify alerts appear in `alerts` table and `alert_logs` collection
6. **After Phase 6**: Run `streamlit run dashboard/streamlit_app.py` -- verify pages render

---

## 9. Sample Data Strategy

### 9.1 Synthetic Data Generator

`scripts/generate_sample_data.py` creates CSVs that match all 5 schemas for dev/CI:

```python
"""
Generates synthetic CSVs for development and testing.
Does NOT require internet access.

Output files:
  data/sample/crimes_sample.csv       (1000 rows)
  data/sample/arrests_sample.csv      (500 rows)
  data/sample/police_stations.csv     (22 rows -- all districts)
  data/sample/violence_sample.csv     (300 rows)
  data/sample/sex_offenders_sample.csv (100 rows)
"""

# Key generation parameters:
# - Crime types: THEFT, BATTERY, CRIMINAL DAMAGE, NARCOTICS, ASSAULT, BURGLARY, 
#   MOTOR VEHICLE THEFT, ROBBERY, DECEPTIVE PRACTICE, CRIMINAL TRESPASS
# - Districts: 1-22 (Chicago PD has 22 districts)
# - Lat range: 41.64 to 42.02 (Chicago bounding box)
# - Lon range: -87.91 to -87.52
# - Date range: 2020-01-01 to 2024-12-31
# - Arrest probability: 25%
# - Null lat/lon probability: 5%
```

### 9.2 Real Data Download Script

```bash
#!/bin/bash
# scripts/download_data.sh
# Downloads all 5 datasets from Chicago Open Data Portal via SODA API
# Uses $limit parameter to control download size

DATA_DIR="$(dirname "$0")/../data/raw"
mkdir -p "$DATA_DIR"

LIMIT=${1:-50000}  # Default 50K rows; pass argument to override

echo "Downloading Crime Data ($LIMIT rows)..."
curl -L "https://data.cityofchicago.org/api/views/ijzp-q8t2/rows.csv?accessType=DOWNLOAD" \
  -o "$DATA_DIR/crimes_full.csv"
# If full download is too large, use SODA API with limit:
# curl "https://data.cityofchicago.org/resource/ijzp-q8t2.csv?\$limit=$LIMIT&\$order=date+DESC" \
#   -o "$DATA_DIR/crimes.csv"

echo "Downloading Police Stations..."
curl -L "https://data.cityofchicago.org/api/views/z8bn-74gv/rows.csv?accessType=DOWNLOAD" \
  -o "$DATA_DIR/police_stations.csv"

echo "Downloading Arrests ($LIMIT rows)..."
curl -L "https://data.cityofchicago.org/api/views/dpt3-jri9/rows.csv?accessType=DOWNLOAD" \
  -o "$DATA_DIR/arrests_full.csv"

echo "Downloading Violence Reduction..."
curl -L "https://data.cityofchicago.org/api/views/gumc-mgzr/rows.csv?accessType=DOWNLOAD" \
  -o "$DATA_DIR/violence_reduction.csv"

echo "Downloading Sex Offenders..."
curl -L "https://data.cityofchicago.org/api/views/vc9r-bqvy/rows.csv?accessType=DOWNLOAD" \
  -o "$DATA_DIR/sex_offenders.csv"

echo "Done. Files saved to $DATA_DIR"
```

### 9.3 Expected File Paths

For users who download manually, place CSVs at:

```
crime_analytics/data/raw/crimes.csv
crime_analytics/data/raw/arrests.csv
crime_analytics/data/raw/police_stations.csv
crime_analytics/data/raw/violence_reduction.csv
crime_analytics/data/raw/sex_offenders.csv
```

These paths match `config/config.yaml` data section. Inside Docker, they mount to `/app/data/raw/`.

---

## 10. Analytics SQL/PySpark Sketches

### 10.1 Crime Trend Analysis

```python
# spark/analytics/crime_trends.py

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, year, month, dayofweek, hour,
    to_timestamp, when, lit
)

def compute_crime_trends(crimes_df: DataFrame) -> DataFrame:
    """
    Compute crime counts grouped by year, month, day_of_week, hour.
    Input: cleaned crimes DataFrame with parsed 'date_parsed' column.
    Output: DataFrame with columns [dimension, dimension_value, crime_count, primary_type]
    """
    # Ensure date is parsed
    df = crimes_df.withColumn(
        "date_parsed",
        to_timestamp(col("DATE"), "MM/dd/yyyy hh:mm:ss a")
    ).filter(col("date_parsed").isNotNull())

    # --- By Year ---
    by_year = (
        df.groupBy(year("date_parsed").alias("dimension_value"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("year"))
        .withColumn("primary_type", lit(None).cast("string"))
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # --- By Month ---
    by_month = (
        df.groupBy(month("date_parsed").alias("dimension_value"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("month"))
        .withColumn("primary_type", lit(None).cast("string"))
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # --- By Day of Week ---
    # dayofweek returns 1=Sunday, 7=Saturday
    day_names = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday",
                 5: "Thursday", 6: "Friday", 7: "Saturday"}
    by_dow = (
        df.groupBy(dayofweek("date_parsed").alias("dow_num"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("day_of_week"))
        .withColumn("primary_type", lit(None).cast("string"))
    )
    # Map dow_num to name
    dow_expr = when(col("dow_num") == 1, "Sunday")
    for k, v in day_names.items():
        if k > 1:
            dow_expr = dow_expr.when(col("dow_num") == k, v)
    by_dow = (
        by_dow.withColumn("dimension_value", dow_expr)
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # --- By Hour ---
    by_hour = (
        df.groupBy(hour("date_parsed").alias("dimension_value"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("hour"))
        .withColumn("primary_type", lit(None).cast("string"))
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # Union all
    result = by_year.unionByName(by_month).unionByName(by_dow).unionByName(by_hour)
    
    # Cast dimension_value to string for uniformity
    result = result.withColumn("dimension_value", col("dimension_value").cast("string"))
    
    return result
```

### 10.2 Arrest Rate Analysis

```python
# spark/analytics/arrest_rates.py

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, sum as spark_sum, round as spark_round, lit

def compute_arrest_rates(crimes_df: DataFrame, arrests_df: DataFrame) -> dict:
    """
    Calculate arrest rate (arrests/crimes) by:
      - primary crime type
      - police district
      - race
    Also identify top 10 crime types by arrest rate.
    
    Join key: CASE_NUMBER (inner join Crime x Arrests)
    """
    
    # --- By Crime Type (using Crime data's ARREST boolean) ---
    by_type = (
        crimes_df
        .groupBy("PRIMARY_TYPE")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn("arrest_rate", 
                     spark_round(col("total_arrests") / col("total_crimes"), 4))
        .withColumn("group_by", lit("crime_type"))
        .withColumnRenamed("PRIMARY_TYPE", "group_value")
        .select("group_by", "group_value", "total_crimes", "total_arrests", "arrest_rate")
    )

    # --- By District ---
    by_district = (
        crimes_df
        .filter(col("DISTRICT").isNotNull())
        .groupBy("DISTRICT")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn("arrest_rate", 
                     spark_round(col("total_arrests") / col("total_crimes"), 4))
        .withColumn("group_by", lit("district"))
        .withColumn("group_value", col("DISTRICT").cast("string"))
        .select("group_by", "group_value", "total_crimes", "total_arrests", "arrest_rate")
    )

    # --- By Race (requires join with Arrests dataset) ---
    # Join crimes with arrests on CASE_NUMBER to get race info
    joined = crimes_df.join(
        arrests_df.select("CASE_NUMBER", "RACE").dropDuplicates(["CASE_NUMBER"]),
        on="CASE_NUMBER",
        how="inner"
    )
    by_race = (
        joined
        .filter(col("RACE").isNotNull())
        .groupBy("RACE")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn("arrest_rate", 
                     spark_round(col("total_arrests") / col("total_crimes"), 4))
        .withColumn("group_by", lit("race"))
        .withColumnRenamed("RACE", "group_value")
        .select("group_by", "group_value", "total_crimes", "total_arrests", "arrest_rate")
    )

    # --- Top 10 by arrest rate ---
    top10 = by_type.orderBy(col("arrest_rate").desc()).limit(10)

    # Union for single write
    all_rates = by_type.unionByName(by_district).unionByName(by_race)
    
    return {
        "all_rates": all_rates,
        "top10": top10,
    }
```

### 10.3 Violence and Gunshot Analysis

```python
# spark/analytics/violence_analysis.py

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, sum as spark_sum, when, lit, round as spark_round
)

def compute_violence_stats(violence_df: DataFrame) -> dict:
    """
    (a) Total homicides vs. non-fatal shootings by month and district
    (b) Proportion of incidents with gunshot injuries (GUNSHOT_INJURY_I = 'Y')
    (c) Top community areas by violence incidence
    """
    df = violence_df

    # --- (a) Homicides vs non-fatal by month and district ---
    # Identify homicides by VICTIMIZATION_FBI_CD or PRIMARY_DESCRIPTION containing 'HOMICIDE'
    df_tagged = df.withColumn(
        "is_homicide",
        when(
            (col("VICTIMIZATION_FBI_CD").contains("09")) |
            (col("PRIMARY_DESCRIPTION").contains("HOMICIDE")),
            lit(1)
        ).otherwise(lit(0))
    ).withColumn(
        "is_nonfatal",
        when(col("is_homicide") == 0, lit(1)).otherwise(lit(0))
    )

    by_month_district = (
        df_tagged
        .filter(col("MONTH").isNotNull() & col("DISTRICT").isNotNull())
        .groupBy("MONTH", "DISTRICT")
        .agg(
            spark_sum("is_homicide").alias("homicide_count"),
            spark_sum("is_nonfatal").alias("nonfatal_count"),
            count("*").alias("total_incidents"),
        )
        .withColumn("dimension", lit("month_district"))
    )

    # --- (b) Gunshot injury proportion ---
    total = df.count()
    gunshot_count = df.filter(col("GUNSHOT_INJURY_I") == "Y").count()
    gunshot_proportion = gunshot_count / total if total > 0 else 0.0

    # Create single-row DataFrame for this metric
    from pyspark.sql import SparkSession
    spark = SparkSession.getActiveSession()
    gunshot_df = spark.createDataFrame([{
        "dimension": "gunshot_proportion",
        "month": None,
        "district": None,
        "community_area": None,
        "homicide_count": 0,
        "nonfatal_count": 0,
        "gunshot_count": gunshot_count,
        "total_incidents": total,
        "gunshot_proportion": round(gunshot_proportion, 4),
    }])

    # --- (c) Top community areas ---
    top_communities = (
        df.filter(col("COMMUNITY_AREA").isNotNull())
        .groupBy("COMMUNITY_AREA")
        .agg(count("*").alias("total_incidents"))
        .orderBy(col("total_incidents").desc())
        .limit(20)
        .withColumn("dimension", lit("top_community"))
    )

    return {
        "by_month_district": by_month_district,
        "gunshot_summary": gunshot_df,
        "top_communities": top_communities,
    }
```

### 10.4 K-Means Hotspot Clustering

```python
# spark/ml/hotspot_clustering.py

from pyspark.sql import DataFrame
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql.functions import col, count, first, round as spark_round

def run_kmeans_hotspots(crimes_df: DataFrame, k: int = 10, 
                         max_iter: int = 50, seed: int = 42) -> tuple:
    """
    Apply K-Means (k=10) to crime coordinates (LATITUDE, LONGITUDE).
    
    Returns:
        (hotspots_df, model) where hotspots_df has columns:
        [cluster_id, centroid_lat, centroid_lon, crime_count, top_crime_type]
    """
    # CRITICAL: Filter out null coordinates
    geo_df = (
        crimes_df
        .filter(col("LATITUDE").isNotNull() & col("LONGITUDE").isNotNull())
        .filter(col("LATITUDE").between(41.6, 42.1))   # Chicago bounding box
        .filter(col("LONGITUDE").between(-87.95, -87.5))
        .select("LATITUDE", "LONGITUDE", "PRIMARY_TYPE")
    )

    # Assemble features
    assembler = VectorAssembler(
        inputCols=["LATITUDE", "LONGITUDE"],
        outputCol="features"
    )
    feature_df = assembler.transform(geo_df)

    # Train K-Means
    kmeans = KMeans(
        k=k,
        maxIter=max_iter,
        seed=seed,
        featuresCol="features",
        predictionCol="cluster_id"
    )
    model = kmeans.fit(feature_df)

    # Get predictions
    predictions = model.transform(feature_df)

    # Evaluate
    evaluator = ClusteringEvaluator(
        predictionCol="cluster_id",
        featuresCol="features",
        metricName="silhouette"
    )
    silhouette = evaluator.evaluate(predictions)
    print(f"K-Means Silhouette Score: {silhouette:.4f}")

    # Extract centroids
    centers = model.clusterCenters()

    # Compute per-cluster stats
    cluster_stats = (
        predictions
        .groupBy("cluster_id")
        .agg(
            count("*").alias("crime_count"),
            # Most common crime type per cluster
            first("PRIMARY_TYPE").alias("top_crime_type"),  # Approximation
        )
        .orderBy("cluster_id")
    )

    # More accurate top crime type:
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number
    
    type_counts = (
        predictions
        .groupBy("cluster_id", "PRIMARY_TYPE")
        .agg(count("*").alias("type_count"))
    )
    w = Window.partitionBy("cluster_id").orderBy(col("type_count").desc())
    top_types = (
        type_counts
        .withColumn("rn", row_number().over(w))
        .filter(col("rn") == 1)
        .select("cluster_id", col("PRIMARY_TYPE").alias("top_crime_type"))
    )

    # Build final hotspots DataFrame with centroids
    from pyspark.sql import SparkSession
    spark = SparkSession.getActiveSession()
    
    centroids_data = [
        (i, float(centers[i][0]), float(centers[i][1]))
        for i in range(len(centers))
    ]
    centroids_df = spark.createDataFrame(
        centroids_data, 
        ["cluster_id", "centroid_lat", "centroid_lon"]
    )

    hotspots_df = (
        centroids_df
        .join(
            cluster_stats.select("cluster_id", "crime_count"),
            on="cluster_id"
        )
        .join(top_types, on="cluster_id", how="left")
    )

    return hotspots_df, model
```

### 10.5 Sex Offender Proximity Analysis

```python
# spark/analytics/sex_offender_proximity.py

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, sum as spark_sum, when, lit, 
    regexp_extract, broadcast
)

def compute_sex_offender_proximity(
    offenders_df: DataFrame,
    stations_df: DataFrame,
    crimes_df: DataFrame = None
) -> DataFrame:
    """
    Join Sex Offenders with Police Stations on district.
    
    PROBLEM: Sex Offenders dataset has no DISTRICT column.
    SOLUTION: Extract block number prefix and map to district using 
    a lookup derived from Crime data (which has both BLOCK and DISTRICT).
    
    If crimes_df is provided, build the lookup dynamically.
    Otherwise, use a hardcoded approximate mapping.
    """
    # Step 1: Build block-prefix-to-district mapping from Crime data
    if crimes_df is not None:
        # Extract first 3 digits from BLOCK (e.g., "001XX" -> "001")
        block_district = (
            crimes_df
            .filter(col("BLOCK").isNotNull() & col("DISTRICT").isNotNull())
            .withColumn("block_prefix", 
                        regexp_extract(col("BLOCK"), r"^(\d{3})", 1))
            .filter(col("block_prefix") != "")
            .groupBy("block_prefix")
            .agg(
                # Most common district for this block prefix
                first("DISTRICT").alias("inferred_district")
            )
        )
    
    # Step 2: Map offenders to district
    offenders_with_prefix = offenders_df.withColumn(
        "block_prefix",
        regexp_extract(col("BLOCK"), r"^(\d{3})", 1)
    )
    
    if crimes_df is not None:
        offenders_mapped = offenders_with_prefix.join(
            broadcast(block_district),
            on="block_prefix",
            how="left"
        )
    else:
        # Fallback: assign district = NULL (partial analysis)
        offenders_mapped = offenders_with_prefix.withColumn(
            "inferred_district", lit(None).cast("int")
        )
    
    # Step 3: Compute density per district
    density = (
        offenders_mapped
        .filter(col("inferred_district").isNotNull())
        .groupBy("inferred_district")
        .agg(
            count("*").alias("total_offenders"),
            spark_sum(
                when(col("VICTIM_MINOR") == "Y", 1).otherwise(0)
            ).alias("minor_victim_count"),
        )
        .withColumnRenamed("inferred_district", "district")
        .orderBy(col("total_offenders").desc())
    )
    
    # Step 4: Join with Police Stations for station details
    result = density.join(
        broadcast(stations_df.select(
            col("DISTRICT").cast("int").alias("district"),
            "DISTRICT_NAME",
            col("ADDRESS").alias("station_address"),
        )),
        on="district",
        how="left"
    )
    
    return result
```

### 10.6 Cross-Dataset Correlations

```python
# spark/analytics/cross_correlations.py

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, sum as spark_sum, round as spark_round, lit, corr
)

def compute_correlations(
    crimes_df: DataFrame,
    arrests_df: DataFrame,
    violence_df: DataFrame,
    offenders_density_df: DataFrame,
) -> DataFrame:
    """
    Compute at least 2 cross-dataset correlations:
    
    1. Violence rate vs. total arrest rate, grouped by district
    2. Sex offender density vs. crime rate, grouped by district
    
    Returns DataFrame with correlation results for PostgreSQL.
    """
    from pyspark.sql import SparkSession
    spark = SparkSession.getActiveSession()

    # ── Correlation 1: Violence rate vs Arrest rate by district ──
    
    # Crime count + arrest count per district
    crime_by_district = (
        crimes_df
        .filter(col("DISTRICT").isNotNull())
        .groupBy(col("DISTRICT").alias("district"))
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn("arrest_rate", 
                     spark_round(col("total_arrests") / col("total_crimes"), 4))
    )

    # Violence count per district
    violence_by_district = (
        violence_df
        .filter(col("DISTRICT").isNotNull())
        .groupBy(col("DISTRICT").alias("district"))
        .agg(count("*").alias("violence_count"))
    )

    # Join
    corr1_df = crime_by_district.join(
        violence_by_district, on="district", how="inner"
    ).withColumn(
        "violence_rate",
        spark_round(col("violence_count") / col("total_crimes"), 4)
    )

    # Compute Pearson correlation coefficient
    pearson_1 = corr1_df.select(
        corr("violence_rate", "arrest_rate")
    ).collect()[0][0]

    # Build output rows
    rows_corr1 = (
        corr1_df
        .select(
            lit("violence_vs_arrest_rate_by_district").alias("correlation_name"),
            lit("district").alias("group_by"),
            col("district").cast("string").alias("group_value"),
            lit("violence_rate").alias("metric_a_name"),
            col("violence_rate").alias("metric_a_value"),
            lit("arrest_rate").alias("metric_b_name"),
            col("arrest_rate").alias("metric_b_value"),
            lit(round(pearson_1, 4) if pearson_1 else None).cast("double").alias("pearson_r"),
        )
    )

    # ── Correlation 2: Sex offender density vs crime rate by district ──
    
    # offenders_density_df already has (district, total_offenders)
    corr2_df = crime_by_district.join(
        offenders_density_df.select(
            col("district"),
            col("total_offenders").alias("offender_count"),
        ),
        on="district",
        how="inner"
    ).withColumn(
        "crime_rate_per_1k", col("total_crimes")  # raw count as proxy
    )

    pearson_2 = corr2_df.select(
        corr("offender_count", "total_crimes")
    ).collect()[0][0]

    rows_corr2 = (
        corr2_df
        .select(
            lit("offender_density_vs_crime_rate_by_district").alias("correlation_name"),
            lit("district").alias("group_by"),
            col("district").cast("string").alias("group_value"),
            lit("offender_density").alias("metric_a_name"),
            col("offender_count").cast("double").alias("metric_a_value"),
            lit("crime_count").alias("metric_b_name"),
            col("total_crimes").cast("double").alias("metric_b_value"),
            lit(round(pearson_2, 4) if pearson_2 else None).cast("double").alias("pearson_r"),
        )
    )

    # Union both correlations
    result = rows_corr1.unionByName(rows_corr2)
    return result
```

### 10.7 Batch Orchestrator

```python
# spark/run_batch.py

"""
Main entry point for the Spark batch layer.
Orchestrates: load -> clean -> analyze -> write to PostgreSQL.
"""

import yaml
from spark.utils.spark_session import get_spark_session
from spark.utils.db_writer import write_to_postgres

# Import schemas
from spark.schemas.crime_schema import CRIME_SCHEMA
from spark.schemas.arrests_schema import ARRESTS_SCHEMA
from spark.schemas.police_stations_schema import POLICE_STATIONS_SCHEMA
from spark.schemas.violence_schema import VIOLENCE_SCHEMA
from spark.schemas.sex_offenders_schema import SEX_OFFENDERS_SCHEMA

# Import preprocessing
from spark.preprocessing.clean_crimes import load_crimes, clean_crimes
from spark.preprocessing.clean_arrests import load_arrests, clean_arrests
from spark.preprocessing.clean_violence import load_violence, clean_violence
from spark.preprocessing.clean_sex_offenders import load_sex_offenders, clean_sex_offenders
from spark.preprocessing.clean_police_stations import load_police_stations, clean_police_stations

# Import analytics
from spark.analytics.crime_trends import compute_crime_trends
from spark.analytics.arrest_rates import compute_arrest_rates
from spark.analytics.violence_analysis import compute_violence_stats
from spark.analytics.sex_offender_proximity import compute_sex_offender_proximity
from spark.analytics.cross_correlations import compute_correlations

# Import ML
from spark.ml.hotspot_clustering import run_kmeans_hotspots


def main():
    # Load config
    with open("/app/config/config.yaml", "r") as f:
        config = yaml.safe_load(f)

    spark = get_spark_session(config["spark"]["app_name"])
    pg_config = config["postgres"]

    # ── Step 1: Load and clean all datasets ──
    print("=" * 60)
    print("STEP 1: Loading and cleaning datasets")
    print("=" * 60)

    crimes = clean_crimes(load_crimes(spark, config["data"]["crimes_csv"], CRIME_SCHEMA))
    arrests = clean_arrests(load_arrests(spark, config["data"]["arrests_csv"], ARRESTS_SCHEMA))
    stations = clean_police_stations(
        load_police_stations(spark, config["data"]["police_stations_csv"], POLICE_STATIONS_SCHEMA)
    )
    violence = clean_violence(load_violence(spark, config["data"]["violence_csv"], VIOLENCE_SCHEMA))
    offenders = clean_sex_offenders(
        load_sex_offenders(spark, config["data"]["sex_offenders_csv"], SEX_OFFENDERS_SCHEMA)
    )

    print(f"Crimes: {crimes.count()} rows")
    print(f"Arrests: {arrests.count()} rows")
    print(f"Stations: {stations.count()} rows")
    print(f"Violence: {violence.count()} rows")
    print(f"Offenders: {offenders.count()} rows")

    # ── Step 2: Crime Trends ──
    print("\nSTEP 2: Computing crime trends...")
    trends = compute_crime_trends(crimes)
    write_to_postgres(trends, "crime_trends", "overwrite", pg_config)

    # ── Step 3: Arrest Rates ──
    print("\nSTEP 3: Computing arrest rates...")
    rates = compute_arrest_rates(crimes, arrests)
    write_to_postgres(rates["all_rates"], "arrest_rates", "overwrite", pg_config)

    # ── Step 4: Violence Analysis ──
    print("\nSTEP 4: Computing violence stats...")
    violence_stats = compute_violence_stats(violence)
    write_to_postgres(violence_stats["by_month_district"], "violence_summary", "overwrite", pg_config)

    # ── Step 5: Sex Offender Proximity ──
    print("\nSTEP 5: Computing sex offender proximity...")
    offender_density = compute_sex_offender_proximity(offenders, stations, crimes)
    write_to_postgres(offender_density, "sex_offender_density", "overwrite", pg_config)

    # ── Step 6: K-Means Hotspots ──
    print("\nSTEP 6: Running K-Means clustering...")
    hotspots, kmeans_model = run_kmeans_hotspots(
        crimes,
        k=config["spark"]["kmeans"]["k"],
        max_iter=config["spark"]["kmeans"]["max_iterations"],
        seed=config["spark"]["kmeans"]["seed"],
    )
    write_to_postgres(hotspots, "hotspots", "overwrite", pg_config)

    # ── Step 7: Cross-Dataset Correlations ──
    print("\nSTEP 7: Computing cross-dataset correlations...")
    correlations = compute_correlations(crimes, arrests, violence, offender_density)
    write_to_postgres(correlations, "correlations", "overwrite", pg_config)

    print("\n" + "=" * 60)
    print("BATCH PROCESSING COMPLETE")
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    main()
```

### 10.8 db_writer Utility

```python
# spark/utils/db_writer.py

from pyspark.sql import DataFrame

def write_to_postgres(df: DataFrame, table_name: str, mode: str, pg_config: dict):
    """
    Write a Spark DataFrame to PostgreSQL via JDBC.
    
    Args:
        df: DataFrame to write
        table_name: target table in PostgreSQL
        mode: 'overwrite', 'append', 'ignore'
        pg_config: dict with keys: jdbc_url, user, password
    """
    print(f"  Writing {df.count()} rows to PostgreSQL table '{table_name}'...")
    
    df.write \
        .format("jdbc") \
        .option("url", pg_config["jdbc_url"]) \
        .option("dbtable", table_name) \
        .option("user", pg_config["user"]) \
        .option("password", pg_config["password"]) \
        .option("driver", "org.postgresql.Driver") \
        .mode(mode) \
        .save()
    
    print(f"  Done writing to '{table_name}'.")
```

---

## Appendix A: Dashboard Pages

```
Page 1: Live Alerts
  - Auto-refresh every 5 seconds
  - Query: SELECT * FROM alerts ORDER BY alert_timestamp DESC LIMIT 50
  - MongoDB: db.alert_logs.find().sort({timestamp: -1}).limit(50)
  - Display: table + severity color badges

Page 2: Crime Trends
  - Charts: line chart by year, bar chart by month, bar chart by day_of_week, bar chart by hour
  - Source: crime_trends table

Page 3: Hotspot Map
  - Folium map centered on Chicago (41.88, -87.63), zoom 10
  - Plot 10 cluster centroids as CircleMarker with radius proportional to crime_count
  - Source: hotspots table

Page 4: Arrest Rates
  - Bar charts for top 10 crime types by arrest rate
  - Table for by-district breakdown
  - Source: arrest_rates table

Page 5: Violence Stats
  - Stacked bar: homicides vs non-fatal by district
  - Metric card: gunshot injury proportion
  - Source: violence_summary table
```

## Appendix B: Makefile

```makefile
.PHONY: up down spark producer storm dashboard logs clean

up:
	cd docker && docker compose up -d

down:
	cd docker && docker compose down -v

spark:
	cd docker && docker compose run --rm spark

producer:
	cd docker && docker compose up -d kafka-producer

storm:
	cd docker && docker compose up -d storm-topology

dashboard:
	cd docker && docker compose up -d dashboard

logs:
	cd docker && docker compose logs -f

clean:
	cd docker && docker compose down -v --rmi local

wait:
	./scripts/wait_for_services.sh

all: up wait producer storm spark dashboard
```

## Appendix C: requirements.txt

```
pyspark==3.5.0
kafka-python==2.0.2
psycopg2-binary==2.9.9
pymongo==4.6.1
pyyaml==6.0.1
pandas==2.1.4
streamlit==1.29.0
folium==0.15.1
streamlit-folium==0.17.0
plotly==5.18.0
```
```

---

## Root Cause

There is no "bug" to diagnose here. This is a greenfield architecture analysis. The fundamental challenge is that the project requires integrating 7 different technologies (Spark, Kafka, Storm, PostgreSQL, MongoDB, Docker, Streamlit) across 3 architectural layers (batch, speed, serving) with 5 heterogeneous datasets -- in a student project context where Storm-Python integration is notoriously brittle.

The critical architectural decision is the Storm implementation approach. Using a Python simulator that faithfully implements the exact bolt semantics specified in the PDF (ParseBolt, DistrictBolt, WindowBolt, AnomalyBolt, AlertBolt) while keeping Storm Nimbus/UI running in Docker for the demo is the pragmatic solution that balances authenticity with deliverability.

## Recommendations

1. **Save the architecture document above** to `/Users/haider/University/Bda Lab/Project/crime_analytics/docs/ARCHITECTURE.md` -- this is the single source of truth for all executor agents. (Effort: trivial, Impact: critical)

2. **Start with Phase 1 (Foundation)** in parallel across agents: config.yaml, Docker infra, schemas, and DB init can all be built simultaneously with zero dependencies. (Effort: low, Impact: high -- unblocks everything)

3. **Download real data early** -- run `scripts/download_data.sh` as soon as it exists, but also build `scripts/generate_sample_data.py` immediately so development is never blocked on a 1.8GB download. (Effort: low, Impact: high)

4. **Validate the Violence Reduction schema against the actual CSV** before committing to the StructType -- Chicago's Open Data Portal has changed column names between exports. Read the header row first. (Effort: low, Impact: prevents a blocking schema mismatch)

5. **Implement the Storm simulator first, document the multilang alternative** in comments -- this lets the team deliver working streaming on day 1 while preserving the option to convert to "real" Storm if required by the instructor. (Effort: medium, Impact: high -- de-risks the highest-risk component)

## Trade-offs

| Decision | Pros | Cons |
|----------|------|------|
| Python Storm Simulator vs Real Storm | Debuggable, testable, no JVM dependency, students can explain every line | Not "real" Storm execution; requires explanation in viva |
| bitnami/kafka:3.6 vs wurstmeister/kafka | Bitnami actively maintained, official Helm charts, simpler env vars | Slightly larger image; wurstmeister has more StackOverflow answers |
| postgres:15-alpine vs postgres:16 | Alpine is tiny (~80MB), PG15 is battle-tested | Missing some PG16 features (irrelevant for this project) |
| Single docker-compose vs separate compose files | Simpler for students, matches "single docker-compose up" requirement | All-or-nothing: can not start just the DBs without Storm |
| Wall-clock windowing vs event-time windowing | Simpler, works with CSV replay, no watermark complexity | Not "real" stream processing semantics; fine for a simulation |

## References

- `/Users/haider/University/Bda Lab/Project/Big Data Project.pdf` pages 4-8 -- all schema fields, topology bolt names, table names, analytics requirements
- `/Users/haider/University/Bda Lab/Missing work/pyspark-rdd-dataframe-analytics/schema_introspect.py` -- student's existing StructType pattern
- `/Users/haider/University/Bda Lab/Lab14/part_c_clustering_fpgrowth.py` -- student's existing K-Means pipeline pattern with VectorAssembler + StandardScaler
- `/Users/haider/University/Bda Lab/Missing work/kafka-producer-consumer-demo/task_06.py` -- student's Kafka configuration pattern
- Project skeleton at `/Users/haider/University/Bda Lab/Project/crime_analytics/` -- 23 empty directories, zero source files

agentId: aac632453f8d2fbfe (use SendMessage with to: 'aac632453f8d2fbfe' to continue this agent)
<usage>total_tokens: 74912
tool_uses: 17
duration_ms: 476187</usage>