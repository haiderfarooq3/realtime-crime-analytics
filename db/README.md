# Database Layer — Crime Analytics

This directory contains all database initialisation and schema files for the
Real-Time Crime Analytics & Intelligent Alert System.

---

## Contents

| File | Purpose |
|------|---------|
| `postgres_init.sql` | Idempotent DDL for all PostgreSQL tables; run automatically on container startup |
| `mongo_setup.py` | Python script that creates MongoDB collections, indexes, and TTL policies |
| `init_mongo.sh` | Shell wrapper around `mongo_setup.py`; called by the `mongo-init` Docker service |
| `migrations/` | Empty directory for future schema migrations (managed manually or via Flyway/Liquibase) |

---

## PostgreSQL

### Connection

```bash
# Inside Docker network
psql -h postgres -U crime_admin -d crime_analytics

# From host machine (port 5432 forwarded)
psql -h localhost -U crime_admin -d crime_analytics

# One-liner health check
psql -h localhost -U crime_admin -d crime_analytics \
     -c "SELECT key, value FROM metadata;"
```

Credentials are in `config/config.yaml` → `postgres.*` and matched by
`docker-compose.yml` environment variables (`POSTGRES_USER`, `POSTGRES_PASSWORD`,
`POSTGRES_DB`).

### Tables

#### `crime_trends`
Aggregated crime counts by time dimension, produced by the Spark batch layer.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `dimension` | TEXT | `year` \| `month` \| `day_of_week` \| `hour` |
| `dimension_value` | TEXT | e.g. `2024`, `March`, `Monday`, `14` |
| `crime_count` | BIGINT | Number of incidents |
| `primary_type` | TEXT | NULL for totals; crime type for per-type rows |
| `computed_at` | TIMESTAMPTZ | Spark write time |

Index: `(dimension, dimension_value)`

#### `arrest_rates`
Arrest rate broken down by crime type, district, or race.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `group_by` | TEXT | `crime_type` \| `district` \| `race` |
| `group_value` | TEXT | e.g. `BATTERY`, `08`, `BLACK` |
| `total_crimes` | BIGINT | Total incidents in this group |
| `total_arrests` | BIGINT | Incidents resulting in arrest |
| `arrest_rate` | DOUBLE PRECISION | `total_arrests / total_crimes` (0–1) |
| `rank_in_group` | INT | Top-10 rank for `crime_type`; NULL otherwise |
| `computed_at` | TIMESTAMPTZ | Spark write time |

Index: `(group_by, arrest_rate DESC)`

#### `violence_summary`
Homicide vs non-fatal aggregates, gunshot proportions, top communities.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `dimension` | TEXT | `month_district` \| `gunshot_proportion` \| `top_community` |
| `month` | TEXT | e.g. `March` |
| `district` | TEXT | Leading-zero safe, e.g. `08` |
| `community_area` | TEXT | Community area identifier |
| `homicide_count` | BIGINT | Homicide incident count |
| `nonfatal_count` | BIGINT | Non-fatal incident count |
| `gunshot_count` | BIGINT | Incidents with `GUNSHOT_INJURY_I = Y` |
| `total_incidents` | BIGINT | Total incidents |
| `gunshot_proportion` | DOUBLE PRECISION | `gunshot_count / total_incidents` |
| `computed_at` | TIMESTAMPTZ | Spark write time |

#### `sex_offender_density`
Sex offender count and minor-victim count per district, joined with police stations.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `district` | TEXT UNIQUE | Leading-zero district code |
| `total_offenders` | BIGINT | Total offenders in district |
| `minor_victim_count` | BIGINT | Offenders with `VICTIM_MINOR = Y` |
| `district_name` | TEXT | From police stations dataset |
| `station_address` | TEXT | Police station address |
| `station_lat` | DOUBLE PRECISION | Station latitude |
| `station_lon` | DOUBLE PRECISION | Station longitude |
| `computed_at` | TIMESTAMPTZ | Spark write time |

#### `hotspots`
K-Means cluster centroids (k=10) from the Spark ML layer.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `cluster_id` | INT | 0-based cluster index from KMeansModel |
| `centroid_lat` | DOUBLE PRECISION | Cluster centroid latitude |
| `centroid_lon` | DOUBLE PRECISION | Cluster centroid longitude |
| `crime_count` | BIGINT | Crimes assigned to this cluster |
| `radius_km` | DOUBLE PRECISION | Approximate spatial radius |
| `top_crime_type` | TEXT | Most frequent PRIMARY_TYPE in cluster |
| `k_value` | INT | K parameter used (default 10) |
| `model_version` | TEXT | Optional ML model run tag |
| `computed_at` | TIMESTAMPTZ | Spark write time |

Index: `(centroid_lat, centroid_lon)`

#### `correlations`
Cross-dataset Pearson correlation results.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `correlation_name` | TEXT | e.g. `violence_vs_arrest_rate_by_district` |
| `group_by` | TEXT | `district` \| `community_area` |
| `group_value` | TEXT | Specific dimension value |
| `metric_a_name` | TEXT | First metric name |
| `metric_a_value` | DOUBLE PRECISION | First metric value for this group |
| `metric_b_name` | TEXT | Second metric name |
| `metric_b_value` | DOUBLE PRECISION | Second metric value for this group |
| `pearson_r` | DOUBLE PRECISION | Overall Pearson r for this correlation |
| `computed_at` | TIMESTAMPTZ | Spark write time |

Indexes: `(correlation_name)`, `(group_by, group_value)`

#### `alerts`
Real-time anomaly alerts written by Storm AlertBolt.

| Column | Type | Notes |
|--------|------|-------|
| `id` | BIGSERIAL PK | Auto |
| `district` | TEXT | Police district (leading-zero safe) |
| `alert_timestamp` | TIMESTAMPTZ | When the alert was generated |
| `event_count` | INT | Events in sliding window |
| `threshold` | INT | Baseline threshold exceeded |
| `severity` | TEXT | `LOW` \| `MEDIUM` \| `HIGH` \| `CRITICAL` |
| `window_seconds` | INT | Sliding window size (default 300) |
| `baseline` | DOUBLE PRECISION | Rolling average baseline |
| `window_start` | TIMESTAMPTZ | Window start time |
| `window_end` | TIMESTAMPTZ | Window end time |
| `message` | TEXT | Human-readable alert message |
| `created_at` | TIMESTAMPTZ | DB insert time |

Indexes: `(district)`, `(severity)`, `(alert_timestamp DESC)`

#### `metadata`
Schema version sentinel — confirms init ran successfully.

```sql
SELECT key, value FROM metadata;
--  schema_version | 1.0
--  initialized_at | 2026-04-28 ...
--  tables         | crime_trends,arrest_rates,...
```

### Refresh Strategy

The Spark batch job (`spark/run_batch.py`) uses `mode="overwrite"` via JDBC to
replace analytical tables on each run.  Sentinel rows are re-inserted
idempotently after each Spark write using `ON CONFLICT DO NOTHING`.

Recommended schedule: run Spark batch once per day (nightly or after new data
download).

---

## MongoDB

### Connection

```bash
# Inside Docker network
mongosh mongodb://mongo:27017/crime_analytics

# From host machine (port 27017 forwarded)
mongosh mongodb://localhost:27017/crime_analytics

# One-liner health check
mongosh --quiet --eval \
  "db.getCollectionNames()" \
  mongodb://localhost:27017/crime_analytics
```

Database name: **`crime_analytics`** (set by `config/config.yaml` → `mongodb.database`).

### Collections

#### `alert_logs`
Full alert payloads written by `storm/bolts/alert_bolt.py`.

```json
{
  "alert_id":       "550e8400-e29b-41d4-a716",
  "district":       "08",
  "timestamp":      "2026-04-28T02:35:00Z",
  "event_count":    25,
  "threshold":      10,
  "severity":       "HIGH",
  "window_seconds": 300,
  "window": {
    "start":        "2026-04-28T02:30:00Z",
    "end":          "2026-04-28T02:35:00Z",
    "size_seconds": 300
  },
  "raw_events":     ["JG123456", "JG123457"],
  "events": [
    { "case_number": "JG123456", "primary_type": "BATTERY",
      "block": "001XX N STATE ST", "latitude": 41.88, "longitude": -87.62 }
  ],
  "created_at":     "2026-04-28T02:35:01Z"
}
```

Indexes:
- `{ district: 1, timestamp: -1 }` — dashboard district filter
- `{ severity: 1 }` — dashboard severity filter
- `{ created_at: -1 }` — recency sort

#### `raw_events`
Every crime event ingested from Kafka.  Auto-expired after 24 hours via TTL index.

```json
{
  "case_number":  "JF123456",
  "date":         "2026-04-28T02:34:50Z",
  "block":        "001XX N STATE ST",
  "primary_type": "BATTERY",
  "district":     "08",
  "arrest":       false,
  "latitude":     41.8827,
  "longitude":    -87.6233,
  "ingested_at":  "2026-04-28T02:34:55Z"
}
```

TTL index: `{ ingested_at: 1 }` with `expireAfterSeconds: 86400`.
MongoDB removes documents where `ingested_at < (NOW - 24h)`.

Additional indexes:
- `{ case_number: 1 }` — dedup lookup
- `{ district: 1, ingested_at: -1 }` — district activity feed

#### `correlations_full`
Overflow store for wide correlation payloads that exceed the relational schema.

```json
{
  "correlation_name": "violence_vs_arrest_rate_by_district",
  "computed_at":      "2026-04-28T03:00:00Z",
  "group_by":         "district",
  "pearson_r":        0.61,
  "data_points": [
    { "group_value": "08", "metric_a": 0.72, "metric_b": 14.3 }
  ],
  "extra_json": {}
}
```

Index: `{ correlation_name: 1 }`

### Running mongo_setup.py

```bash
# Local dev
export MONGO_URI=mongodb://localhost:27017
python3 db/mongo_setup.py

# Via shell wrapper (also used in Docker)
bash db/init_mongo.sh

# Inside Docker (after `docker-compose up -d mongo`)
docker-compose run --rm mongo-init
```

The script is idempotent — collections and indexes are created only if they do
not already exist.

---

## Schema Deviations from Architecture Doc

The following minor deviations from `docs/ARCHITECTURE.md §2.2` were made to
improve type safety and forward compatibility:

| Table | Column | Architecture spec | Actual | Reason |
|-------|--------|-------------------|--------|--------|
| `crime_trends` | `id` | `SERIAL` | `BIGSERIAL` | Prevents overflow on large datasets |
| `crime_trends` | `crime_count` | `INTEGER` | `BIGINT` | Chicago dataset has ~8M rows |
| `arrest_rates` | `total_crimes` | `INTEGER` | `BIGINT` | Same reason |
| `sex_offender_density` | `district` | `INTEGER` | `TEXT` | Preserves leading zeros (e.g. `08`) |
| `alerts` | `district` | `INTEGER` | `TEXT` | Consistent with other district columns |
| All time columns | `TIMESTAMP` | as specified | `TIMESTAMPTZ` | Correct timezone handling |
| All text columns | `VARCHAR(N)` | as specified | `TEXT` | No meaningful length constraint |
| `hotspots` | — | no `k_value`/`model_version` | added | Enables multi-k experiments |
| `alerts` | — | no `baseline`/`window_start`/`window_end` | added | Matches Storm AnomalyTuple shape |

MongoDB `raw_events` TTL field: architecture doc specifies `ingested_at`;
task brief mentions `ttl_at`.  **`ingested_at` is used** (matches the document
field that Storm/Kafka producer writes and is the standard MongoDB TTL pattern).
