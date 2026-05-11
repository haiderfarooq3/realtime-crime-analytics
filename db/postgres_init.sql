-- =============================================================
-- db/postgres_init.sql
-- Real-Time Crime Analytics & Intelligent Alert System
-- Idempotent DDL -- safe to run multiple times.
-- Run automatically by the postgres container on startup via:
--   /docker-entrypoint-initdb.d/postgres_init.sql
-- =============================================================

-- NOTE: PostGIS is NOT required; lat/lon are stored as DOUBLE PRECISION.
-- The postgres container creates the database named by POSTGRES_DB env var.
-- All tables go into the default "public" schema.

-- =============================================================
-- 1. crime_trends
--    Aggregated crime counts by time dimension (year, month,
--    day_of_week, hour). One row per (dimension, dimension_value).
--    Source: spark/analytics/crime_trends.py :: compute_crime_trends()
-- =============================================================
CREATE TABLE IF NOT EXISTS crime_trends (
    id              BIGSERIAL PRIMARY KEY,
    dimension       TEXT NOT NULL,
    -- 'year' | 'month' | 'day_of_week' | 'hour'
    dimension_value TEXT NOT NULL,
    -- e.g. '2024', 'March', 'Monday', '14'
    crime_count     BIGINT NOT NULL,
    primary_type    TEXT,
    -- NULL for totals; non-null for per-type breakdown rows
    computed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- A functional unique index lets us treat NULL primary_type as the canonical
-- "totals" row while still rejecting duplicate per-type rows. Inline UNIQUE
-- constraints cannot wrap COALESCE in standard PostgreSQL grammar, so we use
-- a separate functional index instead.
CREATE UNIQUE INDEX IF NOT EXISTS idx_trends_unique
    ON crime_trends (dimension, dimension_value, COALESCE(primary_type, ''));

COMMENT ON TABLE  crime_trends                    IS 'Aggregated crime counts produced by the Spark batch layer.';
COMMENT ON COLUMN crime_trends.dimension          IS 'Time granularity: year | month | day_of_week | hour';
COMMENT ON COLUMN crime_trends.dimension_value    IS 'Human-readable value, e.g. 2024, March, Monday, 14';
COMMENT ON COLUMN crime_trends.crime_count        IS 'Total number of crime incidents for this dimension slice';
COMMENT ON COLUMN crime_trends.primary_type       IS 'NULL for aggregate totals; crime type string for per-type rows';
COMMENT ON COLUMN crime_trends.computed_at        IS 'Wall-clock time when Spark wrote this row';

CREATE INDEX IF NOT EXISTS idx_trends_dim
    ON crime_trends (dimension, dimension_value);

-- =============================================================
-- 2. arrest_rates
--    Arrest rate broken down by crime type, district, or race.
--    A single table with a discriminator column covers all three
--    subtables (by_type, by_district, by_race, top10) that
--    compute_arrest_rates() returns.
--    Source: spark/analytics/arrest_rates.py :: compute_arrest_rates()
-- =============================================================
CREATE TABLE IF NOT EXISTS arrest_rates (
    id              BIGSERIAL PRIMARY KEY,
    group_by        TEXT NOT NULL,
    -- 'crime_type' | 'district' | 'race'
    group_value     TEXT NOT NULL,
    -- e.g. 'BATTERY', '08', 'BLACK'
    total_crimes    BIGINT NOT NULL,
    total_arrests   BIGINT NOT NULL,
    arrest_rate     DOUBLE PRECISION NOT NULL,
    -- total_arrests / total_crimes
    rank_in_group   INT,
    -- populated for top-10 rows; NULL otherwise
    computed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (group_by, group_value)
);

COMMENT ON TABLE  arrest_rates                IS 'Arrest rates by crime type, district, and race.';
COMMENT ON COLUMN arrest_rates.group_by       IS 'Dimension discriminator: crime_type | district | race';
COMMENT ON COLUMN arrest_rates.group_value    IS 'Value within the dimension, e.g. BATTERY, 08, BLACK';
COMMENT ON COLUMN arrest_rates.total_crimes   IS 'Total crime incidents in this group';
COMMENT ON COLUMN arrest_rates.total_arrests  IS 'Number of incidents resulting in arrest';
COMMENT ON COLUMN arrest_rates.arrest_rate    IS 'Fraction arrested (0.0 – 1.0)';
COMMENT ON COLUMN arrest_rates.rank_in_group  IS 'Rank among top-10 for crime_type dimension; NULL otherwise';

CREATE INDEX IF NOT EXISTS idx_arrest_rates_group
    ON arrest_rates (group_by, arrest_rate DESC);

-- =============================================================
-- 3. violence_summary
--    Homicide vs non-fatal aggregates, gunshot proportions, and
--    top communities.
--    Source: spark/analytics/violence_analysis.py :: compute_violence_stats()
-- =============================================================
CREATE TABLE IF NOT EXISTS violence_summary (
    id                  BIGSERIAL PRIMARY KEY,
    dimension           TEXT NOT NULL,
    -- 'month_district' | 'gunshot_proportion' | 'top_community'
    month               TEXT,
    -- e.g. 'March' -- NULL for non-month dimensions
    district            TEXT,
    -- district identifier as text to handle leading-zero codes
    community_area      TEXT,
    -- community area identifier
    homicide_count      BIGINT NOT NULL DEFAULT 0,
    nonfatal_count      BIGINT NOT NULL DEFAULT 0,
    gunshot_count       BIGINT NOT NULL DEFAULT 0,
    -- incidents with GUNSHOT_INJURY_I = 'Y'
    total_incidents     BIGINT NOT NULL DEFAULT 0,
    gunshot_proportion  DOUBLE PRECISION,
    -- gunshot_count / total_incidents
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  violence_summary                   IS 'Violence reduction dataset aggregates from Spark batch layer.';
COMMENT ON COLUMN violence_summary.dimension         IS 'Row type: month_district | gunshot_proportion | top_community';
COMMENT ON COLUMN violence_summary.gunshot_count     IS 'Incidents where GUNSHOT_INJURY_I = Y';
COMMENT ON COLUMN violence_summary.gunshot_proportion IS 'Fraction of incidents involving gunshot injury';

CREATE INDEX IF NOT EXISTS idx_violence_dim
    ON violence_summary (dimension);

-- =============================================================
-- 4. sex_offender_density
--    Offender count and minor-victim count per district, joined
--    with police station coordinates.
--    Source: spark/analytics/sex_offender_proximity.py
-- =============================================================
CREATE TABLE IF NOT EXISTS sex_offender_density (
    id                  BIGSERIAL PRIMARY KEY,
    district            TEXT NOT NULL,
    -- leading-zero district codes, e.g. '08'
    total_offenders     BIGINT NOT NULL,
    minor_victim_count  BIGINT NOT NULL,
    -- offenders with VICTIM_MINOR = 'Y'
    district_name       TEXT,
    station_address     TEXT,
    station_lat         DOUBLE PRECISION,
    station_lon         DOUBLE PRECISION,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (district)
);

COMMENT ON TABLE  sex_offender_density                  IS 'Sex offender density per police district, joined with station geodata.';
COMMENT ON COLUMN sex_offender_density.district         IS 'Police district identifier (text to preserve leading zeros)';
COMMENT ON COLUMN sex_offender_density.minor_victim_count IS 'Count of offenders whose VICTIM_MINOR flag is Y';
COMMENT ON COLUMN sex_offender_density.station_lat      IS 'Police station latitude from police_stations dataset';
COMMENT ON COLUMN sex_offender_density.station_lon      IS 'Police station longitude from police_stations dataset';

CREATE INDEX IF NOT EXISTS idx_sex_offender_district
    ON sex_offender_density (district);

-- =============================================================
-- 5. hotspots
--    K-Means cluster centroids (k=10) from the Spark ML layer.
--    Source: spark/ml/hotspot_clustering.py :: run_kmeans_hotspots()
-- =============================================================
CREATE TABLE IF NOT EXISTS hotspots (
    id              BIGSERIAL PRIMARY KEY,
    cluster_id      INT NOT NULL,
    centroid_lat    DOUBLE PRECISION NOT NULL,
    centroid_lon    DOUBLE PRECISION NOT NULL,
    crime_count     BIGINT NOT NULL,
    -- number of crimes assigned to this cluster
    radius_km       DOUBLE PRECISION,
    -- approximate spatial radius of the cluster
    top_crime_type  TEXT,
    -- most frequent PRIMARY_TYPE in this cluster
    k_value         INT NOT NULL DEFAULT 10,
    -- k used for this run (allows multi-k experiments)
    model_version   TEXT,
    -- optional tag for the ML model run
    computed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  hotspots                  IS 'K-Means crime hotspot cluster centroids from Spark ML.';
COMMENT ON COLUMN hotspots.cluster_id       IS 'Cluster index (0-based) from KMeansModel';
COMMENT ON COLUMN hotspots.crime_count      IS 'Number of crime incidents assigned to this cluster';
COMMENT ON COLUMN hotspots.radius_km        IS 'Approximate cluster radius in kilometres';
COMMENT ON COLUMN hotspots.k_value          IS 'K parameter used for the clustering run';

CREATE INDEX IF NOT EXISTS idx_hotspots_centroid
    ON hotspots (centroid_lat, centroid_lon);

-- =============================================================
-- 6. correlations
--    Cross-dataset correlation results (at least 2 pairs).
--    Source: spark/analytics/cross_correlations.py :: compute_correlations()
-- =============================================================
CREATE TABLE IF NOT EXISTS correlations (
    id                  BIGSERIAL PRIMARY KEY,
    correlation_name    TEXT NOT NULL,
    -- e.g. 'violence_vs_arrest_rate_by_district'
    group_by            TEXT NOT NULL,
    -- e.g. 'district' | 'community_area'
    group_value         TEXT NOT NULL,
    metric_a_name       TEXT NOT NULL,
    metric_a_value      DOUBLE PRECISION,
    metric_b_name       TEXT NOT NULL,
    metric_b_value      DOUBLE PRECISION,
    pearson_r           DOUBLE PRECISION,
    -- overall Pearson r for (metric_a, metric_b) across all groups
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  correlations                  IS 'Cross-dataset Pearson correlation results from Spark analytics.';
COMMENT ON COLUMN correlations.correlation_name IS 'Identifies which two metrics are correlated';
COMMENT ON COLUMN correlations.group_by         IS 'Grouping dimension: district | community_area';
COMMENT ON COLUMN correlations.pearson_r        IS 'Pearson correlation coefficient for the pair across all dimension values';

CREATE INDEX IF NOT EXISTS idx_corr_name
    ON correlations (correlation_name);
CREATE INDEX IF NOT EXISTS idx_corr_group
    ON correlations (group_by, group_value);

-- =============================================================
-- 7. alerts
--    Real-time anomaly alerts emitted by Storm AlertBolt.
--    Source: storm/bolts/alert_bolt.py :: AlertBolt.process()
-- =============================================================
CREATE TABLE IF NOT EXISTS alerts (
    id              BIGSERIAL PRIMARY KEY,
    district        TEXT NOT NULL,
    -- text to handle leading-zero district codes
    alert_timestamp TIMESTAMPTZ NOT NULL,
    event_count     INT NOT NULL,
    threshold       INT NOT NULL,
    severity        TEXT NOT NULL,
    -- 'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL'
    window_seconds  INT NOT NULL DEFAULT 300,
    baseline        DOUBLE PRECISION,
    -- rolling baseline used for threshold comparison
    window_start    TIMESTAMPTZ,
    window_end      TIMESTAMPTZ,
    message         TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  alerts                    IS 'Real-time anomaly alerts written by Storm AlertBolt.';
COMMENT ON COLUMN alerts.district           IS 'Police district that triggered the alert';
COMMENT ON COLUMN alerts.alert_timestamp    IS 'Wall-clock time the alert was generated by AnomalyBolt';
COMMENT ON COLUMN alerts.event_count        IS 'Number of crime events observed in the sliding window';
COMMENT ON COLUMN alerts.threshold          IS 'Baseline threshold that was exceeded';
COMMENT ON COLUMN alerts.severity           IS 'Alert level: LOW | MEDIUM | HIGH | CRITICAL';
COMMENT ON COLUMN alerts.window_seconds     IS 'Sliding window size in seconds (default 300)';
COMMENT ON COLUMN alerts.baseline           IS 'Rolling average baseline used for anomaly detection';
COMMENT ON COLUMN alerts.window_start       IS 'Start of the sliding window that produced this alert';
COMMENT ON COLUMN alerts.window_end         IS 'End of the sliding window that produced this alert';

CREATE INDEX IF NOT EXISTS idx_alerts_district
    ON alerts (district);
CREATE INDEX IF NOT EXISTS idx_alerts_severity
    ON alerts (severity);
CREATE INDEX IF NOT EXISTS idx_alerts_timestamp
    ON alerts (alert_timestamp DESC);

-- =============================================================
-- 8. metadata
--    Schema version sentinel -- confirms init ran successfully.
-- =============================================================
CREATE TABLE IF NOT EXISTS metadata (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  metadata IS 'Schema version sentinel and operational metadata.';

INSERT INTO metadata (key, value, updated_at) VALUES
    ('schema_version',  '1.0',        NOW()),
    ('initialized_at',  NOW()::TEXT,  NOW()),
    ('tables',          'crime_trends,arrest_rates,violence_summary,sex_offender_density,hotspots,correlations,alerts', NOW())
ON CONFLICT (key) DO NOTHING;

-- Sentinel rows in each table so downstream health-checks can confirm tables exist.
INSERT INTO crime_trends (dimension, dimension_value, crime_count)
    VALUES ('__sentinel__', '__init__', 0)
    ON CONFLICT DO NOTHING;

INSERT INTO arrest_rates (group_by, group_value, total_crimes, total_arrests, arrest_rate)
    VALUES ('__sentinel__', '__init__', 0, 0, 0.0)
    ON CONFLICT DO NOTHING;

-- violence_summary has no unique constraint; guard with NOT EXISTS
INSERT INTO violence_summary (dimension, homicide_count, nonfatal_count, gunshot_count, total_incidents)
    SELECT '__sentinel__', 0, 0, 0, 0
    WHERE NOT EXISTS (
        SELECT 1 FROM violence_summary WHERE dimension = '__sentinel__'
    );

INSERT INTO sex_offender_density (district, total_offenders, minor_victim_count)
    VALUES ('__sentinel__', 0, 0)
    ON CONFLICT DO NOTHING;

-- hotspots has no unique constraint; guard with NOT EXISTS
INSERT INTO hotspots (cluster_id, centroid_lat, centroid_lon, crime_count)
    SELECT -1, 0.0, 0.0, 0
    WHERE NOT EXISTS (
        SELECT 1 FROM hotspots WHERE cluster_id = -1
    );

-- correlations has no unique constraint; guard with NOT EXISTS
INSERT INTO correlations (correlation_name, group_by, group_value, metric_a_name, metric_b_name)
    SELECT '__sentinel__', '__none__', '__init__', 'n/a', 'n/a'
    WHERE NOT EXISTS (
        SELECT 1 FROM correlations WHERE correlation_name = '__sentinel__'
    );

-- alerts has no unique constraint; guard with NOT EXISTS
INSERT INTO alerts (district, alert_timestamp, event_count, threshold, severity)
    SELECT '__sentinel__', NOW(), 0, 0, 'LOW'
    WHERE NOT EXISTS (
        SELECT 1 FROM alerts WHERE district = '__sentinel__'
    );

-- Final confirmation message (visible in postgres container logs)
DO $$
BEGIN
    RAISE NOTICE 'crime_analytics schema v1.0 initialized successfully at %', NOW();
END $$;
