"""Main entry point for the Spark batch layer. Orchestrates load, clean, analyze, and write-to-PostgreSQL for all five datasets."""

import logging
import os
import sys
import time
from typing import Any, Dict

import yaml

# Configure logging before any local imports
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("run_batch")

# SparkSession and DB utilities
from spark.utils.spark_session import get_spark_session
from spark.utils.db_writer import write_to_postgres

# Schemas
from spark.schemas.crime_schema import CRIME_SCHEMA
from spark.schemas.arrests_schema import ARRESTS_SCHEMA
from spark.schemas.police_stations_schema import POLICE_STATIONS_SCHEMA
from spark.schemas.violence_schema import VIOLENCE_SCHEMA
from spark.schemas.sex_offenders_schema import SEX_OFFENDERS_SCHEMA

# Preprocessing
from spark.preprocessing.clean_crimes import load_crimes, clean_crimes
from spark.preprocessing.clean_arrests import load_arrests, clean_arrests
from spark.preprocessing.clean_violence import load_violence, clean_violence
from spark.preprocessing.clean_sex_offenders import load_sex_offenders, clean_sex_offenders
from spark.preprocessing.clean_police_stations import load_police_stations, clean_police_stations

# Analytics
from spark.analytics.crime_trends import compute_crime_trends
from spark.analytics.arrest_rates import compute_arrest_rates
from spark.analytics.violence_analysis import compute_violence_stats
from spark.analytics.sex_offender_proximity import compute_sex_offender_proximity
from spark.analytics.cross_correlations import compute_correlations

# ML
from spark.ml.hotspot_clustering import run_kmeans_hotspots


_DEFAULT_CONFIG_PATH = os.path.join(
    os.path.dirname(__file__), "..", "config", "config.yaml"
)

_FALLBACK_CONFIG: Dict[str, Any] = {
    "spark": {
        "app_name": "CrimeAnalyticsBatch",
        "master": "local[*]",
        "log_level": "WARN",
        "shuffle_partitions": 8,
        "kmeans": {"k": 10, "max_iterations": 50, "seed": 42},
    },
    "postgres": {
        "host": "localhost",
        "port": 5432,
        "database": "crime_analytics",
        "user": "crime_admin",     # matches docker-compose POSTGRES_USER
        "password": "crime_pass",
        "jdbc_url": "jdbc:postgresql://localhost:5432/crime_analytics",
        "trends_table": "crime_trends",
        "arrest_rates_table": "arrest_rates",
        "violence_summary_table": "violence_summary",
        "sex_offender_density_table": "sex_offender_density",
        "hotspots_table": "hotspots",
        "correlations_table": "correlations",
    },
    "data": {
        "crimes_csv": "/app/data/raw/crimes.csv",
        "arrests_csv": "/app/data/raw/arrests.csv",
        "police_stations_csv": "/app/data/raw/police_stations.csv",
        "violence_csv": "/app/data/raw/violence.csv",
        "sex_offenders_csv": "/app/data/raw/sex_offenders.csv",
    },
    "logging": {
        "level": "INFO",
        "format": "%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    },
}


def _load_config(path: str) -> Dict[str, Any]:
    """Load config.yaml; fall back to hard-coded defaults if the file is missing."""
    try:
        with open(path, "r") as fh:
            cfg = yaml.safe_load(fh)
        logger.info("Loaded config from %s", path)
        return cfg
    except FileNotFoundError:
        logger.warning("config.yaml not found at %s — using built-in defaults", path)
        return _FALLBACK_CONFIG


def _print_summary(timings: Dict[str, float]) -> None:
    """Print a formatted summary table of step timings."""
    header = f"{'Step':<35} {'Duration':>10}"
    separator = "-" * len(header)
    logger.info("\n%s\n%s", header, separator)
    for step, duration in timings.items():
        logger.info("%-35s %9.1fs", step, duration)
    logger.info(separator)
    logger.info("%-35s %9.1fs", "TOTAL", sum(timings.values()))


def main() -> None:
    """Orchestrate the full Spark batch analytics pipeline."""
    config_path = os.environ.get("CONFIG_PATH", _DEFAULT_CONFIG_PATH)
    config = _load_config(config_path)

    spark_cfg = config.get("spark", _FALLBACK_CONFIG["spark"])
    pg_config = config.get("postgres", _FALLBACK_CONFIG["postgres"])
    data_cfg = config.get("data", _FALLBACK_CONFIG["data"])
    kmeans_cfg = spark_cfg.get("kmeans", {"k": 10, "max_iterations": 50, "seed": 42})

    spark = get_spark_session(
        app_name=spark_cfg.get("app_name", "CrimeAnalyticsBatch"),
        config=spark_cfg,
    )

    # Resolve table names from config so a future rename doesn't require a
    # code edit.
    tbl = {
        "trends":   pg_config.get("trends_table", "crime_trends"),
        "arrests":  pg_config.get("arrest_rates_table", "arrest_rates"),
        "violence": pg_config.get("violence_summary_table", "violence_summary"),
        "offender": pg_config.get("sex_offender_density_table", "sex_offender_density"),
        "hotspot":  pg_config.get("hotspots_table", "hotspots"),
        "corr":     pg_config.get("correlations_table", "correlations"),
    }

    timings: Dict[str, float] = {}
    failed_steps: list[str] = []

    def _run_step(name: str, fn) -> None:
        """Execute a step, capturing exceptions so one failure does not
        abort the rest of the pipeline. Failed steps are logged and the
        list is reported at the end."""
        logger.info("\nSTEP %s starting...", name)
        t0 = time.time()
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            logger.error("STEP %s FAILED: %s", name, exc, exc_info=True)
            failed_steps.append(name)
        timings[name] = time.time() - t0

    try:
        # ── Step 1: Load and clean all datasets ──
        logger.info("=" * 60)
        logger.info("STEP 1: Loading and cleaning datasets")
        logger.info("=" * 60)
        t0 = time.time()

        crimes = clean_crimes(load_crimes(spark, data_cfg["crimes_csv"], CRIME_SCHEMA))
        arrests = clean_arrests(load_arrests(spark, data_cfg["arrests_csv"], ARRESTS_SCHEMA))
        stations = clean_police_stations(
            load_police_stations(spark, data_cfg["police_stations_csv"], POLICE_STATIONS_SCHEMA)
        )
        violence = clean_violence(load_violence(spark, data_cfg["violence_csv"], VIOLENCE_SCHEMA))
        offenders = clean_sex_offenders(
            load_sex_offenders(spark, data_cfg["sex_offenders_csv"], SEX_OFFENDERS_SCHEMA)
        )

        crimes.cache()
        stations.cache()

        logger.info("Crimes:    %d rows", crimes.count())
        logger.info("Arrests:   %d rows", arrests.count())
        logger.info("Stations:  %d rows", stations.count())
        logger.info("Violence:  %d rows", violence.count())
        logger.info("Offenders: %d rows", offenders.count())
        timings["1_load_and_clean"] = time.time() - t0

        # ── Step 2: Crime Trends ──
        _run_step("2_crime_trends", lambda: write_to_postgres(
            compute_crime_trends(crimes), tbl["trends"], "overwrite", pg_config
        ))

        # ── Step 3: Arrest Rates ──
        _run_step("3_arrest_rates", lambda: write_to_postgres(
            compute_arrest_rates(crimes, arrests)["all_rates"],
            tbl["arrests"], "overwrite", pg_config
        ))

        # ── Step 4: Violence Analysis ──
        def _violence_step() -> None:
            stats = compute_violence_stats(violence)
            combined = (
                stats["by_month_district"]
                .unionByName(stats["gunshot_summary"])
                .unionByName(stats["top_communities"])
            )
            write_to_postgres(combined, tbl["violence"], "overwrite", pg_config)
        _run_step("4_violence_analysis", _violence_step)

        # ── Step 5: Sex Offender Proximity ──
        # offender_density is reused by Step 7, so compute it outside _run_step
        # and cache. If this fails, the correlations step will skip itself.
        offender_density = None
        try:
            offender_density = compute_sex_offender_proximity(offenders, stations, crimes)
            offender_density.cache()
            write_to_postgres(offender_density, tbl["offender"], "overwrite", pg_config)
            timings["5_sex_offender_proximity"] = 0.0  # backfill below
        except Exception as exc:  # noqa: BLE001
            logger.error("STEP 5 FAILED: %s", exc, exc_info=True)
            failed_steps.append("5_sex_offender_proximity")

        # ── Step 6: K-Means Hotspots ──
        _run_step("6_kmeans_hotspots", lambda: write_to_postgres(
            run_kmeans_hotspots(
                crimes,
                k=kmeans_cfg.get("k", 10),
                max_iter=kmeans_cfg.get("max_iterations", 50),
                seed=kmeans_cfg.get("seed", 42),
            )[0],
            tbl["hotspot"], "overwrite", pg_config
        ))

        # ── Step 7: Cross-Dataset Correlations ──
        if offender_density is not None:
            _run_step("7_correlations", lambda: write_to_postgres(
                compute_correlations(crimes, arrests, violence, offender_density),
                tbl["corr"], "overwrite", pg_config
            ))
        else:
            logger.warning("STEP 7 skipped — offender_density unavailable")
            failed_steps.append("7_correlations")

        # ── Summary ──
        logger.info("\n" + "=" * 60)
        logger.info("BATCH PROCESSING COMPLETE")
        if failed_steps:
            logger.warning("Failed steps: %s", ", ".join(failed_steps))
        logger.info("=" * 60)
        _print_summary(timings)
    finally:
        try:
            spark.stop()
            logger.info("SparkSession stopped.")
        except Exception:
            pass


if __name__ == "__main__":
    main()
