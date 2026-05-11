"""Create and configure a SparkSession with JDBC and MongoDB connector packages for the Crime Analytics batch layer."""

import logging
from typing import Optional
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# Maven coordinates for JDBC driver and MongoDB Spark connector
_PG_PACKAGE = "org.postgresql:postgresql:42.7.3"
_MONGO_PACKAGE = "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0"


def get_spark_session(
    app_name: str = "CrimeAnalytics",
    config: Optional[dict] = None,
) -> SparkSession:
    """Build and return a SparkSession configured for batch crime analytics.

    Includes the PostgreSQL JDBC driver and MongoDB Spark connector via spark.jars.packages.
    Sets the session timezone to America/Chicago to match Chicago Open Data Portal timestamps.
    Memory settings are tuned for a laptop environment (4-8 GB available RAM).
    """
    cfg = config or {}
    master = cfg.get("master", "local[*]")
    log_level = cfg.get("log_level", "WARN")
    shuffle_partitions = str(cfg.get("shuffle_partitions", 8))

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.jars.packages", f"{_PG_PACKAGE},{_MONGO_PACKAGE}")
        .config("spark.sql.session.timeZone", "America/Chicago")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        # Memory tuning for laptop environments
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.driver.maxResultSize", "1g")
        # Reduce log noise from JDBC batch writes
        .config("spark.sql.adaptive.enabled", "true")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)

    logger.info(
        "get_spark_session: SparkSession '%s' created (master=%s, shuffle_partitions=%s)",
        app_name, master, shuffle_partitions,
    )
    return spark
