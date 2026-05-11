"""Write Spark DataFrames to PostgreSQL via JDBC using the org.postgresql.Driver."""

import logging
from typing import Optional
from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)

_DEFAULT_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "database": "crime_analytics",
    "user": "crime_admin",     # matches docker-compose POSTGRES_USER
    "password": "crime_pass",
}


def _build_jdbc_url(config: dict) -> str:
    """Construct a JDBC URL from host/port/database config keys."""
    host = config.get("host", _DEFAULT_CONFIG["host"])
    port = config.get("port", _DEFAULT_CONFIG["port"])
    database = config.get("database", _DEFAULT_CONFIG["database"])
    # Accept a pre-built jdbc_url if provided
    if "jdbc_url" in config:
        return config["jdbc_url"]
    return f"jdbc:postgresql://{host}:{port}/{database}"


def write_to_postgres(
    df: DataFrame,
    table: str,
    mode: str = "overwrite",
    config: Optional[dict] = None,
) -> None:
    """Write a Spark DataFrame to a PostgreSQL table via JDBC.

    Args:
        df:     DataFrame to persist.
        table:  Target PostgreSQL table name.
        mode:   Spark write mode — 'overwrite', 'append', or 'ignore'.
        config: Dict with postgres connection keys (host, port, database, user, password)
                or a pre-built jdbc_url.  Falls back to localhost defaults if None.
    """
    cfg = config or _DEFAULT_CONFIG
    jdbc_url = _build_jdbc_url(cfg)
    user = cfg.get("user", _DEFAULT_CONFIG["user"])
    password = cfg.get("password", _DEFAULT_CONFIG["password"])

    logger.info("write_to_postgres: writing to table '%s' (mode=%s)", table, mode)

    (
        df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .mode(mode)
        .save()
    )

    logger.info("write_to_postgres: finished writing to '%s'", table)
