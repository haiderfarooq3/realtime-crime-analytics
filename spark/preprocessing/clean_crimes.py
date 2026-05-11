"""Load and clean the Chicago Crimes 2001-Present CSV into a Spark DataFrame with normalized columns and parsed timestamps."""

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql.functions import (
    col, to_timestamp, coalesce, year, month, dayofweek, hour,
    trim, upper, regexp_replace, when, lit,
)

logger = logging.getLogger(__name__)


def load_crimes(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read crimes CSV with an explicit StructType schema and PERMISSIVE mode for malformed rows."""
    logger.info("Loading crimes CSV from %s", path)
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .load(path)
    )
    return df


def clean_crimes(df: DataFrame) -> DataFrame:
    """Parse timestamps, extract time features, cast numeric columns, and drop low-quality rows.

    Returns a DataFrame with upper-snake-case column names, a parsed DATE_PARSED timestamp column,
    and derived columns HOUR, DAY_OF_WEEK, MONTH_NUM, and YEAR_NUM for trend analysis.
    """
    # Parse DATE: Chicago portal uses 'MM/dd/yyyy hh:mm:ss a'; SODA API returns ISO format
    df = df.withColumn(
        "DATE_PARSED",
        coalesce(
            to_timestamp(col("DATE"), "MM/dd/yyyy hh:mm:ss a"),
            to_timestamp(col("DATE"), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
            to_timestamp(col("DATE"), "yyyy-MM-dd HH:mm:ss"),
        )
    )

    # Drop rows missing the join key or timestamp
    df = df.filter(col("CASE_NUMBER").isNotNull() & col("DATE_PARSED").isNotNull())

    # Trim and normalise CASE_NUMBER
    df = df.withColumn("CASE_NUMBER", trim(col("CASE_NUMBER")))

    # Clean DISTRICT / WARD / COMMUNITY_AREA: strip ".0" suffix then cast to int
    for col_name in ("DISTRICT", "WARD", "COMMUNITY_AREA"):
        df = df.withColumn(
            col_name,
            regexp_replace(col(col_name), r"\.0$", "")
        )

    # Extract time features
    df = (
        df
        .withColumn("HOUR", hour(col("DATE_PARSED")))
        .withColumn("DAY_OF_WEEK", dayofweek(col("DATE_PARSED")))
        .withColumn("MONTH_NUM", month(col("DATE_PARSED")))
        .withColumn("YEAR_NUM", year(col("DATE_PARSED")))
    )

    # Normalise boolean columns: ARREST and DOMESTIC come through as BooleanType from schema,
    # but may arrive as strings if inferSchema was bypassed; coerce defensively.
    df = (
        df
        .withColumn(
            "ARREST",
            when(col("ARREST").cast("string").isin("true", "True", "TRUE", "Y", "1"), lit(True))
            .when(col("ARREST").cast("string").isin("false", "False", "FALSE", "N", "0"), lit(False))
            .otherwise(col("ARREST"))
        )
        .withColumn(
            "DOMESTIC",
            when(col("DOMESTIC").cast("string").isin("true", "True", "TRUE", "Y", "1"), lit(True))
            .when(col("DOMESTIC").cast("string").isin("false", "False", "FALSE", "N", "0"), lit(False))
            .otherwise(col("DOMESTIC"))
        )
    )

    # Filter out rows with invalid coordinate bounds (Chicago bounding box sanity check)
    df = df.filter(
        col("LATITUDE").isNull()
        | (col("LATITUDE").between(41.6, 42.1) & col("LONGITUDE").between(-87.95, -87.5))
    )

    logger.info("clean_crimes: %d rows after cleaning", df.count() if logger.isEnabledFor(logging.DEBUG) else -1)
    return df
