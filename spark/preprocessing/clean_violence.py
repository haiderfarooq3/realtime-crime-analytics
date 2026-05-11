"""Load and clean the Chicago Violence Reduction dataset, normalizing GUNSHOT_INJURY_I and parsing dates."""

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql.functions import (
    col, coalesce, to_timestamp, trim, upper, when, lit,
    regexp_replace,
)

logger = logging.getLogger(__name__)


def load_violence(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read violence reduction CSV with PERMISSIVE mode to tolerate schema drift between portal exports."""
    logger.info("Loading violence CSV from %s", path)
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .load(path)
    )
    return df


def clean_violence(df: DataFrame) -> DataFrame:
    """Parse DATE, cast AGE to int, normalize GUNSHOT_INJURY_I and district columns.

    GUNSHOT_INJURY_I is normalized: "Y" remains "Y", null/empty/anything else becomes "N".
    DISTRICT, WARD, and COMMUNITY_AREA have any trailing ".0" stripped before use.
    """
    # Parse DATE with multiple format fallbacks
    df = df.withColumn(
        "DATE_PARSED",
        coalesce(
            to_timestamp(col("DATE"), "MM/dd/yyyy hh:mm:ss a"),
            to_timestamp(col("DATE"), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
            to_timestamp(col("DATE"), "yyyy-MM-dd HH:mm:ss"),
        )
    )

    # Normalize GUNSHOT_INJURY_I to "Y" or "N".
    # The real SODA API export uses "YES"/"NO"; older portal exports used "Y"/"N".
    # Accept both so the gunshot analytics work against either source.
    df = df.withColumn(
        "GUNSHOT_INJURY_I",
        when(trim(upper(col("GUNSHOT_INJURY_I"))).isin("Y", "YES", "TRUE", "1"), lit("Y"))
        .otherwise(lit("N"))
    )

    # Cast AGE to integer; non-numeric values become null
    df = df.withColumn(
        "AGE",
        col("AGE").cast("int")
    )

    # Strip ".0" suffix from district-like columns
    for col_name in ("DISTRICT", "WARD", "COMMUNITY_AREA"):
        df = df.withColumn(
            col_name,
            regexp_replace(col(col_name), r"\.0$", "")
        )

    # Normalize SEX and RACE
    df = (
        df
        .withColumn("SEX", upper(trim(col("SEX"))))
        .withColumn("RACE", upper(trim(col("RACE"))))
    )

    logger.info("clean_violence: cleaned violence reduction data")
    return df
