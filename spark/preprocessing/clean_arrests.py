"""Load and clean the Chicago Arrests CSV into a normalized Spark DataFrame with parsed arrest dates."""

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql.functions import col, coalesce, to_timestamp, to_date, trim, upper

logger = logging.getLogger(__name__)


def load_arrests(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read arrests CSV with an explicit StructType schema and PERMISSIVE mode."""
    logger.info("Loading arrests CSV from %s", path)
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .load(path)
    )
    return df


def clean_arrests(df: DataFrame) -> DataFrame:
    """Parse ARREST_DATE, normalize RACE, trim CASE_NUMBER, and drop rows missing CB_NO.

    ARREST_DATE handling uses coalesce to support both the timestamp variant from newer portal
    exports and the date-only variant that appears in older exports.
    """
    # Parse ARREST_DATE with multiple format fallbacks
    df = df.withColumn(
        "ARREST_DATE_PARSED",
        coalesce(
            to_timestamp(col("ARREST_DATE"), "MM/dd/yyyy hh:mm:ss a"),
            to_timestamp(col("ARREST_DATE"), "MM/dd/yyyy"),
            to_timestamp(col("ARREST_DATE"), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
            to_date(col("ARREST_DATE"), "MM/dd/yyyy").cast("timestamp"),
        )
    )

    # Trim join key and normalise whitespace
    df = df.withColumn("CASE_NUMBER", trim(col("CASE_NUMBER")))

    # Normalise RACE: uppercase and trim
    df = df.withColumn("RACE", upper(trim(col("RACE"))))

    # Drop rows missing the primary key
    df = df.filter(col("CB_NO").isNotNull())

    logger.info("clean_arrests: loaded and cleaned arrests data")
    return df
