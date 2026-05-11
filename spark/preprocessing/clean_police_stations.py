"""Load and clean the Chicago Police Stations reference CSV, keeping all 25 districts and casting coordinates."""

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql.functions import col, trim, regexp_replace

logger = logging.getLogger(__name__)


def load_police_stations(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read police stations CSV with an explicit StructType schema."""
    logger.info("Loading police stations CSV from %s", path)
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .load(path)
    )
    return df


def clean_police_stations(df: DataFrame) -> DataFrame:
    """Strip trailing '.0' from DISTRICT, cast LATITUDE/LONGITUDE to double, trim string fields.

    This is a small reference dataset (~22 rows). It is broadcast-joined in proximity analysis
    rather than shuffled. All 25 Chicago PD districts are retained; no rows are filtered.
    """
    # Strip ".0" from DISTRICT and cast to int string for consistent joining
    df = df.withColumn(
        "DISTRICT",
        regexp_replace(trim(col("DISTRICT")), r"\.0$", "")
    )

    # LATITUDE and LONGITUDE are already DoubleType from the schema, but cast defensively
    df = (
        df
        .withColumn("LATITUDE", col("LATITUDE").cast("double"))
        .withColumn("LONGITUDE", col("LONGITUDE").cast("double"))
    )

    # Trim key string fields
    for c in ("DISTRICT_NAME", "ADDRESS", "CITY", "STATE", "ZIP", "PHONE"):
        df = df.withColumn(c, trim(col(c)))

    logger.info("clean_police_stations: loaded %d police station records", -1)
    return df
