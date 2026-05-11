"""Load and clean the Chicago Sex Offenders CSV, parsing birth dates, casting numeric fields, and normalizing flags."""

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql.functions import (
    col, coalesce, to_date, trim, upper, when, lit,
    regexp_extract, current_date, floor, months_between,
)

logger = logging.getLogger(__name__)


def load_sex_offenders(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read sex offenders CSV with an explicit StructType schema and PERMISSIVE mode."""
    logger.info("Loading sex offenders CSV from %s", path)
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .load(path)
    )
    return df


def clean_sex_offenders(df: DataFrame) -> DataFrame:
    """Parse BIRTH_DATE, compute age in years, cast HEIGHT/WEIGHT, and normalize GENDER/RACE/VICTIM_MINOR.

    HEIGHT is a string like "506" meaning 5 feet 6 inches; it is converted to total inches as an integer.
    VICTIM_MINOR is normalized to "Y" or "N"; any other value becomes "N".
    """
    # Parse BIRTH_DATE with fallbacks
    df = df.withColumn(
        "BIRTH_DATE_PARSED",
        coalesce(
            to_date(col("BIRTH_DATE"), "MM/dd/yyyy"),
            to_date(col("BIRTH_DATE"), "yyyy-MM-dd"),
        )
    )

    # Compute age in years from birth date
    df = df.withColumn(
        "AGE_YEARS",
        floor(months_between(current_date(), col("BIRTH_DATE_PARSED")) / lit(12)).cast("int")
    )

    # Parse HEIGHT: "506" -> feet=5, inches=6 -> total_inches = 5*12+6 = 66
    df = df.withColumn(
        "HEIGHT_FEET",
        regexp_extract(col("HEIGHT"), r"^(\d)(\d{2})$", 1).cast("int")
    ).withColumn(
        "HEIGHT_INCH_PART",
        regexp_extract(col("HEIGHT"), r"^(\d)(\d{2})$", 2).cast("int")
    ).withColumn(
        "HEIGHT_INCHES",
        when(
            col("HEIGHT_FEET").isNotNull() & col("HEIGHT_INCH_PART").isNotNull(),
            col("HEIGHT_FEET") * lit(12) + col("HEIGHT_INCH_PART")
        ).otherwise(lit(None).cast("int"))
    ).drop("HEIGHT_FEET", "HEIGHT_INCH_PART")

    # Cast WEIGHT to integer
    df = df.withColumn("WEIGHT_LBS", col("WEIGHT").cast("int"))

    # Normalize categorical fields
    df = (
        df
        .withColumn("GENDER", upper(trim(col("GENDER"))))
        .withColumn("RACE", upper(trim(col("RACE"))))
    )

    # Normalize VICTIM_MINOR: only "Y" is affirmative; everything else becomes "N"
    df = df.withColumn(
        "VICTIM_MINOR",
        when(upper(trim(col("VICTIM_MINOR"))) == "Y", lit("Y")).otherwise(lit("N"))
    )

    logger.info("clean_sex_offenders: cleaned sex offenders data")
    return df
