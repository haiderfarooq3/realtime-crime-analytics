"""Compute cross-dataset Pearson correlations: violence vs arrest rate by district, and offender density vs crime rate by district."""

import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, round as spark_round, lit, corr,
    regexp_replace, trim,
)

logger = logging.getLogger(__name__)


def _normalize_district(c):
    """Normalize a district column to a leading-zero-stripped string.

    Crimes data sometimes stores districts as ``"008"`` while violence and
    sex-offender data store them as ``"8"``. To make district-level joins
    work across datasets we strip leading zeros and trim whitespace, while
    preserving the value as a string so it can still be cast to text or
    integer downstream.
    """
    return regexp_replace(trim(c.cast("string")), r"^0+(?!$)", "")


def compute_correlations(
    crimes_df: DataFrame,
    arrests_df: DataFrame,
    violence_df: DataFrame,
    offenders_density_df: DataFrame,
) -> DataFrame:
    """Compute at least two cross-dataset Pearson correlations and return a unified DataFrame.

    Correlation 1: violence rate vs arrest rate, grouped by district.
    Correlation 2: sex offender density vs crime count, grouped by district.
    Returns a single DataFrame with columns (correlation_name, group_by, group_value,
    metric_a_name, metric_a_value, metric_b_name, metric_b_value, pearson_r) matching
    the correlations PostgreSQL table schema.
    """
    spark = SparkSession.getActiveSession()

    # ── Base: crime count and arrest rate per district ──
    # Normalize district to a canonical form (strip leading zeros) so the
    # join keys match between datasets.
    crime_by_district = (
        crimes_df
        .filter(col("DISTRICT").isNotNull())
        .withColumn("district", _normalize_district(col("DISTRICT")))
        .groupBy("district")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn(
            "arrest_rate",
            spark_round(col("total_arrests") / col("total_crimes"), 4),
        )
    )

    # ── Violence count per district ──
    violence_by_district = (
        violence_df
        .filter(col("DISTRICT").isNotNull())
        .withColumn("district", _normalize_district(col("DISTRICT")))
        .groupBy("district")
        .agg(count("*").alias("violence_count"))
    )

    # ── Correlation 1: violence_rate vs arrest_rate ──
    corr1_df = (
        crime_by_district
        .join(violence_by_district, on="district", how="inner")
        .withColumn(
            "violence_rate",
            spark_round(col("violence_count") / col("total_crimes"), 4),
        )
    )

    pearson_1 = corr1_df.select(corr("violence_rate", "arrest_rate")).collect()[0][0]
    pearson_1_val = round(pearson_1, 4) if pearson_1 is not None else None

    rows_corr1 = corr1_df.select(
        lit("violence_vs_arrest_rate_by_district").alias("correlation_name"),
        lit("district").alias("group_by"),
        col("district").cast("string").alias("group_value"),
        lit("violence_rate").alias("metric_a_name"),
        col("violence_rate").cast("double").alias("metric_a_value"),
        lit("arrest_rate").alias("metric_b_name"),
        col("arrest_rate").cast("double").alias("metric_b_value"),
        lit(pearson_1_val).cast("double").alias("pearson_r"),
    )

    # ── Correlation 2: offender density vs crime count ──
    # offenders_density_df has columns (district, total_offenders, ...).
    # Normalize the offender-side district to the same canonical form used
    # by crime_by_district so the join keys match.
    offenders_for_join = (
        offenders_density_df
        .withColumn("district", _normalize_district(col("district")))
        .select(
            col("district"),
            col("total_offenders").alias("offender_count"),
        )
    )
    corr2_df = crime_by_district.join(
        offenders_for_join,
        on="district",
        how="inner",
    )

    pearson_2 = corr2_df.select(corr("offender_count", "total_crimes")).collect()[0][0]
    pearson_2_val = round(pearson_2, 4) if pearson_2 is not None else None

    rows_corr2 = corr2_df.select(
        lit("offender_density_vs_crime_rate_by_district").alias("correlation_name"),
        lit("district").alias("group_by"),
        col("district").cast("string").alias("group_value"),
        lit("offender_density").alias("metric_a_name"),
        col("offender_count").cast("double").alias("metric_a_value"),
        lit("crime_count").alias("metric_b_name"),
        col("total_crimes").cast("double").alias("metric_b_value"),
        lit(pearson_2_val).cast("double").alias("pearson_r"),
    )

    result = rows_corr1.unionByName(rows_corr2)

    logger.info(
        "compute_correlations: corr1=%.4f corr2=%.4f",
        pearson_1_val or 0.0,
        pearson_2_val or 0.0,
    )
    return result
