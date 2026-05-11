"""Aggregate crime counts by temporal dimensions (year, month, day-of-week, hour) into a single unified DataFrame."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, year, month, dayofweek, hour,
    to_timestamp, coalesce, when, lit,
)

logger = logging.getLogger(__name__)


def compute_crime_trends(crimes_df: DataFrame) -> DataFrame:
    """Compute crime counts grouped by year, month, day_of_week, and hour.

    Expects a cleaned crimes DataFrame; DATE_PARSED is used if present, otherwise DATE is re-parsed.
    Returns a single DataFrame with columns [dimension, dimension_value, crime_count, primary_type]
    that maps directly to the crime_trends PostgreSQL table.
    """
    # Use pre-parsed column when available, otherwise re-parse from raw DATE string
    if "DATE_PARSED" in crimes_df.columns:
        df = crimes_df.filter(col("DATE_PARSED").isNotNull())
        ts_col = col("DATE_PARSED")
    else:
        df = crimes_df.withColumn(
            "DATE_PARSED",
            coalesce(
                to_timestamp(col("DATE"), "MM/dd/yyyy hh:mm:ss a"),
                to_timestamp(col("DATE"), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
            )
        ).filter(col("DATE_PARSED").isNotNull())
        ts_col = col("DATE_PARSED")

    # By Year
    by_year = (
        df.groupBy(year(ts_col).alias("dimension_value"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("year"))
        .withColumn("primary_type", lit(None).cast("string"))
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # By Month (integer 1-12)
    by_month = (
        df.groupBy(month(ts_col).alias("dimension_value"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("month"))
        .withColumn("primary_type", lit(None).cast("string"))
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # By Day of Week: dayofweek() returns 1=Sunday ... 7=Saturday
    dow_expr = (
        when(col("dow_num") == 1, "Sunday")
        .when(col("dow_num") == 2, "Monday")
        .when(col("dow_num") == 3, "Tuesday")
        .when(col("dow_num") == 4, "Wednesday")
        .when(col("dow_num") == 5, "Thursday")
        .when(col("dow_num") == 6, "Friday")
        .when(col("dow_num") == 7, "Saturday")
        .otherwise(lit(None).cast("string"))
    )
    by_dow = (
        df.groupBy(dayofweek(ts_col).alias("dow_num"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("day_of_week"))
        .withColumn("primary_type", lit(None).cast("string"))
        .withColumn("dimension_value", dow_expr)
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # By Hour (0-23)
    by_hour = (
        df.groupBy(hour(ts_col).alias("dimension_value"))
        .agg(count("*").alias("crime_count"))
        .withColumn("dimension", lit("hour"))
        .withColumn("primary_type", lit(None).cast("string"))
        .select("dimension", "dimension_value", "crime_count", "primary_type")
    )

    # Union all into one DataFrame and cast dimension_value to string for uniform schema
    result = (
        by_year
        .unionByName(by_month)
        .unionByName(by_dow)
        .unionByName(by_hour)
        .withColumn("dimension_value", col("dimension_value").cast("string"))
    )

    logger.info("compute_crime_trends: trend aggregation complete")
    return result
