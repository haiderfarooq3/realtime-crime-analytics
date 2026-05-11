"""Compute arrest rates by crime type, district, and race by joining the crimes and arrests datasets."""

import logging
from typing import Dict
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, sum as spark_sum, round as spark_round, lit,
)

logger = logging.getLogger(__name__)


def compute_arrest_rates(crimes_df: DataFrame, arrests_df: DataFrame) -> Dict[str, DataFrame]:
    """Calculate arrest rate broken down by primary crime type, police district, and arrestee race.

    Returns a dict with keys 'all_rates' and 'top10'.  'all_rates' is the union of by_type,
    by_district, and by_race DataFrames, each conforming to the arrest_rates PostgreSQL schema
    (group_by, group_value, total_crimes, total_arrests, arrest_rate).  'top10' contains the
    top 10 primary crime types by arrest_rate (minimum 100 crimes to avoid noise from rare types).
    """
    # ── By Crime Type (uses ARREST boolean from crimes table) ──
    by_type = (
        crimes_df
        .filter(col("PRIMARY_TYPE").isNotNull())
        .groupBy("PRIMARY_TYPE")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn(
            "arrest_rate",
            spark_round(col("total_arrests") / col("total_crimes"), 4),
        )
        .withColumn("group_by", lit("crime_type"))
        .withColumnRenamed("PRIMARY_TYPE", "group_value")
        .select("group_by", "group_value", "total_crimes", "total_arrests", "arrest_rate")
    )

    # ── By District ──
    by_district = (
        crimes_df
        .filter(col("DISTRICT").isNotNull())
        .groupBy("DISTRICT")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn(
            "arrest_rate",
            spark_round(col("total_arrests") / col("total_crimes"), 4),
        )
        .withColumn("group_by", lit("district"))
        .withColumn("group_value", col("DISTRICT").cast("string"))
        .select("group_by", "group_value", "total_crimes", "total_arrests", "arrest_rate")
    )

    # ── By Race (requires joining with arrests dataset for race info) ──
    # Use left join so crimes without a matching arrest still count toward total_crimes
    joined = crimes_df.join(
        arrests_df.select("CASE_NUMBER", "RACE").dropDuplicates(["CASE_NUMBER"]),
        on="CASE_NUMBER",
        how="left",
    )
    by_race = (
        joined
        .filter(col("RACE").isNotNull())
        .groupBy("RACE")
        .agg(
            count("*").alias("total_crimes"),
            spark_sum(col("ARREST").cast("int")).alias("total_arrests"),
        )
        .withColumn(
            "arrest_rate",
            spark_round(col("total_arrests") / col("total_crimes"), 4),
        )
        .withColumn("group_by", lit("race"))
        .withColumnRenamed("RACE", "group_value")
        .select("group_by", "group_value", "total_crimes", "total_arrests", "arrest_rate")
    )

    # ── Top 10 primary types by arrest rate (min 100 crimes threshold) ──
    top10 = (
        by_type
        .filter(col("total_crimes") >= 100)
        .orderBy(col("arrest_rate").desc())
        .limit(10)
    )

    # ── Union all breakdowns for a single write ──
    all_rates = by_type.unionByName(by_district).unionByName(by_race)

    logger.info("compute_arrest_rates: completed")
    return {"all_rates": all_rates, "top10": top10, "by_type": by_type, "by_district": by_district, "by_race": by_race}
