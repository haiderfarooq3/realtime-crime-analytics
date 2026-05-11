"""Analyze violence reduction data: homicide vs non-fatal splits, gunshot proportions, and top community areas."""

import logging
from typing import Dict
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, when, lit, round as spark_round,
)

logger = logging.getLogger(__name__)


def compute_violence_stats(violence_df: DataFrame) -> Dict[str, DataFrame]:
    """Compute violence metrics: homicide/non-fatal counts by month and district, gunshot proportion, and top communities.

    Returns a dict with keys 'by_month_district', 'gunshot_summary', and 'top_communities'.
    Each DataFrame conforms to the violence_summary PostgreSQL table schema.
    """
    df = violence_df

    # ── (a) Homicide vs non-fatal by month and district ──
    # Tag each incident as homicide based on VICTIMIZATION_FBI_CD containing "09"
    # OR the VICTIMIZATION_PRIMARY / INCIDENT_PRIMARY descriptions matching
    # "HOMICIDE" (the real SODA API uses these column names).
    df_tagged = (
        df
        .withColumn(
            "is_homicide",
            when(
                col("VICTIMIZATION_FBI_CD").contains("09")
                | col("VICTIMIZATION_PRIMARY").rlike("(?i)HOMICIDE")
                | col("INCIDENT_PRIMARY").rlike("(?i)HOMICIDE"),
                lit(1),
            ).otherwise(lit(0))
        )
        .withColumn("is_nonfatal", when(col("is_homicide") == 0, lit(1)).otherwise(lit(0)))
        .withColumn("is_gunshot", when(col("GUNSHOT_INJURY_I") == "Y", lit(1)).otherwise(lit(0)))
    )

    by_month_district = (
        df_tagged
        .filter(col("MONTH").isNotNull() & col("DISTRICT").isNotNull())
        .groupBy("MONTH", "DISTRICT")
        .agg(
            spark_sum("is_homicide").alias("homicide_count"),
            spark_sum("is_nonfatal").alias("nonfatal_count"),
            spark_sum("is_gunshot").alias("gunshot_count"),
            count("*").alias("total_incidents"),
        )
        .withColumn("dimension", lit("month_district"))
        .withColumn("community_area", lit(None).cast("int"))
        .withColumn(
            "gunshot_proportion",
            spark_round(col("gunshot_count") / col("total_incidents"), 4),
        )
        .select(
            col("dimension"),
            col("MONTH").alias("month"),
            col("DISTRICT").cast("int").alias("district"),
            col("community_area"),
            col("homicide_count"),
            col("nonfatal_count"),
            col("gunshot_count"),
            col("total_incidents"),
            col("gunshot_proportion"),
        )
    )

    # ── (b) Gunshot proportion summary (single-row aggregate) ──
    spark = SparkSession.getActiveSession()
    total = df.count()
    gunshot_count = df.filter(col("GUNSHOT_INJURY_I") == "Y").count()
    gunshot_proportion = round(gunshot_count / total, 4) if total > 0 else 0.0

    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, LongType
    gunshot_schema = StructType([
        StructField("dimension", StringType(), False),
        StructField("month", StringType(), True),
        StructField("district", IntegerType(), True),
        StructField("community_area", IntegerType(), True),
        StructField("homicide_count", LongType(), False),
        StructField("nonfatal_count", LongType(), False),
        StructField("gunshot_count", LongType(), False),
        StructField("total_incidents", LongType(), False),
        StructField("gunshot_proportion", DoubleType(), True),
    ])
    gunshot_summary = spark.createDataFrame(
        [(
            "gunshot_proportion",
            None,
            None,
            None,
            0,
            0,
            int(gunshot_count),
            int(total),
            gunshot_proportion,
        )],
        schema=gunshot_schema,
    )

    # ── (c) Top 20 community areas by incident count ──
    top_communities = (
        df
        .filter(col("COMMUNITY_AREA").isNotNull())
        .groupBy("COMMUNITY_AREA")
        .agg(count("*").alias("total_incidents"))
        .orderBy(col("total_incidents").desc())
        .limit(20)
        .withColumn("dimension", lit("top_community"))
        .withColumn("month", lit(None).cast("string"))
        .withColumn("district", lit(None).cast("int"))
        .withColumn("community_area", col("COMMUNITY_AREA").cast("int"))
        .withColumn("homicide_count", lit(0))
        .withColumn("nonfatal_count", lit(0))
        .withColumn("gunshot_count", lit(0))
        .withColumn("gunshot_proportion", lit(None).cast("double"))
        .select(
            "dimension", "month", "district", "community_area",
            "homicide_count", "nonfatal_count", "gunshot_count",
            "total_incidents", "gunshot_proportion",
        )
    )

    logger.info("compute_violence_stats: completed")
    return {
        "by_month_district": by_month_district,
        "gunshot_summary": gunshot_summary,
        "top_communities": top_communities,
    }
