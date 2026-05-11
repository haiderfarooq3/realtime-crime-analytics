"""Join sex offenders with police stations by deriving district from BLOCK address using a Crime-data lookup."""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, sum as spark_sum, when, lit,
    regexp_extract, broadcast, first,
)

logger = logging.getLogger(__name__)


def compute_sex_offender_proximity(
    offenders_df: DataFrame,
    stations_df: DataFrame,
    crimes_df: DataFrame = None,
) -> DataFrame:
    """Compute sex offender density per district and join with police station details.

    Because the Sex Offenders dataset has no DISTRICT column, district is inferred from the
    three-digit numeric prefix of the BLOCK field (e.g., "001XX N STATE ST" -> "001") using a
    mapping derived from the Crime dataset.  If crimes_df is not supplied, a partial result is
    returned with inferred_district set to null for offenders whose block cannot be mapped.

    Returns a DataFrame with columns (district, total_offenders, minor_victim_count,
    DISTRICT_NAME, station_address) suitable for the sex_offender_density PostgreSQL table.
    """
    # ── Step 1: Build block-prefix-to-district mapping from Crime data ──
    if crimes_df is not None:
        block_district_map = (
            crimes_df
            .filter(col("BLOCK").isNotNull() & col("DISTRICT").isNotNull())
            .withColumn("block_prefix", regexp_extract(col("BLOCK"), r"^(\d{3})", 1))
            .filter(col("block_prefix") != "")
            .groupBy("block_prefix")
            .agg(first("DISTRICT").alias("inferred_district"))
        )
        logger.info("compute_sex_offender_proximity: built block-prefix-to-district lookup")
    else:
        block_district_map = None
        logger.warning(
            "compute_sex_offender_proximity: crimes_df not provided; district inference disabled"
        )

    # ── Step 2: Extract block prefix from offenders and map to district ──
    offenders_with_prefix = offenders_df.withColumn(
        "block_prefix",
        regexp_extract(col("BLOCK"), r"^(\d{3})", 1),
    )

    if block_district_map is not None:
        offenders_mapped = offenders_with_prefix.join(
            broadcast(block_district_map),
            on="block_prefix",
            how="left",
        )
    else:
        offenders_mapped = offenders_with_prefix.withColumn(
            "inferred_district", lit(None).cast("string")
        )

    # ── Step 3: Compute density per district ──
    density = (
        offenders_mapped
        .filter(col("inferred_district").isNotNull())
        .groupBy("inferred_district")
        .agg(
            count("*").alias("total_offenders"),
            spark_sum(
                when(col("VICTIM_MINOR") == "Y", 1).otherwise(0)
            ).alias("minor_victim_count"),
        )
        .withColumnRenamed("inferred_district", "district")
    )

    # ── Step 4: Join with police stations for station metadata ──
    stations_lookup = stations_df.select(
        col("DISTRICT").alias("district"),
        col("DISTRICT_NAME"),
        col("ADDRESS").alias("station_address"),
    )

    result = density.join(
        broadcast(stations_lookup),
        on="district",
        how="left",
    ).orderBy(col("total_offenders").desc())

    logger.info("compute_sex_offender_proximity: completed")
    return result


def get_victim_minor_priority(offenders_df: DataFrame, stations_df: DataFrame, crimes_df: DataFrame = None) -> DataFrame:
    """Return full records for offenders where VICTIM_MINOR is 'Y', joined with inferred district.

    This is a secondary output retained for priority alerting and district-level drill-down.
    """
    density_df = compute_sex_offender_proximity(offenders_df, stations_df, crimes_df)
    offenders_with_prefix = offenders_df.withColumn(
        "block_prefix",
        regexp_extract(col("BLOCK"), r"^(\d{3})", 1),
    )

    if crimes_df is not None:
        block_district_map = (
            crimes_df
            .filter(col("BLOCK").isNotNull() & col("DISTRICT").isNotNull())
            .withColumn("block_prefix", regexp_extract(col("BLOCK"), r"^(\d{3})", 1))
            .filter(col("block_prefix") != "")
            .groupBy("block_prefix")
            .agg(first("DISTRICT").alias("inferred_district"))
        )
        priority = offenders_with_prefix.join(
            broadcast(block_district_map), on="block_prefix", how="left"
        ).filter(col("VICTIM_MINOR") == "Y")
    else:
        priority = offenders_with_prefix.filter(col("VICTIM_MINOR") == "Y")

    return priority
