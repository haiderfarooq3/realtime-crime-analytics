"""StructType schema for the Chicago Violence Reduction dataset.

Field order and names match the actual SODA API CSV header (38 columns)
exactly so positional binding aligns columns correctly when the CSV is read
with ``header=true`` and an explicit schema.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
)

VIOLENCE_SCHEMA = StructType([
    StructField("CASE_NUMBER", StringType(), True),
    StructField("DATE", StringType(), True),
    StructField("BLOCK", StringType(), True),
    StructField("VICTIMIZATION_PRIMARY", StringType(), True),
    StructField("INCIDENT_PRIMARY", StringType(), True),
    StructField("GUNSHOT_INJURY_I", StringType(), True),       # "YES"/"NO"; normalized in clean step
    StructField("UNIQUE_ID", StringType(), True),
    StructField("ZIP_CODE", StringType(), True),
    StructField("WARD", StringType(), True),
    StructField("COMMUNITY_AREA", StringType(), True),
    StructField("STREET_OUTREACH_ORGANIZATION", StringType(), True),
    StructField("AREA", StringType(), True),
    StructField("DISTRICT", StringType(), True),
    StructField("BEAT", StringType(), True),                   # Some values like "0623" — keep as string
    StructField("AGE", StringType(), True),                    # cast to int in clean
    StructField("SEX", StringType(), True),
    StructField("RACE", StringType(), True),
    StructField("VICTIMIZATION_FBI_CD", StringType(), True),
    StructField("INCIDENT_FBI_CD", StringType(), True),
    StructField("VICTIMIZATION_FBI_DESCR", StringType(), True),
    StructField("INCIDENT_FBI_DESCR", StringType(), True),
    StructField("VICTIMIZATION_IUCR_CD", StringType(), True),
    StructField("INCIDENT_IUCR_CD", StringType(), True),
    StructField("VICTIMIZATION_IUCR_SECONDARY", StringType(), True),
    StructField("INCIDENT_IUCR_SECONDARY", StringType(), True),
    StructField("HOMICIDE_VICTIM_FIRST_NAME", StringType(), True),
    StructField("HOMICIDE_VICTIM_MI", StringType(), True),
    StructField("HOMICIDE_VICTIM_LAST_NAME", StringType(), True),
    StructField("MONTH", StringType(), True),
    StructField("DAY_OF_WEEK", StringType(), True),
    StructField("HOUR", StringType(), True),
    StructField("LOCATION_DESCRIPTION", StringType(), True),
    StructField("STATE_HOUSE_DISTRICT", StringType(), True),
    StructField("STATE_SENATE_DISTRICT", StringType(), True),
    StructField("UPDATED", StringType(), True),
    StructField("LATITUDE", DoubleType(), True),
    StructField("LONGITUDE", DoubleType(), True),
    StructField("LOCATION", StringType(), True),
])
