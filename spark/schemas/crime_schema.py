"""StructType schema for the Chicago Crimes 2001-Present dataset from the Open Data Portal."""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, DoubleType,
)

CRIME_SCHEMA = StructType([
    StructField("ID", IntegerType(), True),
    StructField("CASE_NUMBER", StringType(), True),
    StructField("DATE", StringType(), True),             # "MM/DD/YYYY HH:MM:SS AM/PM" -- parse in clean step
    StructField("BLOCK", StringType(), True),
    StructField("IUCR", StringType(), True),
    StructField("PRIMARY_TYPE", StringType(), True),
    StructField("DESCRIPTION", StringType(), True),
    StructField("LOCATION_DESCRIPTION", StringType(), True),
    StructField("ARREST", BooleanType(), True),
    StructField("DOMESTIC", BooleanType(), True),
    StructField("BEAT", IntegerType(), True),
    StructField("DISTRICT", StringType(), True),         # Read as string; strip ".0" then cast to int after cleaning
    StructField("WARD", StringType(), True),             # Same float issue as DISTRICT
    StructField("COMMUNITY_AREA", StringType(), True),   # Same float issue
    StructField("FBI_CODE", StringType(), True),
    StructField("X_COORDINATE", DoubleType(), True),
    StructField("Y_COORDINATE", DoubleType(), True),
    StructField("YEAR", IntegerType(), True),
    StructField("UPDATED_ON", StringType(), True),
    StructField("LATITUDE", DoubleType(), True),
    StructField("LONGITUDE", DoubleType(), True),
    StructField("LOCATION", StringType(), True),         # Stringified "(lat, lon)" -- ignored downstream
])
