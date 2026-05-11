"""StructType schema for the Chicago Police Stations dataset (~22 rows, one per district)."""

from pyspark.sql.types import StructType, StructField, StringType, DoubleType

POLICE_STATIONS_SCHEMA = StructType([
    StructField("DISTRICT", StringType(), True),         # Cast to int after load; strip ".0" if present
    StructField("DISTRICT_NAME", StringType(), True),
    StructField("ADDRESS", StringType(), True),
    StructField("CITY", StringType(), True),
    StructField("STATE", StringType(), True),
    StructField("ZIP", StringType(), True),
    StructField("WEBSITE", StringType(), True),
    StructField("PHONE", StringType(), True),
    StructField("FAX", StringType(), True),
    StructField("TTY", StringType(), True),
    StructField("X_COORDINATE", DoubleType(), True),
    StructField("Y_COORDINATE", DoubleType(), True),
    StructField("LATITUDE", DoubleType(), True),
    StructField("LONGITUDE", DoubleType(), True),
    StructField("LOCATION", StringType(), True),
])
