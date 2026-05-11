"""StructType schema for the Chicago Sex Offenders dataset.

Field order matches the actual SODA API CSV header (9 columns) so positional
binding is correct. There is no DISTRICT column in this dataset; district is
derived from BLOCK in the proximity analysis step.
"""

from pyspark.sql.types import StructType, StructField, StringType

SEX_OFFENDERS_SCHEMA = StructType([
    StructField("LAST", StringType(), True),
    StructField("FIRST", StringType(), True),
    StructField("BLOCK", StringType(), True),
    StructField("GENDER", StringType(), True),
    StructField("RACE", StringType(), True),
    StructField("BIRTH_DATE", StringType(), True),       # "MM/DD/YYYY" or ISO; parsed in clean step
    StructField("HEIGHT", StringType(), True),           # e.g. "506" → 5'06" → parsed to inches in clean
    StructField("WEIGHT", StringType(), True),           # numeric string; cast to int in clean
    StructField("VICTIM_MINOR", StringType(), True),     # "Y" / "N" / null
])
