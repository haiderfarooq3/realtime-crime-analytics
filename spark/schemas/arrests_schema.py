"""StructType schema for the Chicago Arrests dataset from the Open Data Portal."""

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

ARRESTS_SCHEMA = StructType([
    StructField("CB_NO", StringType(), True),            # Keep as string; some values have leading zeros
    StructField("CASE_NUMBER", StringType(), True),      # Join key with Crime data
    StructField("ARREST_DATE", StringType(), True),      # "MM/DD/YYYY" or "MM/DD/YYYY HH:MM:SS AM/PM"
    StructField("RACE", StringType(), True),
    StructField("CHARGE_1_STATUTE", StringType(), True),
    StructField("CHARGE_1_DESCRIPTION", StringType(), True),
    StructField("CHARGE_1_TYPE", StringType(), True),
    StructField("CHARGE_1_CLASS", StringType(), True),
    StructField("CHARGE_2_STATUTE", StringType(), True),
    StructField("CHARGE_2_DESCRIPTION", StringType(), True),
    StructField("CHARGE_2_TYPE", StringType(), True),
    StructField("CHARGE_2_CLASS", StringType(), True),
    StructField("CHARGE_3_STATUTE", StringType(), True),
    StructField("CHARGE_3_DESCRIPTION", StringType(), True),
    StructField("CHARGE_3_TYPE", StringType(), True),
    StructField("CHARGE_3_CLASS", StringType(), True),
    StructField("CHARGE_4_STATUTE", StringType(), True),
    StructField("CHARGE_4_DESCRIPTION", StringType(), True),
    StructField("CHARGE_4_TYPE", StringType(), True),
    StructField("CHARGE_4_CLASS", StringType(), True),
    # The SODA API also exposes pipe-delimited "consolidated" charge columns
    # that concatenate charges 1..4 into a single string.  Include them so the
    # 24-column CSV binds positionally without dropping data.
    StructField("CHARGES_STATUTE", StringType(), True),
    StructField("CHARGES_DESCRIPTION", StringType(), True),
    StructField("CHARGES_TYPE", StringType(), True),
    StructField("CHARGES_CLASS", StringType(), True),
])
