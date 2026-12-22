from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
)


SOURCE_SYSTEM = "uci_ai4i_2020"


SOURCE_SCHEMA = StructType([
    StructField("UDI", IntegerType(), True),
    StructField("Product ID", StringType(), True),
    StructField("Type", StringType(), True),
    StructField("Air temperature [K]", DoubleType(), True),
    StructField("Process temperature [K]", DoubleType(), True),
    StructField("Rotational speed [rpm]", IntegerType(), True),
    StructField("Torque [Nm]", DoubleType(), True),
    StructField("Tool wear [min]", IntegerType(), True),
    StructField("Machine failure", IntegerType(), True),
    StructField("TWF", IntegerType(), True),
    StructField("HDF", IntegerType(), True),
    StructField("PWF", IntegerType(), True),
    StructField("OSF", IntegerType(), True),
    StructField("RNF", IntegerType(), True),
])


REQUIRED_COLUMNS = tuple(SOURCE_SCHEMA.fieldNames())


FAILURE_COLUMNS = (
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
)


ALLOWED_PRODUCT_TYPES = ("L", "M", "H")
