from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    BooleanType,
)

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("schema_version", IntegerType(), True),
    StructField("event_time_utc", StringType(), True),
    StructField("produced_at_utc", StringType(), True),
    StructField("simulation_run_id", StringType(), True),
    StructField("is_simulated", BooleanType(), True),
    StructField("source_system", StringType(), True),
    StructField("source_observation_id", IntegerType(), True),
    StructField("equipment_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("product_type", StringType(), True),
    StructField("air_temperature_k", DoubleType(), True),
    StructField("process_temperature_k", DoubleType(), True),
    StructField("rotational_speed_rpm", IntegerType(), True),
    StructField("torque_nm", DoubleType(), True),
    StructField("tool_wear_min", IntegerType(), True),
    StructField("machine_failure", BooleanType(), True),
    StructField("tool_wear_failure", BooleanType(), True),
    StructField("heat_dissipation_failure", BooleanType(), True),
    StructField("power_failure", BooleanType(), True),
    StructField("overstrain_failure", BooleanType(), True),
    StructField("random_failure", BooleanType(), True),
])

EVENT_COLUMNS = tuple(EVENT_SCHEMA.fieldNames())
