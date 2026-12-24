import json

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.lakehouse.streaming_validation import validate_message


ERROR_SCHEMA = T.StructType([
    T.StructField("rule_id", T.StringType(), False),
    T.StructField("field", T.StringType(), False),
    T.StructField("reason", T.StringType(), False),
])

RESULT_SCHEMA = T.StructType([
    T.StructField("is_valid", T.BooleanType(), False),
    T.StructField("event_json", T.StringType(), True),
    T.StructField(
        "validation_errors",
        T.ArrayType(ERROR_SCHEMA, False),
        False,
    ),
])


@F.udf(returnType=RESULT_SCHEMA)
def classify_message(key, value):
    event, errors = validate_message(key, value)

    return (
        event is not None and not errors,
        json.dumps(event, allow_nan=False)
        if event is not None else None,
        errors,
    )


def classify_bronze_records(dataframe):
    return (
        dataframe
        .withColumn(
            "validation",
            classify_message(
                F.col("kafka_key"),
                F.col("kafka_value"),
            ),
        )
        .select("*", "validation.*")
        .drop("validation")
    )
