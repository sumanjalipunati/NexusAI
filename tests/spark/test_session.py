def test_spark_version(spark):
    assert spark.version == "4.0.1"


def test_local_execution(spark):
    assert spark.sparkContext.master == "local[2]"


def test_session_timezone(spark):
    assert spark.conf.get(
        "spark.sql.session.timeZone"
    ) == "UTC"


def test_shuffle_partitions(spark):
    assert spark.conf.get(
        "spark.sql.shuffle.partitions"
    ) == "2"


def test_dataframe_execution(spark):
    dataframe = spark.range(100)

    assert dataframe.count() == 100
    assert dataframe.distinct().count() == 100
