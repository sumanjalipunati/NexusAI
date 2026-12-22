import pytest

from src.spark_processing.session import create_spark_session


@pytest.fixture(scope="session")
def spark():
    session = create_spark_session(
        app_name="NexusAI-AutomatedTests",
        master="local[2]",
        driver_memory="512m",
        shuffle_partitions=2,
        ui_enabled=False,
    )

    session.sparkContext.setLogLevel("ERROR")
    session.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        yield session
    finally:
        session.stop()
