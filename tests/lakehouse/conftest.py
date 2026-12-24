import pytest

from src.lakehouse.session import create_delta_session


@pytest.fixture(scope="session")
def delta_spark():
    session = create_delta_session(
        app_name="NexusAI-LakehouseTests",
        master="local[2]",
        driver_memory="512m",
        shuffle_partitions=2,
    )

    session.sparkContext.setLogLevel("ERROR")
    session.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        yield session
    finally:
        session.stop()
