import os
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "127.0.0.1:9092",
)

EQUIPMENT_TOPIC = os.getenv(
    "KAFKA_EQUIPMENT_TOPIC",
    "nexusai.equipment.events.v1",
)

DLQ_TOPIC = os.getenv(
    "KAFKA_DLQ_TOPIC",
    "nexusai.equipment.dlq.v1",
)

CONSUMER_GROUP_ID = os.getenv(
    "KAFKA_CONSUMER_GROUP_ID",
    "nexusai-equipment-ingestion-v1",
)

SOURCE_SYSTEM = "uci_ai4i_2020"

SCHEMA_VERSION = 1

EVENT_TYPE = "equipment.observation"

DEFAULT_SOURCE_FILE = (
    PROJECT_ROOT / "data" / "raw" / "ai4i2020.csv"
)
