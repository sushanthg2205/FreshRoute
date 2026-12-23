"""Centralized FreshRoute project configuration."""

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

PROJECT_NAME = os.getenv("PROJECT_NAME", "FreshRoute")
ENVIRONMENT = os.getenv("ENVIRONMENT", "local")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")

DATA_ROOT = PROJECT_ROOT / os.getenv("DATA_ROOT", "data")

RAW_DATA_DIR = PROJECT_ROOT / os.getenv("RAW_DATA_DIR", "data/raw")
BRONZE_DATA_DIR = PROJECT_ROOT / os.getenv("BRONZE_DATA_DIR", "data/bronze")
SILVER_DATA_DIR = PROJECT_ROOT / os.getenv("SILVER_DATA_DIR", "data/silver")
GOLD_DATA_DIR = PROJECT_ROOT / os.getenv("GOLD_DATA_DIR", "data/gold")

CHECKPOINT_DIR = PROJECT_ROOT / "data/checkpoints"
QUARANTINE_DIR = PROJECT_ROOT / "data/quarantine"
LOG_DIR = PROJECT_ROOT / "logs"

RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))

CUSTOMER_COUNT = int(os.getenv("CUSTOMER_COUNT", "10000"))
STORE_COUNT = int(os.getenv("STORE_COUNT", "100"))
PRODUCT_COUNT = int(os.getenv("PRODUCT_COUNT", "5000"))
DELIVERY_PARTNER_COUNT = int(os.getenv("DELIVERY_PARTNER_COUNT", "1000"))
ORDER_COUNT = int(os.getenv("ORDER_COUNT", "50000"))

for directory in (
    RAW_DATA_DIR,
    BRONZE_DATA_DIR,
    SILVER_DATA_DIR,
    GOLD_DATA_DIR,
    CHECKPOINT_DIR,
    QUARANTINE_DIR,
    LOG_DIR,
):
    directory.mkdir(parents=True, exist_ok=True)
