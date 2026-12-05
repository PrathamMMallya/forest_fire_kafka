"""Shared configuration for the multi-agent system."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

_AGENTS_DIR = Path(__file__).resolve().parent
load_dotenv(_AGENTS_DIR / ".env", override=False)
load_dotenv(override=False)

# TCP ports are 1–65535. Requested 69420 is invalid; use 6942 instead.
DEFAULT_PORT = 6942
DEFAULT_MODEL = "command-r-plus-08-2024"
CURRENT_DATE = "December 9, 2026"
REFERENCE_NOW = datetime(2026, 12, 9, 23, 59, 59, 999000, tzinfo=timezone.utc)
DEFAULT_KAFKA = "localhost:9092"
DEFAULT_ES_URL = "http://localhost:9200"
ES_INDEX = "wildfire-alerts"

KAFKA_TOPICS = [
    "wildfire.raw",
    "wildfire.weather",
    "wildfire.features",
    "wildfire.predictions",
    "wildfire.alerts",
    "wildfire.dlq",
]

CITY_COORDS = {
    "delhi": (28.6139, 77.2090),
    "new delhi": (28.6139, 77.2090),
    "mumbai": (19.0760, 72.8777),
    "bombay": (19.0760, 72.8777),
    "bangalore": (12.9716, 77.5946),
    "bengaluru": (12.9716, 77.5946),
    "chennai": (13.0827, 80.2707),
    "kolkata": (22.5726, 88.3639),
    "hyderabad": (17.3850, 78.4867),
    "pune": (18.5204, 73.8567),
    "jaipur": (26.9124, 75.7873),
    "ahmedabad": (23.0225, 72.5714),
}


def get_cohere_api_key() -> str:
    key = os.getenv("COHERE_API_KEY", "").strip().strip('"').strip("'")
    if not key:
        raise RuntimeError(
            "COHERE_API_KEY not set. Put it in agents/.env or export it."
        )
    return key


def get_kafka_bootstrap() -> str:
    return os.getenv("KAFKA_BOOTSTRAP", DEFAULT_KAFKA)


def get_es_url() -> str:
    return os.getenv("ES_URL", DEFAULT_ES_URL).rstrip("/")


def get_port() -> int:
    raw = os.getenv("AGENTS_PORT") or os.getenv("PORT") or str(DEFAULT_PORT)
    port = int(raw)
    if not (1 <= port <= 65535):
        raise ValueError(f"Invalid port {port}; must be 1–65535")
    return port


def get_model() -> str:
    return os.getenv("COHERE_MODEL", DEFAULT_MODEL)
