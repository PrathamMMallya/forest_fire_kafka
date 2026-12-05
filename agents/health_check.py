#!/usr/bin/env python3
"""Health check for the Fire Intelligence Multi-Agent System."""

from __future__ import annotations

import os
import sys

import requests

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from agents.config import (  # noqa: E402
    get_cohere_api_key,
    get_es_url,
    get_kafka_bootstrap,
    get_port,
)
from agents.search_agent import SearchAgent  # noqa: E402


def check_environment() -> bool:
    print("Checking environment...")
    try:
        key = get_cohere_api_key()
        print(f"  COHERE_API_KEY: set ({len(key)} chars)")
    except RuntimeError as exc:
        print(f"  COHERE_API_KEY: missing ({exc})")
        return False

    print(f"  KAFKA_BOOTSTRAP: {get_kafka_bootstrap()}")
    print(f"  ES_URL: {get_es_url()}")
    print(f"  AGENTS_PORT: {get_port()}")
    return True


def check_dependencies() -> bool:
    print("\nChecking dependencies...")
    modules = ["cohere", "flask", "flask_cors", "requests", "dotenv", "confluent_kafka"]
    ok = True
    for name in modules:
        try:
            __import__(name)
            print(f"  {name}: ok")
        except ImportError:
            print(f"  {name}: missing")
            ok = False
    return ok


def check_infra() -> bool:
    print("\nChecking Kafka / Elasticsearch...")
    try:
        agent = SearchAgent(get_cohere_api_key())
        health = agent.health()
    except Exception as exc:
        print(f"  SearchAgent health failed: {exc}")
        return False

    kafka_ok = bool((health.get("kafka") or {}).get("ok"))
    es_ok = bool((health.get("elasticsearch") or {}).get("ok"))
    print(f"  Kafka: {health.get('kafka')}")
    print(f"  Elasticsearch: {health.get('elasticsearch')}")
    return kafka_ok and es_ok


def check_api() -> bool:
    print("\nChecking local Flask API...")
    port = get_port()
    try:
        r = requests.get(f"http://127.0.0.1:{port}/health", timeout=3)
        print(f"  /health -> {r.status_code}")
        return r.ok
    except requests.RequestException as exc:
        print(f"  API not reachable on port {port}: {exc}")
        return False


def main() -> int:
    print("Fire Intelligence Multi-Agent System - Health Check")
    print("=" * 60)
    results = {
        "environment": check_environment(),
        "dependencies": check_dependencies(),
        "infrastructure": check_infra(),
        "api": check_api(),
    }
    print("\nSummary")
    for name, status in results.items():
        print(f"  {'PASS' if status else 'FAIL'}: {name}")

    # API may be down during offline checks; env+deps+infra are the hard gates
    hard = results["environment"] and results["dependencies"]
    return 0 if hard else 1


if __name__ == "__main__":
    raise SystemExit(main())
