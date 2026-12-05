#!/usr/bin/env python3
"""Smoke tests for the three-agent fire intelligence system."""

from __future__ import annotations

import os
import sys

# Ensure repo root is importable
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from agents.agent_loop import FireIntelligenceAgentLoop  # noqa: E402
from agents.config import get_cohere_api_key  # noqa: E402


def main() -> int:
    print("Fire Intelligence Multi-Agent System - Test Suite")
    print("=" * 60)

    try:
        api_key = get_cohere_api_key()
    except RuntimeError as exc:
        print(f"FAIL: {exc}")
        return 1

    loop = FireIntelligenceAgentLoop(api_key)
    print("Agents wired: planner -> coordinator -> search")

    health = loop.search_agent.health()
    print(f"Kafka: {health.get('kafka')}")
    print(f"Elasticsearch: {health.get('elasticsearch')}")

    query = "List all EMERGENCY tier alerts from the past 24 hours"
    print(f"\nRunning query: {query}")
    result = loop.process_query_sync(query, "test")

    print(f"Intent: {result['planning_result']['intent']['type']}")
    print(f"Steps: {len(result['execution_result']['steps_completed'])}")
    print(f"Final response:\n{result['final_response'][:500]}")
    print("\nPASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
