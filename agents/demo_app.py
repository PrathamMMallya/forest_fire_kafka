#!/usr/bin/env python3
"""CLI demo for the Fire Intelligence Multi-Agent System."""

from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from agents.agent_loop import FireIntelligenceAgentLoop  # noqa: E402
from agents.config import get_cohere_api_key  # noqa: E402


def load_queries():
    path = os.path.join(os.path.dirname(__file__), "sample_queries.json")
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return [
                item.get("query", item) if isinstance(item, dict) else str(item)
                for item in data
            ]
        if isinstance(data, dict) and "query" in data:
            return [data["query"]]
    except FileNotFoundError:
        pass
    return [
        "List all EMERGENCY tier alerts from the past 24 hours",
        "Find all active fires within 50km of Mumbai",
        "What were the fire incidents in Delhi last week?",
    ]


def main() -> int:
    print("Fire Intelligence Multi-Agent System - Demo")
    print("=" * 60)
    try:
        loop = FireIntelligenceAgentLoop(get_cohere_api_key())
    except Exception as exc:
        print(f"Failed to initialize agents: {exc}")
        return 1

    for i, query in enumerate(load_queries(), 1):
        print(f"\n[{i}] {query}")
        result = loop.process_query_sync(query, f"demo_{i}")
        print(f"Intent: {result['planning_result']['intent']['type']}")
        print(f"Response:\n{result['final_response']}\n")
        print("-" * 60)

    print("Demo complete. Start API with: python -m agents.agent_loop")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
