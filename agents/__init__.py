"""
Multi-Agent System for ISRO MOSDAC Wildfire Monitor

1. QueryPlanningAgent  — main orchestrator (plan + final answer)
2. DataExecutionAgent  — coordinator (runs plan steps sequentially)
3. SearchAgent         — Kafka + Elasticsearch data interface
"""

from .data_execution_agent import DataExecutionAgent
from .query_planning_agent import QueryPlanningAgent
from .search_agent import SearchAgent

__all__ = [
    "QueryPlanningAgent",
    "DataExecutionAgent",
    "SearchAgent",
    "FireIntelligenceAgentLoop",
    "create_app",
]


def __getattr__(name: str):
    # Lazy import to avoid `python -m agents.agent_loop` RuntimeWarning
    if name in ("FireIntelligenceAgentLoop", "create_app"):
        from .agent_loop import FireIntelligenceAgentLoop, create_app

        return {
            "FireIntelligenceAgentLoop": FireIntelligenceAgentLoop,
            "create_app": create_app,
        }[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
