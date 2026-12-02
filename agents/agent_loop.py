"""
Fire Intelligence Agent System — Flask API

Wires the three agents and exposes HTTP endpoints.
Default port is 6942 (69420 is outside the valid TCP range 1–65535).
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from flask import Flask, jsonify, request
from flask_cors import CORS

from .config import get_cohere_api_key, get_model, get_port
from .data_execution_agent import DataExecutionAgent
from .query_planning_agent import QueryPlanningAgent
from .search_agent import SearchAgent


class FireIntelligenceAgentLoop:
    """Bootstrap + Flask façade for the three-agent system."""

    def __init__(
        self,
        cohere_api_key: Optional[str] = None,
        model: Optional[str] = None,
    ):
        api_key = cohere_api_key or get_cohere_api_key()
        model = model or get_model()

        self.search_agent = SearchAgent(api_key, model)
        self.data_execution_agent = DataExecutionAgent(
            api_key, self.search_agent, model
        )
        self.query_planning_agent = QueryPlanningAgent(
            api_key,
            self.search_agent,
            self.data_execution_agent,
            model,
        )

        self.conversation_context: Dict[str, list] = {}
        self._start_time = time.time()

        self.app = Flask("fire_intelligence_agents")
        CORS(self.app)
        self._register_routes()

    def _register_routes(self) -> None:
        app = self.app

        @app.get("/")
        def root():
            return jsonify(
                {
                    "service": "Fire Intelligence Agent System",
                    "version": "2.0.0",
                    "status": "active",
                    "framework": "flask",
                    "agents": {
                        "main": "QueryPlanningAgent",
                        "coordinator": "DataExecutionAgent",
                        "search": "SearchAgent",
                    },
                    "endpoints": {
                        "POST /query": "Submit a natural-language fire intelligence query",
                        "GET /health": "Service + Kafka/ES health",
                        "GET /conversation/<id>/history": "Conversation history",
                        "DELETE /conversation/<id>": "Clear conversation",
                    },
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )

        @app.post("/query")
        def process_query():
            body = request.get_json(silent=True) or {}
            query = (body.get("query") or "").strip()
            conversation_id = body.get("conversation_id") or "default"

            if not query:
                return jsonify({"error": "Query is required"}), 400

            try:
                result = self.query_planning_agent.handle_query(query, conversation_id)
            except Exception as exc:
                return (
                    jsonify(
                        {
                            "error": "Agent pipeline failed",
                            "message": str(exc),
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                        }
                    ),
                    500,
                )

            history = self.conversation_context.setdefault(conversation_id, [])
            history.append({"timestamp": time.time(), "query": query, "type": "user"})
            history.append(
                {
                    "timestamp": time.time(),
                    "response": result.get("final_response"),
                    "type": "agent",
                }
            )

            # API contract: final_response is the user-facing answer
            return jsonify(result)

        @app.get("/conversation/<conversation_id>/history")
        def get_conversation_history(conversation_id: str):
            limit = request.args.get("limit", default=10, type=int)
            history = self.conversation_context.get(conversation_id, [])
            return jsonify(
                {
                    "conversation_id": conversation_id,
                    "history": history[-limit:],
                    "total_exchanges": len(history),
                }
            )

        @app.delete("/conversation/<conversation_id>")
        def clear_conversation(conversation_id: str):
            self.conversation_context.pop(conversation_id, None)
            return jsonify({"status": "cleared", "conversation_id": conversation_id})

        @app.get("/health")
        def health_check():
            search_health = self.search_agent.health()
            return jsonify(
                {
                    "status": "healthy",
                    "uptime_sec": time.time() - self._start_time,
                    "agents": {
                        "query_planning": "active",
                        "data_execution": "active",
                        "search": "active",
                    },
                    "dependencies": search_health,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )

    def process_query_sync(
        self, query: str, conversation_id: str = "default"
    ) -> Dict[str, Any]:
        """Programmatic (non-HTTP) entry point used by demos/tests."""
        return self.query_planning_agent.handle_query(query, conversation_id)

    def run(self, host: str = "0.0.0.0", port: Optional[int] = None, debug: bool = False):
        port = port or get_port()
        print(f"Starting Fire Intelligence Agent System on {host}:{port}")
        print("Agents: QueryPlanning (main) -> DataExecution (coordinator) -> Search")
        print("Endpoints:")
        print("  GET  /")
        print("  POST /query")
        print("  GET  /health")
        print("  GET  /conversation/<id>/history")
        print("  DELETE /conversation/<id>")
        self.app.run(host=host, port=port, debug=debug, threaded=True)


def create_app() -> Flask:
    """Flask app factory."""
    return FireIntelligenceAgentLoop().app


if __name__ == "__main__":
    loop = FireIntelligenceAgentLoop()
    loop.run()
