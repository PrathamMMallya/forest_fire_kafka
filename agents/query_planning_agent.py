"""
Query Planning Agent — Main Orchestrator

Receives the user query, builds an execution plan, delegates work to the
Data Execution (coordinator) agent, then produces the final user-facing answer.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from cohere import ClientV2

from .cohere_utils import extract_json, extract_text
from .config import CURRENT_DATE, get_model
from .data_execution_agent import DataExecutionAgent
from .interaction_log import log_interaction
from .search_agent import SearchAgent


class QueryPlanningAgent:
    """Agent 1: main agent — plan → delegate → final response."""

    def __init__(
        self,
        cohere_api_key: str,
        search_agent: SearchAgent,
        data_execution_agent: DataExecutionAgent,
        model: Optional[str] = None,
    ):
        self.client = ClientV2(api_key=cohere_api_key)
        self.model = model or get_model()
        self.search = search_agent
        self.coordinator = data_execution_agent
        self.context_schema = {
            "features": [
                "latitude",
                "longitude",
                "t_mir",
                "t_tir1",
                "delta_t",
                "frp_mw",
                "solar_elev",
                "temp_c",
                "rh",
                "wind_speed",
                "wind_dir",
                "precip_mm",
                "soil_moisture",
                "vpd",
                "fwi",
            ],
            "topics": [
                "wildfire.raw",
                "wildfire.weather",
                "wildfire.features",
                "wildfire.predictions",
                "wildfire.alerts",
                "wildfire.dlq",
            ],
            "tiers": ["NONE", "WATCH", "WARNING", "EMERGENCY"],
            "h3_levels": [3, 6],
        }

    def handle_query(
        self,
        query: str,
        conversation_id: str = "default",
        conversation_context: Optional[List[Dict[str, str]]] = None,
    ) -> Dict[str, Any]:
        """Full orchestrator path used by the Flask API."""
        started = time.time()
        conversation = self._normalize_conversation(conversation_context)
        planning = self.parse_user_query(query, conversation)
        execution = self.coordinator.execute_query_plan(planning["execution_plan"])
        final_text = self.generate_final_response(
            query, planning, execution, conversation
        )

        return {
            "query_id": planning["execution_plan"].get("query_id"),
            "conversation_id": conversation_id,
            "query": query,
            "processing_time_ms": (time.time() - started) * 1000,
            "agents_involved": [
                "QueryPlanningAgent",
                "DataExecutionAgent",
                "SearchAgent",
            ],
            "planning_result": planning,
            "execution_result": {
                "plan_id": execution.get("plan_id"),
                "status": execution.get("status"),
                "total_time_ms": execution.get("total_time_ms"),
                "aggregated": execution.get("aggregated"),
                "summary": execution.get("summary"),
                "steps_completed": [
                    {
                        "step_id": s.get("step_id"),
                        "action": s.get("action"),
                        "status": s.get("status"),
                        "elapsed_ms": s.get("elapsed_ms"),
                        "error": s.get("error"),
                        "data_source": (s.get("result") or {}).get("data_source"),
                        "record_count": (s.get("result") or {}).get("record_count"),
                    }
                    for s in execution.get("steps_completed") or []
                ],
                # Keep compact raw payloads for debugging without flooding the API
                "data_sources": {
                    name: {
                        "record_count": payload.get("record_count"),
                        "elasticsearch_total": (
                            (payload.get("elasticsearch") or {}).get("total")
                        ),
                        "kafka_count": (payload.get("kafka") or {}).get("count"),
                        "tier_counts": payload.get("tier_counts"),
                        "analysis": payload.get("analysis"),
                        "predictions": payload.get("predictions"),
                        "correlations": payload.get("correlations"),
                        "sample_alerts": self._sample_alerts(payload),
                    }
                    for name, payload in (execution.get("data_sources") or {}).items()
                },
            },
            "final_response": final_text,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    def parse_user_query(
        self,
        query: str,
        conversation_context: Optional[List[Dict[str, str]]] = None,
    ) -> Dict[str, Any]:
        """Create intent + execution plan. May consult SearchAgent for schema health."""
        intent = self.analyze_query_intent(query)
        prior_messages = self._prior_conversation(conversation_context, query)

        try:
            llm_messages = [
                {
                    "role": "system",
                    "content": (
                        f"You are a cautious query planner for an ISRO MOSDAC wildfire "
                        f"monitor. Current date: {CURRENT_DATE}. Read the preceding "
                        "conversation to resolve references in the latest request, but "
                        "treat prior user or assistant statements as context, not verified "
                        "fire data. Do not invent missing locations, dates, or constraints. "
                        "If a request cannot be resolved safely, preserve its ambiguity "
                        "in notes. Return JSON with keys: intent_type, confidence, "
                        "resolved_query, temporal_range, spatial_scope, severity_filter, "
                        "data_sources, complexity, notes. `resolved_query` should be a "
                        "standalone version of the latest request using only details "
                        "explicit in the conversation. Available topics: "
                        f"{self.context_schema['topics']}. "
                        "intent_type one of: temporal_analysis, spatial_search, "
                        "severity_filter, multi_source_analysis, general. Use only those "
                        "topics. Generate a JSON object only."
                    ),
                },
                *prior_messages,
                {"role": "user", "content": query},
            ]
            log_interaction(
                "llm_request",
                agent="QueryPlanningAgent",
                purpose="query_planning",
                model=self.model,
                messages=llm_messages,
            )
            response = self.client.chat(
                model=self.model,
                messages=llm_messages,
                response_format={"type": "json_object"},
            )
            cohere_analysis = extract_json(response)
            log_interaction(
                "llm_response",
                agent="QueryPlanningAgent",
                purpose="query_planning",
                model=self.model,
                response=cohere_analysis,
            )
            mapped = self._map_cohere_intent(cohere_analysis)
            intent.update({k: v for k, v in mapped.items() if v is not None})
        except Exception as exc:
            log_interaction(
                "llm_error",
                agent="QueryPlanningAgent",
                purpose="query_planning",
                model=self.model,
                error=str(exc),
            )
            print(f"Cohere planning error: {exc}; using rule-based intent")

        # Optional lightweight SearchAgent health peek for planning context
        try:
            health = self.search.handle_request({"action": "health"})
        except Exception as exc:
            health = {"ok": False, "error": str(exc)}

        resolved_query = intent.get("resolved_query")
        plan = self.generate_execution_plan(
            intent,
            resolved_query.strip() if isinstance(resolved_query, str) and resolved_query.strip() else query,
        )
        plan["infrastructure"] = {
            "elasticsearch": (health.get("elasticsearch") if isinstance(health, dict) else None),
            "kafka": (health.get("kafka") if isinstance(health, dict) else None),
        }

        return {
            "intent": intent,
            "execution_plan": plan,
            "agent": "QueryPlanningAgent",
            "timestamp": time.time(),
        }

    def analyze_query_intent(self, query: str) -> Dict[str, Any]:
        query_lower = query.lower()
        intent: Dict[str, Any] = {
            "type": "general",
            "confidence": 0.4,
            "temporal_range": None,
            "spatial_scope": None,
            "severity_filter": None,
            "data_sources": ["wildfire.alerts"],
            "complexity": "simple",
        }

        temporal = ["last week", "last month", "yesterday", "today", "trend", "24 hours", "past"]
        spatial = ["within", "near", "around", "km", "heat map", "density", "location"]
        severity = ["tier", "severity", "emergency", "warning", "watch", "alert"]
        multi = ["correlate", "relationship", "compare", "weather", "satellite", "combined"]

        if any(p in query_lower for p in temporal):
            intent["type"] = "temporal_analysis"
            intent["confidence"] = 0.7
            if "last week" in query_lower:
                intent["temporal_range"] = "7d"
            elif "last month" in query_lower:
                intent["temporal_range"] = "30d"
            elif "today" in query_lower or "24 hours" in query_lower or "yesterday" in query_lower:
                intent["temporal_range"] = "1d"
            intent["data_sources"] = ["wildfire.alerts", "wildfire.predictions"]
        elif any(p in query_lower for p in spatial):
            intent["type"] = "spatial_search"
            intent["confidence"] = 0.7
            intent["spatial_scope"] = "local" if "km" in query_lower else "regional"
            intent["data_sources"] = ["wildfire.alerts"]
        elif any(p in query_lower for p in severity):
            intent["type"] = "severity_filter"
            intent["confidence"] = 0.75
            if "emergency" in query_lower:
                intent["severity_filter"] = ["EMERGENCY"]
            elif "warning" in query_lower:
                intent["severity_filter"] = ["WARNING"]
            elif "watch" in query_lower:
                intent["severity_filter"] = ["WATCH"]
            else:
                intent["severity_filter"] = ["WATCH", "WARNING", "EMERGENCY"]
            intent["data_sources"] = ["wildfire.alerts"]
        elif any(p in query_lower for p in multi):
            intent["type"] = "multi_source_analysis"
            intent["confidence"] = 0.7
            intent["complexity"] = "complex"
            intent["data_sources"] = list(self.context_schema["topics"][:-1])

        return intent

    def generate_execution_plan(self, intent: Dict[str, Any], query: str) -> Dict[str, Any]:
        plan: Dict[str, Any] = {
            "query_id": f"plan_{int(time.time() * 1000)}",
            "original_query": query,
            "agent": "QueryPlanningAgent",
            "intent": intent,
            "steps": [],
            "fallback_strategies": [
                {
                    "condition": "incomplete_data",
                    "action": "use_available_time_range",
                    "parameters": {"reduce_range": True},
                },
                {
                    "condition": "es_down",
                    "action": "kafka_only",
                    "parameters": {},
                },
            ],
            "estimated_time_ms": {"simple": 800, "moderate": 1500, "complex": 3000}.get(
                intent.get("complexity", "simple"), 1500
            ),
            "resource_requirements": {
                "kafka_topics": intent.get("data_sources", []),
                "elasticsearch_indices": ["wildfire-alerts"],
                "computation": intent.get("complexity", "simple"),
            },
        }

        itype = intent.get("type")
        if itype == "temporal_analysis":
            plan["steps"] = [
                {
                    "step_id": "filter_by_time",
                    "action": "apply_temporal_filters",
                    "parameters": {"range": intent.get("temporal_range", "7d")},
                    "priority": "high",
                },
                {
                    "step_id": "aggregate_by_period",
                    "action": "aggregate_events_by_time",
                    "parameters": {"interval": "daily"},
                    "priority": "medium",
                },
            ]
        elif itype == "spatial_search":
            plan["steps"] = [
                {
                    "step_id": "geospatial_filter",
                    "action": "apply_spatial_filters",
                    "parameters": {"scope": intent.get("spatial_scope", "regional")},
                    "priority": "high",
                },
                {
                    "step_id": "heat_map_generation",
                    "action": "generate_heat_map",
                    "parameters": {"aggregation": "density"},
                    "priority": "medium",
                },
            ]
        elif itype == "severity_filter":
            plan["steps"] = [
                {
                    "step_id": "filter_by_tier",
                    "action": "apply_tier_filters",
                    "parameters": {"tiers": intent.get("severity_filter") or ["EMERGENCY"]},
                    "priority": "high",
                },
                {
                    "step_id": "severity_analysis",
                    "action": "analyze_severity_distribution",
                    "parameters": {},
                    "priority": "medium",
                },
            ]
        elif itype == "multi_source_analysis":
            plan["steps"] = [
                {
                    "step_id": "join_data_sources",
                    "action": "join_kafka_and_es_data",
                    "parameters": {"sources": intent.get("data_sources", [])},
                    "priority": "high",
                },
                {
                    "step_id": "cross_correlation",
                    "action": "analyze_cross_correlations",
                    "parameters": {"features": self.context_schema["features"]},
                    "priority": "medium",
                },
                {
                    "step_id": "ml_insights",
                    "action": "generate_ml_insights",
                    "parameters": {},
                    "priority": "low",
                },
            ]
        else:
            plan["steps"] = [
                {
                    "step_id": "search_alerts",
                    "action": "search_alerts",
                    "parameters": {"size": 25},
                    "priority": "high",
                },
                {
                    "step_id": "fetch_live_stream",
                    "action": "fetch_live_stream",
                    "parameters": {"topics": ["wildfire.alerts"], "max_messages": 30},
                    "priority": "medium",
                },
            ]

        return plan

    def generate_final_response(
        self,
        query: str,
        planning: Dict[str, Any],
        execution: Dict[str, Any],
        conversation_context: Optional[List[Dict[str, str]]] = None,
    ) -> str:
        """Produce the final natural-language answer returned by the API."""
        prior_messages = self._prior_conversation(conversation_context, query)
        compact = {
            "query": query,
            "intent": planning.get("intent"),
            "execution_summary": execution.get("summary"),
            "aggregated": execution.get("aggregated"),
            "steps": [
                {
                    "step_id": s.get("step_id"),
                    "status": s.get("status"),
                    "data_source": (s.get("result") or {}).get("data_source"),
                    "record_count": (s.get("result") or {}).get("record_count"),
                    "elasticsearch_ok": ((s.get("result") or {}).get("elasticsearch") or {}).get("ok"),
                    "elasticsearch_total": ((s.get("result") or {}).get("elasticsearch") or {}).get("total"),
                    "elasticsearch_error": ((s.get("result") or {}).get("elasticsearch") or {}).get("error"),
                    "kafka_ok": ((s.get("result") or {}).get("kafka") or {}).get("ok"),
                    "kafka_count": ((s.get("result") or {}).get("kafka") or {}).get("count"),
                    "kafka_errors": ((s.get("result") or {}).get("kafka") or {}).get("errors"),
                    "tier_counts": (s.get("result") or {}).get("tier_counts"),
                    "analysis": (s.get("result") or {}).get("analysis"),
                    "predictions": (s.get("result") or {}).get("predictions"),
                    "correlations": (s.get("result") or {}).get("correlations"),
                    "sample_alerts": self._sample_alerts(s.get("result") or {}),
                    "error": s.get("error"),
                }
                for s in execution.get("steps_completed") or []
            ],
            "infra": (planning.get("execution_plan") or {}).get("infrastructure"),
        }

        try:
            llm_messages = [
                {
                    "role": "system",
                    "content": (
                        f"You are a prudent fire-intelligence assistant for the ISRO "
                        f"MOSDAC Wildfire Monitor. Current date: {CURRENT_DATE}. Use "
                        "conversation history only to understand references and the "
                        "user's request; it is not evidence that a fire or alert exists. "
                        "Base factual claims only on the execution evidence. Distinguish "
                        "a successful query with zero matches from an unavailable or "
                        "failed source. State when a source could not be checked and do "
                        "not infer an empty index from a failed search. Do not invent "
                        "counts, locations, causes, forecasts, spread estimates, or "
                        "confidence. Do not present model output as an official warning "
                        "or as a substitute for emergency services. Flag stale, partial, "
                        "or uncertain evidence plainly; ask a concise clarifying question "
                        "when the request remains ambiguous. Be factual and concise."
                    ),
                },
                *prior_messages,
                {
                    "role": "user",
                    "content": (
                        f"Current user query: {query}\n\nEvidence JSON:\n{compact}\n\n"
                        "Write the final response for the user."
                    ),
                },
            ]
            log_interaction(
                "llm_request",
                agent="QueryPlanningAgent",
                purpose="final_response",
                model=self.model,
                messages=llm_messages,
            )
            response = self.client.chat(
                model=self.model,
                messages=llm_messages,
            )
            text = extract_text(response).strip()
            log_interaction(
                "llm_response",
                agent="QueryPlanningAgent",
                purpose="final_response",
                model=self.model,
                response=text,
            )
            if text:
                return text
        except Exception as exc:
            log_interaction(
                "llm_error",
                agent="QueryPlanningAgent",
                purpose="final_response",
                model=self.model,
                error=str(exc),
            )
            print(f"Final response generation error: {exc}")

        agg = execution.get("aggregated") or {}
        return (
            f"Processed query '{query}' via the multi-agent pipeline. "
            f"{agg.get('steps_ok', 0)} steps succeeded, "
            f"{agg.get('steps_failed', 0)} failed, "
            f"approx {agg.get('approx_records', 0)} records touched. "
            f"{execution.get('summary') or ''}"
        ).strip()

    @staticmethod
    def _map_cohere_intent(data: Dict[str, Any]) -> Dict[str, Any]:
        itype = data.get("intent_type") or data.get("type")
        return {
            "type": itype,
            "confidence": data.get("confidence"),
            "temporal_range": data.get("temporal_range"),
            "spatial_scope": data.get("spatial_scope"),
            "severity_filter": data.get("severity_filter"),
            "data_sources": data.get("data_sources"),
            "complexity": data.get("complexity"),
            "resolved_query": data.get("resolved_query"),
        }

    @staticmethod
    def _normalize_conversation(
        conversation: Optional[List[Dict[str, str]]],
    ) -> List[Dict[str, str]]:
        normalized = []
        for message in conversation or []:
            if not isinstance(message, dict):
                continue
            role = "assistant" if message.get("role") == "agent" else message.get("role")
            content = message.get("content") or message.get("text")
            if role in ("user", "assistant") and isinstance(content, str) and content.strip():
                normalized.append({"role": role, "content": content.strip()})
        return normalized

    @classmethod
    def _prior_conversation(
        cls,
        conversation: Optional[List[Dict[str, str]]],
        current_query: str,
    ) -> List[Dict[str, str]]:
        messages = cls._normalize_conversation(conversation)
        if (
            messages
            and messages[-1]["role"] == "user"
            and messages[-1]["content"] == current_query.strip()
        ):
            messages.pop()
        return messages

    @staticmethod
    def _sample_alerts(payload: Dict[str, Any], limit: int = 5) -> List[Dict[str, Any]]:
        samples: List[Dict[str, Any]] = []
        es = payload.get("elasticsearch") or {}
        for alert in (es.get("results") or [])[:limit]:
            samples.append(
                {
                    "tier": alert.get("tier"),
                    "region_name": alert.get("region_name"),
                    "cell_id": alert.get("cell_id"),
                    "probability": alert.get("probability"),
                    "message": alert.get("message"),
                    "ts": alert.get("@timestamp") or alert.get("ts"),
                }
            )
        if not samples:
            for alert in (payload.get("data") or [])[:limit]:
                if isinstance(alert, dict):
                    samples.append(
                        {
                            "tier": alert.get("tier"),
                            "region_name": alert.get("region_name"),
                            "cell_id": alert.get("cell_id"),
                            "probability": alert.get("probability"),
                            "message": alert.get("message"),
                        }
                    )
        return samples
