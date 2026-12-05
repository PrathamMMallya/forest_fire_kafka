"""
Data Execution Agent — Coordinator

Takes an execution plan from the Query Planning agent and runs each step
sequentially. All Kafka/Elasticsearch I/O goes through the Search Agent.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .config import REFERENCE_NOW, get_model
from .interaction_log import log_interaction
from .search_agent import SearchAgent


class DataExecutionAgent:
    """Agent 2: coordinator that walks the plan step-by-step."""

    def __init__(
        self,
        cohere_api_key: str,
        search_agent: SearchAgent,
        model: Optional[str] = None,
    ):
        self.api_key = cohere_api_key
        self.model = model or get_model()
        self.search = search_agent

    def execute_query_plan(self, plan: Dict[str, Any]) -> Dict[str, Any]:
        """Execute plan steps one by one (no parallel gather)."""
        started = time.time()
        result: Dict[str, Any] = {
            "plan_id": plan.get("query_id"),
            "agent": "DataExecutionAgent",
            "original_query": plan.get("original_query"),
            "status": "running",
            "steps_completed": [],
            "data_sources": {},
            "aggregated": {},
        }

        steps: List[Dict[str, Any]] = list(plan.get("steps") or [])
        context: Dict[str, Any] = {"previous": []}
        log_interaction(
            "execution_plan_received",
            agent="DataExecutionAgent",
            plan_id=plan.get("query_id"),
            original_query=plan.get("original_query"),
            plan=plan,
        )

        for step in steps:
            step_started = time.time()
            step_id = step.get("step_id", "unknown")
            log_interaction(
                "execution_step_started",
                agent="DataExecutionAgent",
                plan_id=plan.get("query_id"),
                step_id=step_id,
                step=step,
            )
            try:
                step_result = self._execute_step(step, plan, context)
                entry = {
                    "step_id": step_id,
                    "action": step.get("action"),
                    "status": "completed",
                    "elapsed_ms": (time.time() - step_started) * 1000,
                    "result": step_result,
                }
                result["steps_completed"].append(entry)
                context["previous"].append(entry)
                source = step_result.get("data_source")
                if source:
                    result["data_sources"][source] = step_result
                log_interaction(
                    "execution_step_result",
                    agent="DataExecutionAgent",
                    plan_id=plan.get("query_id"),
                    step_id=step_id,
                    status="completed",
                    result=step_result,
                )
            except Exception as exc:
                result["steps_completed"].append(
                    {
                        "step_id": step_id,
                        "action": step.get("action"),
                        "status": "failed",
                        "elapsed_ms": (time.time() - step_started) * 1000,
                        "error": str(exc),
                    }
                )
                log_interaction(
                    "execution_step_result",
                    agent="DataExecutionAgent",
                    plan_id=plan.get("query_id"),
                    step_id=step_id,
                    status="failed",
                    error=str(exc),
                )

        result["aggregated"] = self._aggregate(result["steps_completed"])
        completed = result["aggregated"]["steps_ok"]
        failed = result["aggregated"]["steps_failed"]
        result["status"] = (
            "completed" if failed == 0 else "failed" if completed == 0 else "partial"
        )
        result["total_time_ms"] = (time.time() - started) * 1000
        result["summary"] = self._summarize(result, plan)
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        return result

    def _execute_step(
        self,
        step: Dict[str, Any],
        plan: Dict[str, Any],
        context: Dict[str, Any],
    ) -> Dict[str, Any]:
        action = step.get("action") or step.get("step_id") or ""
        params = dict(step.get("parameters") or {})
        intent = plan.get("intent") or {}

        # Merge intent hints into params when missing
        if intent.get("severity_filter") and "tiers" not in params:
            params["tiers"] = intent["severity_filter"]
        if intent.get("temporal_range") and "range" not in params:
            params["range"] = intent["temporal_range"]

        handlers = {
            "apply_temporal_filters": self._temporal,
            "aggregate_events_by_time": self._aggregate_temporal,
            "apply_spatial_filters": self._spatial,
            "generate_heat_map": self._heat_map,
            "apply_tier_filters": self._tier_filter,
            "analyze_severity_distribution": self._severity_analysis,
            "join_kafka_and_es_data": self._join_sources,
            "analyze_cross_correlations": self._correlations,
            "generate_ml_insights": self._ml_insights,
            "search_alerts": self._search_alerts,
            "fetch_live_stream": self._fetch_live,
        }
        handler = handlers.get(action)
        if handler is None:
            # Generic search fallback for unknown steps
            return self._search_alerts(params, plan)
        return handler(params, plan, context)

    # --------------------------------------------------------------- step impl

    def _temporal(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        es_params = self._time_params(params)
        es = self.search.handle_request({"action": "es_search", "parameters": es_params})
        kafka = self.search.handle_request(
            {
                "action": "kafka_fetch",
                "parameters": {
                    "topics": ["wildfire.alerts", "wildfire.predictions"],
                    "max_messages": 40,
                    "timeout_sec": 1.5,
                },
            }
        )
        return {
            "data_source": "temporal_filtered",
            "time_range": params.get("range"),
            "elasticsearch": es,
            "kafka": kafka,
            "record_count": (es.get("total") or 0) + (kafka.get("count") or 0),
        }

    def _aggregate_temporal(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        # Prefer data already fetched in a prior step; else query ES again.
        prior = self._find_prior_source(context, "temporal_filtered")
        alerts = []
        if prior:
            alerts = list((prior.get("elasticsearch") or {}).get("results") or [])
        else:
            es = self.search.handle_request(
                {
                    "action": "es_search",
                    "parameters": {**self._time_params(params), "size": 100},
                }
            )
            alerts = es.get("results") or []

        buckets: Dict[str, int] = {}
        for alert in alerts:
            ts = alert.get("@timestamp") or alert.get("ts") or alert.get("event_ts")
            day = self._to_day(ts)
            if day:
                buckets[day] = buckets.get(day, 0) + 1

        records = [{"date": d, "count": c} for d, c in sorted(buckets.items())]
        return {
            "data_source": "temporal_aggregates",
            "aggregation": params.get("interval", "daily"),
            "records": records,
            "total_events": sum(buckets.values()),
        }

    def _spatial(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        # The user's full question is not alert text. SearchAgent derives
        # structured geo filters from it; matching the whole question against
        # `message` produces false empty results.
        es_params: Dict[str, Any] = {"size": 50}
        if params.get("geo_distance"):
            es_params["geo_distance"] = params["geo_distance"]
        # Let SearchAgent parse city/radius from the original query
        nl = self.search.natural_language_search(plan.get("original_query") or "", es_params)
        return {
            "data_source": "spatial_filtered",
            "scope": params.get("scope", "regional"),
            "elasticsearch": nl.get("elasticsearch"),
            "kafka": nl.get("kafka"),
            "filters": nl.get("filters"),
            "record_count": (nl.get("elasticsearch") or {}).get("total", 0),
        }

    def _heat_map(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        prior = self._find_prior_source(context, "spatial_filtered")
        results = []
        if prior:
            results = list((prior.get("elasticsearch") or {}).get("results") or [])
        else:
            es = self.search.handle_request(
                {"action": "es_search", "parameters": {"size": 100}}
            )
            results = es.get("results") or []

        density: Dict[str, Dict[str, Any]] = {}
        for alert in results:
            cell = alert.get("cell_id") or alert.get("region_id") or "unknown"
            loc = alert.get("location") or {}
            entry = density.setdefault(
                cell,
                {
                    "density": 0,
                    "alerts": 0,
                    "lat": loc.get("lat"),
                    "lon": loc.get("lon"),
                },
            )
            entry["alerts"] += 1
            entry["density"] += 1

        return {
            "data_source": "heat_map",
            "resolution": "H3",
            "cell_count": len(density),
            "max_density": max((d["density"] for d in density.values()), default=0),
            "data": density,
        }

    def _tier_filter(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        tiers = params.get("tiers") or ["EMERGENCY", "WARNING", "WATCH"]
        es = self.search.handle_request(
            {
                "action": "es_search",
                "parameters": {
                    "tiers": tiers,
                    "size": 100,
                    **self._time_params(params),
                },
            }
        )
        kafka = self.search.handle_request(
            {
                "action": "kafka_fetch",
                "parameters": {
                    "topics": ["wildfire.alerts"],
                    "max_messages": 40,
                    "timeout_sec": 1.5,
                },
            }
        )
        results = es.get("results") or []
        tier_counts: Dict[str, int] = {}
        for alert in results:
            tier = alert.get("tier", "NONE")
            tier_counts[tier] = tier_counts.get(tier, 0) + 1

        # Also count live kafka alerts matching tiers
        live_matched = []
        for msg in kafka.get("messages") or []:
            value = msg.get("value") or {}
            if isinstance(value, dict) and value.get("tier") in tiers:
                live_matched.append(value)
                tier = value.get("tier", "NONE")
                tier_counts[tier] = tier_counts.get(tier, 0) + 1

        return {
            "data_source": "tier_filtered",
            "tiers_requested": tiers,
            "tier_counts": tier_counts,
            "record_count": len(results) + len(live_matched),
            "elasticsearch": es,
            "kafka_matched": live_matched[:50],
            "data": results[:100],
        }

    def _severity_analysis(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        prior = self._find_prior_source(context, "tier_filtered")
        if not prior:
            prior = self._tier_filter({"tiers": ["WATCH", "WARNING", "EMERGENCY"]}, plan, context)

        tier_counts = prior.get("tier_counts") or {}
        total = sum(tier_counts.values()) or 1
        trends = {
            tier: {
                "count": count,
                "percentage": round(count / total * 100, 1),
            }
            for tier, count in tier_counts.items()
        }
        return {
            "data_source": "severity_analysis",
            "analysis": {
                "total_events": prior.get("record_count", 0),
                "tier_distribution": tier_counts,
                "severity_trends": trends,
            },
        }

    def _join_sources(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        sources = params.get("sources") or [
            "wildfire.raw",
            "wildfire.weather",
            "wildfire.alerts",
        ]
        kafka = self.search.handle_request(
            {
                "action": "kafka_fetch",
                "parameters": {
                    "topics": sources,
                    "max_messages": 60,
                    "timeout_sec": 2.0,
                },
            }
        )
        es = self.search.handle_request(
            {"action": "es_search", "parameters": {"size": 50}}
        )
        by_topic: Dict[str, List[Any]] = {}
        for msg in kafka.get("messages") or []:
            by_topic.setdefault(msg.get("topic", "unknown"), []).append(msg.get("value"))

        return {
            "data_source": "multi_source_joined",
            "join_type": "stream_table",
            "kafka_topics_used": sources,
            "es_index": "wildfire-alerts",
            "kafka_by_topic": {k: len(v) for k, v in by_topic.items()},
            "elasticsearch_total": es.get("total", 0),
            "sample": {
                "kafka": {k: v[:5] for k, v in by_topic.items()},
                "elasticsearch": (es.get("results") or [])[:10],
            },
            "record_count": (kafka.get("count") or 0) + (es.get("total") or 0),
        }

    def _correlations(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        weather = self.search.handle_request(
            {
                "action": "kafka_fetch",
                "parameters": {
                    "topics": ["wildfire.weather", "wildfire.features"],
                    "max_messages": 40,
                    "timeout_sec": 1.5,
                },
            }
        )
        alerts = self.search.handle_request(
            {"action": "es_search", "parameters": {"size": 40}}
        )
        correlations = self._compute_simple_correlations(
            weather.get("messages") or [], alerts.get("results") or []
        )
        return {
            "data_source": "correlation_analysis",
            "correlations": correlations,
            "weather_samples": weather.get("count", 0),
            "alert_samples": alerts.get("total", 0),
            "features_analyzed": params.get("features") or [],
        }

    def _ml_insights(
        self, params: Dict[str, Any], plan: Dict[str, Any], context: Dict[str, Any]
    ) -> Dict[str, Any]:
        preds = self.search.handle_request(
            {
                "action": "kafka_fetch",
                "parameters": {
                    "topics": ["wildfire.predictions", "wildfire.alerts"],
                    "max_messages": 50,
                    "timeout_sec": 1.5,
                },
            }
        )
        tier_counts: Dict[str, int] = {}
        probs: List[float] = []
        for msg in preds.get("messages") or []:
            value = msg.get("value") or {}
            if not isinstance(value, dict):
                continue
            tier = value.get("tier")
            if tier:
                tier_counts[tier] = tier_counts.get(tier, 0) + 1
            prob = value.get("probability")
            if isinstance(prob, (int, float)):
                probs.append(float(prob))

        return {
            "data_source": "ml_insights",
            "predictions": {
                "live_messages": preds.get("count", 0),
                "tier_counts": tier_counts,
                "avg_probability": round(sum(probs) / len(probs), 3) if probs else None,
                "max_probability": max(probs) if probs else None,
            },
            "kafka": {"ok": preds.get("ok"), "errors": preds.get("errors")},
        }

    def _search_alerts(
        self,
        params: Dict[str, Any],
        plan: Dict[str, Any],
        context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        nl = self.search.natural_language_search(
            plan.get("original_query") or params.get("q") or "",
            params,
        )
        return {
            "data_source": "alert_search",
            "elasticsearch": nl.get("elasticsearch"),
            "kafka": nl.get("kafka"),
            "filters": nl.get("filters"),
            "record_count": (nl.get("elasticsearch") or {}).get("total", 0),
        }

    def _fetch_live(
        self,
        params: Dict[str, Any],
        plan: Dict[str, Any],
        context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        topics = params.get("topics") or ["wildfire.alerts"]
        kafka = self.search.handle_request(
            {
                "action": "kafka_fetch",
                "parameters": {
                    "topics": topics,
                    "max_messages": params.get("max_messages", 40),
                    "timeout_sec": params.get("timeout_sec", 1.5),
                },
            }
        )
        return {
            "data_source": "live_stream",
            "kafka": kafka,
            "record_count": kafka.get("count", 0),
        }

    # ---------------------------------------------------------------- helpers

    def _time_params(self, params: Dict[str, Any]) -> Dict[str, Any]:
        out: Dict[str, Any] = {"size": params.get("size", 50)}
        if params.get("tiers"):
            out["tiers"] = params["tiers"]
        rng = params.get("range")
        now_ms = int(REFERENCE_NOW.timestamp() * 1000)
        mapping = {"1d": 1, "7d": 7, "30d": 30, "24h": 1}
        if rng in mapping:
            days = mapping[rng]
            out["time_range"] = {"gte": now_ms - days * 86400 * 1000, "lte": now_ms}
        if params.get("time_range"):
            out["time_range"] = params["time_range"]
        return out

    @staticmethod
    def _find_prior_source(
        context: Dict[str, Any], data_source: str
    ) -> Optional[Dict[str, Any]]:
        for entry in reversed(context.get("previous") or []):
            result = entry.get("result") or {}
            if result.get("data_source") == data_source:
                return result
        return None

    @staticmethod
    def _to_day(ts: Any) -> Optional[str]:
        if ts is None:
            return None
        try:
            if isinstance(ts, (int, float)):
                # ms or s
                value = float(ts)
                if value > 1e12:
                    value /= 1000.0
                return datetime.fromtimestamp(value, tz=timezone.utc).strftime("%Y-%m-%d")
            if isinstance(ts, str):
                return ts[:10]
        except (ValueError, OSError, OverflowError):
            return None
        return None

    @staticmethod
    def _aggregate(steps: List[Dict[str, Any]]) -> Dict[str, Any]:
        totals = 0
        sources = []
        for step in steps:
            if step.get("status") != "completed":
                continue
            result = step.get("result") or {}
            totals += int(result.get("record_count") or 0)
            if result.get("data_source"):
                sources.append(result["data_source"])
        return {
            "steps_ok": sum(1 for s in steps if s.get("status") == "completed"),
            "steps_failed": sum(1 for s in steps if s.get("status") == "failed"),
            "approx_records": totals,
            "sources": sources,
        }

    def _compute_simple_correlations(
        self, weather_msgs: List[Dict[str, Any]], alerts: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        winds, fwis, probs = [], [], []
        for msg in weather_msgs:
            value = msg.get("value") if isinstance(msg, dict) else None
            if not isinstance(value, dict):
                continue
            # weather may be nested under values/weather
            weather = value.get("weather") if isinstance(value.get("weather"), dict) else value
            if isinstance(weather.get("wind_speed"), (int, float)):
                winds.append(float(weather["wind_speed"]))
            if isinstance(weather.get("fwi"), (int, float)):
                fwis.append(float(weather["fwi"]))
        for alert in alerts:
            weather = alert.get("weather") if isinstance(alert.get("weather"), dict) else {}
            if isinstance(weather.get("wind_speed"), (int, float)):
                winds.append(float(weather["wind_speed"]))
            if isinstance(weather.get("fwi"), (int, float)):
                fwis.append(float(weather["fwi"]))
            if isinstance(alert.get("probability"), (int, float)):
                probs.append(float(alert["probability"]))

        def _avg(xs: List[float]) -> Optional[float]:
            return round(sum(xs) / len(xs), 3) if xs else None

        return {
            "samples": {
                "wind_speed": len(winds),
                "fwi": len(fwis),
                "probability": len(probs),
            },
            "averages": {
                "wind_speed": _avg(winds),
                "fwi": _avg(fwis),
                "probability": _avg(probs),
            },
            "note": (
                "Live-sample averages from Kafka/ES. Full Pearson correlation "
                "requires denser co-located histories."
            ),
        }

    def _summarize(self, result: Dict[str, Any], plan: Dict[str, Any]) -> str:
        """Cheap local summary; final user prose is generated by the main agent."""
        agg = result.get("aggregated") or {}
        parts = [
            f"Executed {agg.get('steps_ok', 0)}/{len(result.get('steps_completed') or [])} steps",
            f"{agg.get('steps_failed', 0)} failed",
            f"approx {agg.get('approx_records', 0)} records",
        ]
        sources = agg.get("sources") or []
        if sources:
            parts.append("sources=" + ",".join(sources))
        return "; ".join(parts) + "."
