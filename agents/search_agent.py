"""
Search Agent — Database Interface

Performs all Kafka and Elasticsearch data requests on behalf of the
Query Planning and Data Execution agents.
"""

from __future__ import annotations

import json
import math
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

import requests
from cohere import ClientV2
from confluent_kafka import Consumer, KafkaError, KafkaException

from .cohere_utils import extract_json
from .interaction_log import log_interaction
from .config import (
    CITY_COORDS,
    CURRENT_DATE,
    ES_INDEX,
    KAFKA_TOPICS,
    REFERENCE_NOW,
    get_es_url,
    get_kafka_bootstrap,
    get_model,
)


class SearchAgent:
    """Agent 3: executes Kafka/ES lookups for the other agents."""

    def __init__(
        self,
        cohere_api_key: str,
        model: Optional[str] = None,
        kafka_bootstrap: Optional[str] = None,
        es_url: Optional[str] = None,
    ):
        self.client = ClientV2(api_key=cohere_api_key)
        self.model = model or get_model()
        self.kafka_bootstrap = kafka_bootstrap or get_kafka_bootstrap()
        self.es_url = (es_url or get_es_url()).rstrip("/")
        self.es_index = ES_INDEX
        self.max_size = 100

    # ------------------------------------------------------------------ public

    def handle_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Unified entry point used by both planning and coordinator agents."""
        action = (request.get("action") or "search").lower()
        params = request.get("parameters") or {}
        call_id = uuid.uuid4().hex
        log_interaction(
            "tool_call",
            tool_call_id=call_id,
            agent="SearchAgent",
            action=action,
            request=request,
        )
        try:
            if action in ("es_search", "search_elasticsearch", "search"):
                result = self.search_elasticsearch(params)
            elif action in ("kafka_fetch", "fetch_kafka", "kafka"):
                result = self.fetch_kafka(params)
            elif action in ("health", "status"):
                result = self.health()
            elif action in ("nl_search", "natural_language_search"):
                result = self.natural_language_search(
                    request.get("query") or params.get("query") or "",
                    params,
                )
            else:
                raise ValueError(f"Unknown search action: {action}")
        except Exception as exc:
            log_interaction(
                "tool_result",
                tool_call_id=call_id,
                agent="SearchAgent",
                action=action,
                status="error",
                error=str(exc),
            )
            raise
        log_interaction(
            "tool_result",
            tool_call_id=call_id,
            agent="SearchAgent",
            action=action,
            status="ok",
            result=result,
        )
        return result

    def health(self) -> Dict[str, Any]:
        return {
            "agent": "SearchAgent",
            "kafka": self._kafka_health(),
            "elasticsearch": self._es_health(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    def search_elasticsearch(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Run an Elasticsearch query against wildfire-alerts (or custom body)."""
        return self._run_logged_tool(
            "elasticsearch.search", params, lambda: self._search_elasticsearch(params)
        )

    def _search_elasticsearch(self, params: Dict[str, Any]) -> Dict[str, Any]:
        index = params.get("index", self.es_index)
        size = min(int(params.get("size", 25)), self.max_size)
        body = params.get("body") or self._build_es_body(params, size)

        url = f"{self.es_url}/{index}/_search"
        started = time.time()
        try:
            # Use POST for the search body. Some ES-compatible endpoints and
            # proxies silently discard request bodies on GET.
            resp = requests.post(url, json=body, timeout=params.get("timeout", 8))
            resp.raise_for_status()
            payload = resp.json()
            hits = payload.get("hits", {})
            total = hits.get("total", {})
            total_value = total.get("value", total) if isinstance(total, dict) else total
            results = [h.get("_source", h) for h in hits.get("hits", [])]
            return {
                "ok": True,
                "source": "elasticsearch",
                "index": index,
                "total": total_value,
                "results": results,
                "query": body,
                "elapsed_ms": (time.time() - started) * 1000,
            }
        except requests.RequestException as exc:
            return {
                "ok": False,
                "source": "elasticsearch",
                "index": index,
                "error": str(exc),
                "results": [],
                "total": 0,
                "query": body,
                "elapsed_ms": (time.time() - started) * 1000,
            }

    def fetch_kafka(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Poll recent messages from one or more Kafka topics."""
        return self._run_logged_tool("kafka.fetch", params, lambda: self._fetch_kafka(params))

    def _fetch_kafka(self, params: Dict[str, Any]) -> Dict[str, Any]:
        topics = params.get("topics") or params.get("topic") or ["wildfire.alerts"]
        if isinstance(topics, str):
            topics = [topics]
        topics = [t for t in topics if t in KAFKA_TOPICS or t.startswith("wildfire.")]
        if not topics:
            topics = ["wildfire.alerts"]

        max_messages = int(params.get("max_messages", 50))
        timeout_sec = float(params.get("timeout_sec", 2.0))
        offset_reset = params.get("offset_reset", "latest")

        # Fail fast if the broker is unreachable instead of spamming reconnect logs.
        preflight = self._kafka_health()
        if not preflight.get("ok"):
            return {
                "ok": False,
                "source": "kafka",
                "topics": topics,
                "count": 0,
                "messages": [],
                "errors": [preflight.get("error") or "Kafka unavailable"],
                "elapsed_ms": 0.0,
            }

        group_id = f"fire-intel-search-{uuid.uuid4().hex[:8]}"
        conf = {
            "bootstrap.servers": self.kafka_bootstrap,
            "group.id": group_id,
            "auto.offset.reset": offset_reset,
            "enable.auto.commit": False,
            "session.timeout.ms": 6000,
            "socket.timeout.ms": 1500,
            "log_level": 0,
        }

        started = time.time()
        messages: List[Dict[str, Any]] = []
        errors: List[str] = []

        try:
            consumer = Consumer(conf)
            consumer.subscribe(topics)
            deadline = time.time() + timeout_sec
            idle_rounds = 0
            while len(messages) < max_messages and time.time() < deadline:
                msg = consumer.poll(0.25)
                if msg is None:
                    idle_rounds += 1
                    # After a short idle with latest offsets, stop waiting.
                    if offset_reset == "latest" and idle_rounds >= 4:
                        break
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    errors.append(str(msg.error()))
                    continue
                idle_rounds = 0
                value = msg.value()
                parsed: Any
                if value is None:
                    parsed = None
                else:
                    try:
                        parsed = json.loads(value.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        parsed = value.decode("utf-8", errors="replace")
                messages.append(
                    {
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "key": msg.key().decode("utf-8", errors="replace")
                        if msg.key()
                        else None,
                        "value": parsed,
                        "timestamp": msg.timestamp()[1]
                        if msg.timestamp()
                        else None,
                    }
                )
            consumer.close()
        except KafkaException as exc:
            errors.append(str(exc))
        except Exception as exc:  # broker down, etc.
            errors.append(str(exc))

        return {
            "ok": not errors or bool(messages),
            "source": "kafka",
            "topics": topics,
            "count": len(messages),
            "messages": messages,
            "errors": errors,
            "elapsed_ms": (time.time() - started) * 1000,
        }

    def natural_language_search(
        self, query: str, params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Translate a natural-language ask into ES (+ optional Kafka) lookups."""
        params = params or {}
        call_id = uuid.uuid4().hex
        log_interaction(
            "tool_call",
            tool_call_id=call_id,
            agent="SearchAgent",
            action="natural_language_search",
            query=query,
            parameters=params,
        )
        filters = self._extract_filters(query, params)
        es_result = self.search_elasticsearch(filters)

        kafka_topics = filters.get("kafka_topics") or []
        kafka_result = None
        if kafka_topics or params.get("include_kafka"):
            kafka_result = self.fetch_kafka(
                {
                    "topics": kafka_topics or ["wildfire.alerts", "wildfire.predictions"],
                    "max_messages": params.get("max_messages", 30),
                    "timeout_sec": params.get("timeout_sec", 1.5),
                    "offset_reset": params.get("offset_reset", "latest"),
                }
            )

        result = {
            "ok": es_result.get("ok", False),
            "agent": "SearchAgent",
            "query": query,
            "filters": filters,
            "elasticsearch": es_result,
            "kafka": kafka_result,
        }
        log_interaction(
            "tool_result",
            tool_call_id=call_id,
            agent="SearchAgent",
            action="natural_language_search",
            status="ok",
            result=result,
        )
        return result

    @staticmethod
    def _run_logged_tool(
        name: str,
        params: Dict[str, Any],
        operation: Callable[[], Dict[str, Any]],
    ) -> Dict[str, Any]:
        call_id = uuid.uuid4().hex
        log_interaction(
            "tool_call",
            tool_call_id=call_id,
            agent="SearchAgent",
            tool=name,
            parameters=params,
        )
        started = time.time()
        try:
            result = operation()
        except Exception as exc:
            log_interaction(
                "tool_result",
                tool_call_id=call_id,
                agent="SearchAgent",
                tool=name,
                status="error",
                elapsed_ms=(time.time() - started) * 1000,
                error=str(exc),
            )
            raise
        log_interaction(
            "tool_result",
            tool_call_id=call_id,
            agent="SearchAgent",
            tool=name,
            status="ok" if result.get("ok", True) else "failed",
            elapsed_ms=(time.time() - started) * 1000,
            result=result,
        )
        return result

    # --------------------------------------------------------------- internals

    def _build_es_body(self, params: Dict[str, Any], size: int) -> Dict[str, Any]:
        must: List[Dict[str, Any]] = []
        filters: List[Dict[str, Any]] = []

        text_q = params.get("q") or params.get("query") or params.get("message")
        if text_q:
            must.append({"match": {"message": text_q}})

        tiers = params.get("tiers") or params.get("tier")
        if tiers:
            if isinstance(tiers, str):
                tiers = [tiers]
            filters.append({"terms": {"tier": tiers}})

        cell_ids = params.get("cell_ids") or params.get("cell_id")
        if cell_ids:
            if isinstance(cell_ids, str):
                cell_ids = [cell_ids]
            filters.append({"terms": {"cell_id": cell_ids}})

        region = params.get("region_name")
        if region:
            filters.append({"term": {"region_name": region}})

        time_range = params.get("time_range") or {}
        gte = time_range.get("gte") or params.get("gte")
        lte = time_range.get("lte") or params.get("lte")
        if gte or lte:
            rng: Dict[str, Any] = {}
            if gte is not None:
                rng["gte"] = gte
            if lte is not None:
                rng["lte"] = lte
            filters.append({"range": {"@timestamp": rng}})

        geo = params.get("geo_distance")
        if geo and geo.get("lat") is not None and geo.get("lon") is not None:
            filters.append(
                {
                    "geo_distance": {
                        "distance": geo.get("distance", "50km"),
                        "location": {"lat": float(geo["lat"]), "lon": float(geo["lon"])},
                    }
                }
            )

        if not must and not filters:
            query: Dict[str, Any] = {"match_all": {}}
        else:
            query = {"bool": {"must": must or [{"match_all": {}}], "filter": filters}}

        return {
            "query": query,
            "sort": [{"@timestamp": {"order": "desc", "unmapped_type": "date"}}],
            "size": size,
        }

    def _extract_filters(
        self, query: str, params: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Rule + optional Cohere extraction of ES/Kafka filters from NL."""
        q = query.lower()
        filters: Dict[str, Any] = {
            "size": params.get("size", 25),
            "q": params.get("q"),
        }

        # Severity
        tiers = []
        if "emergency" in q:
            tiers.append("EMERGENCY")
        if "warning" in q:
            tiers.append("WARNING")
        if "watch" in q and "watch" not in " ".join(tiers).lower():
            tiers.append("WATCH")
        if tiers:
            filters["tiers"] = tiers

        # Temporal
        now_ms = int(REFERENCE_NOW.timestamp() * 1000)
        if "last week" in q or "past week" in q:
            filters["time_range"] = {"gte": now_ms - 7 * 86400 * 1000, "lte": now_ms}
        elif "last month" in q or "past month" in q:
            filters["time_range"] = {"gte": now_ms - 30 * 86400 * 1000, "lte": now_ms}
        elif "24 hours" in q or "past day" in q or "today" in q or "yesterday" in q:
            filters["time_range"] = {"gte": now_ms - 86400 * 1000, "lte": now_ms}

        # Spatial by city name
        for name, (lat, lon) in CITY_COORDS.items():
            if name in q:
                radius = "50km"
                if "km" in q:
                    # crude parse: "within 50km"
                    import re

                    m = re.search(r"(\d+)\s*km", q)
                    if m:
                        radius = f"{m.group(1)}km"
                filters["geo_distance"] = {"lat": lat, "lon": lon, "distance": radius}
                break

        # Kafka topic hints
        kafka_topics = []
        if any(w in q for w in ("weather", "wind", "humidity", "temperature")):
            kafka_topics.append("wildfire.weather")
        if any(w in q for w in ("satellite", "thermal", "frp", "radiometr")):
            kafka_topics.append("wildfire.raw")
        if any(w in q for w in ("predict", "ml", "model", "probability")):
            kafka_topics.append("wildfire.predictions")
        if "alert" in q or tiers:
            kafka_topics.append("wildfire.alerts")
        if kafka_topics:
            filters["kafka_topics"] = list(dict.fromkeys(kafka_topics))

        # Optional Cohere refinement only when rule-based filters look sparse.
        needs_llm = not (
            filters.get("tiers")
            or filters.get("geo_distance")
            or filters.get("time_range")
            or filters.get("q")
        )
        if needs_llm and query.strip():
            try:
                llm_messages = [
                    {
                        "role": "system",
                        "content": (
                            f"Extract Elasticsearch/Kafka filters for a wildfire monitor. "
                            f"Current date: {CURRENT_DATE}; resolve explicit relative "
                            "date phrases against this date. Use only details present in "
                            "the standalone request. Do not guess a location, severity, "
                            "time range, or topic. Return JSON with optional keys: q, "
                            "tiers (WATCH/WARNING/EMERGENCY), gte_ms, lte_ms, city, "
                            "radius_km, kafka_topics (subset of wildfire.*). Include only "
                            "filters supported by the request; return an empty object when "
                            "none can be determined."
                        ),
                    },
                    {
                        "role": "user",
                        "content": f"Generate a JSON object for query: {query}",
                    },
                ]
                log_interaction(
                    "llm_request",
                    agent="SearchAgent",
                    purpose="search_filter_extraction",
                    model=self.model,
                    messages=llm_messages,
                )
                response = self.client.chat(
                    model=self.model,
                    messages=llm_messages,
                    response_format={"type": "json_object"},
                )
                parsed = extract_json(response)
                log_interaction(
                    "llm_response",
                    agent="SearchAgent",
                    purpose="search_filter_extraction",
                    model=self.model,
                    response=parsed,
                )
                if parsed.get("q"):
                    filters["q"] = parsed["q"]
                if parsed.get("tiers"):
                    filters["tiers"] = parsed["tiers"]
                if parsed.get("gte_ms") or parsed.get("lte_ms"):
                    filters["time_range"] = {
                        "gte": parsed.get("gte_ms"),
                        "lte": parsed.get("lte_ms"),
                    }
                if parsed.get("city"):
                    coords = CITY_COORDS.get(str(parsed["city"]).lower())
                    if coords:
                        radius = f"{int(parsed.get('radius_km', 50))}km"
                        filters["geo_distance"] = {
                            "lat": coords[0],
                            "lon": coords[1],
                            "distance": radius,
                        }
                if parsed.get("kafka_topics"):
                    filters["kafka_topics"] = parsed["kafka_topics"]
            except Exception as exc:
                log_interaction(
                    "llm_error",
                    agent="SearchAgent",
                    purpose="search_filter_extraction",
                    model=self.model,
                    query=query,
                    error=str(exc),
                )

        return filters

    def _es_health(self) -> Dict[str, Any]:
        try:
            r = requests.get(f"{self.es_url}/_cluster/health", timeout=3)
            r.raise_for_status()
            data = r.json()
            index = requests.get(
                f"{self.es_url}/{self.es_index}/_count", timeout=3
            )
            if index.status_code == 404:
                return {
                    "ok": True,
                    "status": data.get("status"),
                    "url": self.es_url,
                    "index": self.es_index,
                    "index_exists": False,
                    "document_count": 0,
                }
            index.raise_for_status()
            count = index.json().get("count", 0)
            return {
                "ok": True,
                "status": data.get("status"),
                "url": self.es_url,
                "index": self.es_index,
                "index_exists": True,
                "document_count": count,
            }
        except requests.RequestException as exc:
            return {
                "ok": False,
                "error": str(exc),
                "url": self.es_url,
                "index": self.es_index,
            }

    def _kafka_health(self) -> Dict[str, Any]:
        try:
            from confluent_kafka.admin import AdminClient

            admin = AdminClient(
                {
                    "bootstrap.servers": self.kafka_bootstrap,
                    "socket.timeout.ms": 1500,
                    "api.version.request.timeout.ms": 1500,
                    "log_level": 0,
                }
            )
            md = admin.list_topics(timeout=2)
            topics = sorted(md.topics.keys())
            return {
                "ok": True,
                "bootstrap": self.kafka_bootstrap,
                "topic_count": len(topics),
                "wildfire_topics": [t for t in topics if t.startswith("wildfire.")],
            }
        except Exception as exc:
            return {
                "ok": False,
                "bootstrap": self.kafka_bootstrap,
                "error": str(exc),
            }

    def haversine_km(self, lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        r = 6371.0
        p1, p2 = math.radians(lat1), math.radians(lat2)
        dphi = math.radians(lat2 - lat1)
        dlmb = math.radians(lon2 - lon1)
        a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
        return 2 * r * math.asin(math.sqrt(a))
