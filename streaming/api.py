"""JSON monitoring API on http://localhost:9992

FastAPI service wired into the Kafka pipeline with its own consumer group:
  * tails `wildfire.predictions` and `wildfire.alerts` into in-memory rings
  * computes live throughput, end-to-end latency percentiles, tier counts
  * proxies Elasticsearch for alert search at GET /api/search

Endpoints:
    GET /api/health           liveness + pipeline component status
    GET /api/stats            throughput / latency / tier / dlq snapshot
    GET /api/alerts           recent alerts (ring buffer)
    GET /api/predictions      recent predictions
    GET /api/events           Server-Sent Events stream (alerts + stats)
    GET /api/search?q=...     search alerts in Elasticsearch
    GET /metrics              Prometheus-format metrics

Run:  python -m streaming.api
"""
from __future__ import annotations

import asyncio
import json
import queue
import threading
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

import requests as http_requests
from confluent_kafka import Consumer
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse, StreamingResponse

from streaming.common import (
    Settings,
    from_json,
    get_logger,
    kafka_consumer_conf,
    now_ms,
    to_json,
)

log = get_logger("api")
s = Settings()
app = FastAPI(title="ISRO MOSDAC Wildfire Streaming Dashboard", version="2.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class PipelineState:
    """In-memory view of the live pipeline (fed by the Kafka consumer thread)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.alerts: deque = deque(maxlen=300)
        self.predictions: deque = deque(maxlen=300)
        self.latencies_ms: deque = deque(maxlen=2000)
        self.pred_times: deque = deque(maxlen=100000)
        self.tier_counts = {"NONE": 0, "WATCH": 0, "WARNING": 0, "EMERGENCY": 0}
        self.total_predictions = 0
        self.total_alerts = 0
        self.late_events = 0
        self.windows_closed = 0
        self.dlq_events = 0
        self.model_name = "RandomForest_MOSDAC"
        self.started = now_ms()
        self.subscribers: list[asyncio.Queue] = []

    def add_prediction(self, p: dict):
        lat = None
        if p.get("ingest_ts") and p.get("ts"):
            try:
                t0 = datetime.fromisoformat(p["ingest_ts"]).timestamp()
                lat = (p["ts"] / 1000 - t0) * 1000
            except (ValueError, OSError):
                pass
        with self.lock:
            self.predictions.appendleft(p)
            self.total_predictions += 1
            self.pred_times.append(time.time())
            if p.get("model"):
                self.model_name = p["model"]
            if lat is not None and lat < 600000:
                self.latencies_ms.append(lat)
            if p.get("late"):
                self.late_events += 1

    def add_alert(self, a: dict):
        with self.lock:
            self.alerts.appendleft(a)
            self.total_alerts += 1
            tier = a.get("tier", "WATCH")
            self.tier_counts[tier] = self.tier_counts.get(tier, 0) + 1
        self.publish(a)

    def publish(self, alert: dict):
        for q in list(self.subscribers):
            try:
                q.put_nowait(("alert", alert))
            except Exception:
                pass

    def stats(self) -> dict:
        with self.lock:
            now = time.time()
            recent = [t for t in self.pred_times if now - t <= 30]
            lats = sorted(self.latencies_ms)

            def pct(p):
                if not lats:
                    return None
                return round(lats[min(int(len(lats) * p), len(lats) - 1)], 1)

            sp = Path("logs/streams_stats.json")
            det = Path("logs/detector_stats.json")
            streams = json.loads(sp.read_text()) if sp.exists() else {}
            detector = json.loads(det.read_text()) if det.exists() else {}
            if "windows_closed" not in streams:
                streams["windows_closed"] = self.windows_closed
            if "invalid" not in streams:
                streams["invalid"] = self.dlq_events
            if "scored" not in detector:
                detector["scored"] = self.total_predictions
            if "model" not in detector:
                detector["model"] = self.model_name
            return {
                "uptime_s": int((now_ms() - self.started) / 1000),
                "predictions_total": self.total_predictions,
                "alerts_total": self.total_alerts,
                "tier_counts": dict(self.tier_counts),
                "throughput_eps_recent": round(len(recent) / 30, 1),
                "latency_ms": {"p50": pct(0.50), "p95": pct(0.95), "p99": pct(0.99)},
                "late_events": self.late_events,
                "streams": streams,
                "detector": detector,
                "es_up": self._es_up(),
            }

    @staticmethod
    def _es_up() -> bool:
        try:
            return (
                http_requests.head(f"{s.es_url}/wildfire-alerts", timeout=2).status_code
                == 200
            )
        except Exception:
            return False


STATE = PipelineState()


def kafka_tail_loop():
    """Background thread: tail predictions, alerts, features (windows), and DLQ topics."""
    consumer = Consumer(kafka_consumer_conf("mosdac-wildfire-dashboard", s))
    consumer.subscribe([s.topic_predictions, s.topic_alerts, s.topic_features, s.topic_dlq])
    try:
        while True:
            msgs = consumer.consume(num_messages=300, timeout=0.3)
            for m in msgs:
                if m.error():
                    continue
                try:
                    ev = from_json(m.value())
                except Exception:
                    continue
                t_name = m.topic()
                if t_name == s.topic_predictions:
                    STATE.add_prediction(ev)
                elif t_name == s.topic_alerts:
                    STATE.add_alert(ev)
                elif t_name == s.topic_features and isinstance(ev, dict) and ev.get("type") == "window_summary":
                    with STATE.lock:
                        STATE.windows_closed += 1
                elif t_name == s.topic_dlq:
                    with STATE.lock:
                        STATE.dlq_events += 1
    except Exception as exc:
        log.warning("Kafka tail loop error: %s", exc)
    finally:
        consumer.close()


@app.on_event("startup")
def startup():
    t = threading.Thread(target=kafka_tail_loop, daemon=True)
    t.start()


# ------------------------------------------------------------------ REST ----


@app.get("/api/health")
def health():
    return {
        "status": "healthy",
        "pipeline": "ISRO_MOSDAC_OpenMeteo",
        "ts": now_ms(),
        "bootstrap": s.bootstrap,
    }


@app.get("/api/stats")
def stats():
    return STATE.stats()


@app.get("/api/alerts")
def alerts(limit: int = Query(50, le=300)):
    with STATE.lock:
        return list(STATE.alerts)[:limit]


@app.get("/api/predictions")
def predictions(limit: int = Query(50, le=300)):
    with STATE.lock:
        return list(STATE.predictions)[:limit]


@app.get("/api/events")
async def events():
    async def gen():
        q: asyncio.Queue = asyncio.Queue()
        STATE.subscribers.append(q)
        try:
            while True:
                try:
                    kind, ev = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"event: {kind}\ndata: {json.dumps(ev)}\n\n"
                except asyncio.TimeoutError:
                    yield ": heartbeat\n\n"
        finally:
            STATE.subscribers.remove(q)

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/api/search")
def search(q: str = "", tier: str = "", size: int = 25):
    body = {
        "query": {"bool": {"must": [], "filter": []}},
        "sort": [{"@timestamp": "desc"}],
        "size": min(size, 100),
    }
    if q:
        body["query"]["bool"]["must"].append({"match": {"message": q}})
    if tier:
        body["query"]["bool"]["filter"].append({"term": {"tier": tier}})
    try:
        r = http_requests.get(
            f"{s.es_url}/wildfire-alerts/_search", json=body, timeout=5
        )
        r.raise_for_status()
    except Exception as exc:
        raise HTTPException(503, f"Elasticsearch unavailable: {exc}")
    hits = r.json()["hits"]["hits"]
    return {
        "total": r.json()["hits"]["total"]["value"],
        "results": [h["_source"] for h in hits],
    }


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    st = STATE.stats()
    lines = [
        f"mosdac_wildfire_predictions_total {st['predictions_total']}",
        f"mosdac_wildfire_alerts_total {st['alerts_total']}",
        f"mosdac_wildfire_throughput_eps {st['throughput_eps_recent']}",
        f"mosdac_wildfire_latency_p50_ms {st['latency_ms']['p50'] or 0}",
        f"mosdac_wildfire_latency_p95_ms {st['latency_ms']['p95'] or 0}",
        f"mosdac_wildfire_late_events {st['late_events']}",
        f"mosdac_wildfire_dlq_events {st['streams'].get('invalid', 0)}",
        "mosdac_wildfire_es_up " + ("1" if st["es_up"] else "0"),
    ]
    for tier, n in st["tier_counts"].items():
        lines.append(f'mosdac_wildfire_alerts_by_tier{{tier="{tier}"}} {n}')
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=s.api_port, log_level="info")
