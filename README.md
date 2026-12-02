# 🔥 Wildfire Risk — Real-Time Kafka Streaming Pipeline + MLOps Backend

An end-to-end wildfire risk system with two integrated parts:

1. **Real-time streaming pipeline (primary)** — Data → Kafka Producer → Kafka Topics →
   Streams (filter + window + feature engineering) → ML Fire Detection → Fire Prediction →
   Alert Topic → Elasticsearch → **3D satellite dashboard on http://localhost:9991** /
   Emergency Alerts → Performance Evaluation.
2. **Batch MLOps backend** — training, FastAPI inference, drift monitoring, Prefect
   retraining, DVC versioning (execution guide in *Part B* below).

---

## 1. System Architecture & Dual-Stream Ingestion

The streaming layer ingests and co-partitions two independent real-time data streams:
1. **ISRO MOSDAC Satellite Ingestion (`raw.insat.l1c` / `wildfire.raw`)**:
   - Ingests geostationary observations from **INSAT-3DR and INSAT-3DS** at half-hourly intervals.
   - Decodes physical **Mid-Wave Infrared** ($T_{\text{MIR}}$, $3.9\,\mu\text{m}$) and **Thermal Infrared** ($T_{\text{TIR1}}$, $10.8\,\mu\text{m}$) brightness temperatures from the 50 scans in `MOSDAC Data/Fire/*.kml` and upcoming `.h5` rasters.
   - Calculates **Contextual Thermal Divergence** ($\Delta T = T_{\text{MIR}} - T_{\text{TIR1}}$), **Fire Radiative Power** ($\text{FRP}$, MW), and **Solar Elevation** angle to filter sun glint.
2. **Open-Meteo Real-Time Atmospheric Ingestion (`raw.weather.aws`)**:
   - Queries batched live meteorology (`temp_c`, `rh`, `wind_speed`, `wind_dir`, `precip_mm`, `soil_moisture`, `vpd`, `fwi`) for exact forest coordinates across India.
   - Persists responses to `Data/mosdac_weather_cache.json` for offline resilience.

Both streams are keyed by **Uber H3 Resolution 6 (`~3.2 km` edge)** so satellite pixels and weather readings for the same forest reserve land on the **same Kafka partition**, enabling low-latency stream-table joins.

### 15 Core Fused Features per H3 Hexagon:
```
latitude, longitude, t_mir, t_tir1, delta_t, frp_mw, solar_elev,
temp_c, rh, wind_speed, wind_dir, precip_mm, soil_moisture, vpd, fwi
```

The producer (`streaming/producer.py`) supports three modes:

| Mode | What it does |
|---|---|
| `replay` | Streams the compiled Indian MOSDAC dataset (`Data/MOSDAC_Wildfire_Dataset.csv`) with synthetic clock compression |
| `mosdac` | Directly parses and streams all 50 raw INSAT KML files from `MOSDAC Data/Fire/` with Open-Meteo weather |
| `live` | Continuous real-time feed anchored to 10 fire-prone Indian forest reserves (Satpura, Gadchiroli, Bastar, Simlipal, Bandipur, Corbett, etc.) |

---

## 2. Kafka KRaft Architecture

Single-node Apache Kafka in KRaft mode (no Zookeeper, Docker container `wildfire-kafka`), six topics:

| Topic | Partitions | Config | Purpose |
|---|---|---|---|
| `wildfire.raw` | 6 | 7-day retention | Satellite thermal KStream, keyed by Uber H3 resolution 6 cell ID |
| `wildfire.weather` | 6 | **log-compacted** | Meteorological KTable (`wind_speed_unit=ms`), keyed by H3 resolution 6 cell ID |
| `wildfire.features` | 6 | 24-h retention (`delete`) | Joined satellite+weather vectors + sliding/tumbling window outputs |
| `wildfire.predictions` | 3 | 24-h retention | Every scored event (probability, tier, label) |
| `wildfire.alerts` | 3 | 90-day retention | Tiered alerts (`WATCH` / `WARNING` / `EMERGENCY`) with GeoJSON polygons, keyed by H3 region ID (res 3) |
| `wildfire.dlq` | 1 | 30-day retention | Dead-letter queue for schema/range validation failures |

---

## 3. Pipeline Stages

| Stage | Implementation | Function |
|---|---|---|
| **Data Parser** | `streaming/mosdac_parser.py` | Slices MOSDAC KML `<address>` strings, decodes $T_{\text{MIR}}$ and $T_{\text{TIR1}}$, computes $\Delta T$ and physical $\text{FRP}$ ($\text{MW}$), fetches co-temporal Open-Meteo hourly weather in $\text{m/s}$ |
| **Kafka Producer** | `streaming/producer.py` | Publishes weather KTable updates to `wildfire.weather` and satellite observations to `wildfire.raw` (keyed by H3 cell ID) |
| **Topic Admin** | `streaming/create_topics.py` | AdminClient topic creation with KRaft broker |
| **Join & Windowing** | `streaming/streams_app.py` | `WeatherTableStore` Stream-Table Left Join, validation → DLQ, $O(1)$ `OrderedDict` LRU dedup, median imputation, 10-min sliding windows (`delta_t_surge`), 60s regional tumbling windows (`fire_count` + periodic flush) |
| **ML Fire Detection** | `streaming/detector.py` | Scikit-learn RandomForest (spatial `GroupShuffleSplit`) + sun-glint-aware contextual rules (`WATCH`, `WARNING`, `EMERGENCY`) |
| **Elasticsearch** | `streaming/indexer.py` | Bulk indexing to `wildfire-alerts` with `geo_point` mapping |
| **Monitoring API** | `streaming/api.py` on **:9992** | JSON stats/alerts/predictions (`/api/*`), SSE stream (`/api/events`), Elasticsearch proxy (`/api/search`), Prometheus `/metrics` |
| **React Dashboard** | `frontend/react-app` on **:9991** | Restored **3D India MapLibre fire map as the main UI** (data via `/stream` → :9992, SSE live alerts), side chat button → agents :6942, plus inference monitoring pages (`/api` → :8000) |
| **Emergency Dispatch** | `streaming/notifier.py` | Console alerts & webhook dispatcher for WARNING / EMERGENCY tiers |
| **Performance Eval** | `streaming/evaluate.py` | End-to-end latency percentiles (p50/p95/p99) and classification metrics |

---

## 4. How to Run

### Step 1: Install Dependencies & Prepare Model
```bash
pip install -r requirements.streaming.txt
python -m eda.generate_sample        # Generates Data/MOSDAC_Wildfire_Dataset.csv
python train_stream_model.py         # Trains RandomForest on MOSDAC features -> artifacts/
```

### Step 2: Option A — Docker Compose (Recommended)
```bash
# Starts Kafka KRaft, Elasticsearch, and all streaming services
docker compose -f deploy/docker-compose.yml --profile app up -d

# Open the monitoring API
http://localhost:9992/api/stats

# Open the React dashboard (run separately: cd frontend/react-app && npm install && npm run dev)
http://localhost:9991
```

### Step 3: Option B — Native Host Execution
```bash
# 1. Create Kafka topics
python -m streaming.create_topics

# 2. Start streaming microservices
python -m streaming.streams_app &
python -m streaming.detector &
python -m streaming.api &

# 3. Start Ingestion Producer
# To stream the compiled MOSDAC Indian dataset:
python -m streaming.producer --mode replay --eps 30 --speed 60

# Or to stream directly from raw MOSDAC KML files:
python -m streaming.producer --mode mosdac --kml-dir "MOSDAC Data/Fire" --eps 20

# Or to run the continuous live Indian forest stream:
python -m streaming.producer --mode live --eps 15
```

---

## 5. Verification & Unit Tests
# Part B — Batch MLOps Backend (Full Execution Guide)

> ⚠️ This part documents **everything required to make the batch system work**, even if some
> steps are not ideal for production. **Follow the order exactly. Skipping steps will break
> drift detection and retraining.**

## 🧠 Critical Execution Flow (READ FIRST)

**Data drift detection will NOT work unless ALL of the following are true:**

1. FastAPI inference server is running
2. Producer is running and sending requests
3. Predictions are being logged
4. `current.parquet` is generated from live traffic

❌ If **any** step is skipped, **drift will be empty** and retraining will never trigger.

## ⚙️ Prerequisites

- Python **3.10+**, Docker Desktop (**Kubernetes ENABLED**), `kubectl`, Git
- ❌ Do NOT install Minikube or Kind — Kubernetes is provided by Docker Desktop only

## 🐍 1. Environment

```bash
python -m venv venv
pip install -r requirements.txt -r requirements.inference.txt
```

## 🧠 2. Initial Model Training

```bash
python train.py        # generates artifacts/ and models/
```

## 🚢 3. Build Inference Image

```bash
docker build -t wildfire-inference:latest .
```

## ☸️ 4. Kubernetes Deployment (Docker Desktop)

Run the pure Python unit test suite (no broker required):
```bash
python -c "
import tests.test_streams as ts
for name in dir(ts):
    if name.startswith('test_'):
        getattr(ts, name)()
        print(f'PASS: {name}')
print('\nALL UNIT TESTS PASSED!')
"
```

To run the complete Exploratory Data Analysis (EDA) diagnostics and regenerate all 13 charts in `eda/charts/`:
```bash
python -m eda.eda
```

---

## 6. Project Structure

```
├── docs/
│   ├── MOSDAC_PIPELINE_DOCUMENTATION.md # Comprehensive system technical documentation
│   ├── SPA Lab Synopsis.pdf             # University course project synopsis
│   └── SPA EDA.pdf                      # INSAT-3DS radiometric exploratory data analysis
├── MOSDAC Data/
│   └── Fire/                            # 50 INSAT-3DR half-hourly L2P fire KML scan files
├── streaming/
│   ├── mosdac_parser.py                 # ISRO KML/HDF5 decoder + Open-Meteo weather client
│   ├── common.py                        # H3 spatial indexing, settings, 15-feature schema, validation
│   ├── create_topics.py                 # Kafka AdminClient topic provisioning
│   ├── producer.py                      # Replay, MOSDAC KML, and live Indian forest stream producer
│   ├── streams_app.py                   # Filtering, LRU dedup, H3 sliding/tumbling windows
│   ├── detector.py                      # Hybrid Contextual Thermal (dT > 10K) + ML scoring
│   ├── indexer.py                       # Bulk indexer to Elasticsearch
│   ├── notifier.py                      # Emergency console & webhook dispatcher
│   ├── api.py                           # JSON monitoring API (:9992), SSE, /metrics
│   └── evaluate.py                      # End-to-end latency & quality performance report
├── train_stream_model.py                # Trains RandomForest on MOSDAC + Open-Meteo features
├── eda/
│   ├── generate_sample.py               # Compiles MOSDAC Indian fire dataset & offline weather cache
│   ├── eda.py                           # Generates 13 EDA diagnostic charts
│   └── charts/                          # Diagnostic visualization figures
├── tests/test_streams.py                # Unit tests for validation, H3 indexing, and window logic
├── frontend/react-app/                  # React dashboard on :9991 (Vite + chat → agents :6942)
├── agents/                              # Multi-agent query planner/executor/search API on :6942
├── deploy/                              # docker-compose.yml + Dockerfile.streaming
└── config.example.json                  # Sanitized MOSDAC API template
```

## 🛑 Common Failure Points

| Issue | Cause |
|---|---|
| Drift empty | Producer not running |
| `current.parquet` missing | FastAPI not running |
| Prefect stuck | Windows + ephemeral server |
| No retrain | `trigger_retrain=false` |

---

# Part C — Agentic AI Layer (`agents/`)

A multi-agent system that reasons and acts on top of the streaming pipeline.
**Hub-and-spoke**: a Coordinator plans and delegates; workers never call each other.

| Agent | Role | Tools (allowlisted) |
|---|---|---|
| `ChatAgent` | User-facing Q&A (CLI/REPL) | via coordinator |
| `CoordinatorAgent` | PLAN → DELEGATE → VERIFY → SYNTHESIZE; approval flag | all (via workers) |
| `AlertVerifierAgent` | Verifies fire claims against ES alert/prediction evidence | `search_alerts`, `recent_alerts`, `latest_predictions` |
| `FireHistoryAgent` | "Has this location burned before?" — geo query + recurrence score | `fire_history`, `search_alerts` |
| `SituationAgent` | Current conditions + pipeline health | `pipeline_stats`, `latest_predictions`, `recent_alerts` |
| `DispatcherAgent` | Drafts notifications; **sending is gated** behind approval | `draft_dispatch`, `send_dispatch` |
| `Critic` | Checks every claim in the answer traces to tool evidence | — |

**Guardrails:** tool allowlist (no `eval` of model output), human-approval gate on the
only side-effecting tool, critic verification pass, bounded ReAct loops (4 rounds),
graceful degradation when ES/API is down, and full trace logging to
`logs/agent_traces.jsonl`.

```bash
export GROQ_API_KEY=...                      # Groq (OpenAI-compatible) backend
python -m agents.chat "has 24.07, 80.90 burned before?"   # one-shot
python -m agents.chat                                     # interactive REPL
python -m agents.demo                                     # 3 scripted scenarios
```

Models: coordinator/critic on `openai/gpt-oss-120b`, workers on `openai/gpt-oss-20b`
(two separate per-model rate-limit buckets; override with `GROQ_MODEL` /
`GROQ_WORKER_MODEL`). The API key is read from the environment only — never committed.
