# 🔥 ISRO MOSDAC Wildfire Monitor - AGENTS.md

This is the configuration file for the Multi-Agent System with Cohere models. Contains three specialized Cohere agents:

1. **Query Planning Agent** (Orchestrator)
2. **Data Execution Agent** (Information Gatherer) 
3. **Search Agent** (Database Interface)

The system integrates with existing Kafka/Elasticsearch infrastructure for real-time fire intelligence.

## Quick Start for New OpenCode Sessions

### Before You Begin: Environment Setup

**Critical Command**: `pip install -r requirements.streaming.txt`
- Installs Kafka, ML, and streaming dependencies
- Required before any development or testing

**Essential Prereq**: Generate training data first
```bash
python -m eda.generate_sample        # Creates Data/MOSDAC_Wildfire_Dataset.csv
python train_stream_model.py         # Trains RandomForest -> artifacts/
```

### Starting the Full Pipeline (Recommended)

**Docker Approach (Single Command)**:
```bash
docker compose -f deploy/docker-compose.yml --profile app up -d
```

**Native Host Approach (Step-by-Step)**:
```bash
# 1. Create Kafka topics
python -m streaming.create_topics

# 2. Start streaming services (background processes)
python -m streaming.streams_app &
python -m streaming.detector &
python -m streaming.api &

# 3. Start producer (replay compiled dataset)
python -m streaming.producer --mode replay --eps 30 --speed 60
```

### Development & Testing Workflow

**Run Unit Tests (No Broker Required)**:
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

**Run EDA Diagnostics**: `python -m eda.eda`

### Key Architecture Notes

**Kafka KRaft Mode Only**: 
- Uses single-node Kafka without Zookeeper
- Topics created via `streaming/create_topics.py`
- All services read `KAFKA_BOOTSTRAP` env var (default: localhost:9092)

**H3 Spatial Partitioning**:
- Resolution 6 (~3.2 km) for Kafka topics (`wildfire.raw`, `wildfire.weather`)
- Resolution 3 (~60 km) for regional windows (`wildfire.features`)
- Co-partitioned for shuffle-free Stream-Table Join

**Dual-Stream Architecture**:
1. `wildfire.raw` - Satellite thermal KStream
2. `wildfire.weather` - Open-Meteo weather KTable (log-compacted)
3. Joined in `streams_app.py` via WeatherTableStore

**Data Flow**:
`producer` → `streams_app` → `detector` → `indexer` → `api`

### Service Entry Points

- **JSON Monitoring API**: `python -m streaming.api` (port 9992)
- **React Dashboard**: `cd frontend/react-app && npm run dev` (port 9991 — 3D fire map main UI + side chat button)
- **Agents API (chat)**: `bash agents/run_agents.sh` (port 6942)
- **Stream Processor**: `python -m streaming.streams_app`
- **ML Detector**: `python -m streaming.detector`
- **Data Ingestion**: `python -m streaming.producer`
- **Topic Creation**: `python -m streaming.create_topics`
- **Inference Service**: `uvicorn inference.app:app --reload --host 0.0.0.0 --port 8000`

### Configuration Patterns

**Environment Variables**:
- `KAFKA_BOOTSTRAP` - Kafka connection string
- `ES_URL` - Elasticsearch endpoint
- `API_PORT` - Monitoring API port (default: 9992)
- `WINDOW_TUMBLE_SEC` - Tumble window size (default: 60s)

**Docker Compose Profiles**:
- `--profile app` - Start all streaming services
- `--profile ui` - Start Kafka UI
- `--profile kibana` - Start Kibana

### Important Gotchas

**Model Artifacts Required**:
- Detector fails if `artifacts/best_RandomForest.pkl` missing
- Run `train_stream_model.py` first time only
- Uses physical radiometric fallback if artifacts missing

**Kafka KRaft Setup**:
- No Zookeeper - entirely KRaft mode
- `docker-compose.yml` shows KRaft configuration
- All services use same bootstrap servers

**Data Validation**:
- 15 features validated against physical ranges
- Sentinel value `32767.0` treated as NaN
- Invalid events go to DLQ topic

**Alert System**:
- Tiers: NONE / WATCH / WARNING / EMERGENCY
- Per-(cell, tier) gap suppression to prevent alert storms
- 60s gap between same cell/tier alerts

**Production Commands**:
```bash
# Start full pipeline with management scripts
scripts/start_pipeline.sh

# Stop everything
scripts/stop_pipeline.sh
```

**Quick Inspection Commands**:
- Model artifacts: `ls -la artifacts/`
- Test state: `ls -la logs/` (detector_stats.json, etc.)
- API health: `curl http://localhost:9992/api/health`
- Dashboard: `http://localhost:9991` (frontend/react-app)

### File Structure Overview

- `streaming/` - Kafka microservices (main streaming layer)
- `src/` - Traditional ML pipeline (traditional scikit-learn)
- `inference/` - FastAPI model serving (real-time inference)
- `eda/` - Diagnostic charts and data generation
- `frontend/` - 3D dashboard (optional React rewrite)
- `deploy/` - Docker orchestration and configuration
- `scripts/` - Pipeline startup/shutdown scripts
- `docs/` - Technical documentation

**Development Strategy**: Focus on `streaming/` directory for streaming features, `src/` for traditional ML, `inference/` for API work.

## 🚀 Multi-Agent System for AI-Powered Fire Analytics Dashboard

Based on repository exploration, here's a detailed architecture plan for your three-agent system with Cohere API integration:

### **System Overview**
- **Goal**: Real-time fire intelligence dashboard with AI-powered query answering
- **Components**: 3 specialized Cohere agents + existing Kafka/Elasticsearch pipeline
- **Integration**: Direct Kafka consumption + Elasticsearch query interface
- **Model**: Cohere Command R+ 08-2024 (best for multi-step tool use and RAG workflows)

### **Agent 1: Query Planning Agent (Orchestrator)**
**Purpose**: Parse user queries and plan data gathering strategy

**Key Responsibilities**:
- Natural language understanding of user queries
- Query intent classification (temporal, spatial, severity-based, trend analysis)
- Map user intent to required data sources (Kafka streams + Elasticsearch)
- Generate execution plan with optimal query ordering and filtering
- Validate query complexity and resource requirements
- Break complex queries into sub-queries for specialized agents

**Input Sources**:
- User natural language queries
- Available data schema (15 fire features, H3 indexing)
- Historical query patterns (if available)
- System resource constraints

**Output**:
- Structured query plan with SQL/ES queries
- Required data filters and time ranges
- Estimated response time and confidence level
- Fallback strategies for incomplete data

**Implementation Considerations**:
- Context window management for complex queries
- Query optimization to minimize round-trips
- Error handling for malformed queries
- Context retention across related queries

### **Agent 2: Data Execution Agent (Information Gatherer)**
**Purpose**: Execute query plans and aggregate data from multiple sources

**Key Responsibilities**:
- Coordinate data retrieval from Kafka streams
- Interface with Elasticsearch for complex searches
- Transform and enrich data from multiple sources
- Handle temporal joins between stream data and historical data
- Cache frequently accessed results
- Handle data quality and validation

**Data Source Access**:

**Kafka Stream Processing**:
- `wildfire.raw`: Satellite thermal observations (latest events)
- `wildfire.weather`: Weather data KTable (latest per H3 cell)
- `wildfire.features`: Joined features + window summaries
- `wildfire.predictions`: ML model predictions (latest)
- `wildfire.alerts`: Tiered alerts (WATCH/WARNING/EMERGENCY)
- `wildfire.dlq`: Invalid events (for data quality analysis)

**Elasticsearch Queries**:
- Alert search: `GET wildfire-alerts/_search`
- Historical analysis: Geospatial + temporal filters
- Anomaly detection: Pattern matching across time series
- Geospatial queries: H3-based location filtering

**Stream Processing Logic**:
- Real-time enrichment of stream data
- Temporal windowing for trend analysis
- Cross-correlation between satellite and weather data
- Anomaly detection on feature values

**Output Format**:
- Structured JSON with temporal ordering
- Geospatially referenced data (lat/lon + H3 indices)
- Confidence scores and uncertainty quantification
- Data quality indicators

### **Agent 3: Search Agent (Database Interface)**
**Purpose**: Specialized geospatial and temporal search interface

**Key Responsibilities**:
- Elasticsearch query optimization for fire data
- Geospatial indexing and spatial queries (H3-based)
- Temporal pattern analysis and trend detection
- Advanced filtering by severity tiers, event types
- Result ranking and relevance scoring
- Natural language to Elasticsearch query translation

**Specialized Capabilities**:

**Geospatial Search**:
- H3 hexagon-based queries
- Distance-based searches (surrounding areas)
- Heat map generation from alert density
- Regional aggregation (state/district level)

**Temporal Analysis**:
- Time-series pattern detection
- Seasonal trend analysis
- Event frequency analysis
- Alert progression tracking

**Severity & Impact Analysis**:
- Tier-based filtering (WATCH/WARNING/EMERGENCY)
- FRP (Fire Radiative Power) analysis
- Weather impact correlation
- Spread prediction models

**Output Interface**:
- Structured search results with metadata
- Geospatial coordinates and boundaries
- Temporal context and progression
- Confidence intervals and uncertainty

### **System Architecture**

```
User Query
    ↓
Query Planning Agent
    ↓ (Structured Plan)
Data Execution Agent
    ├─ Kafka Stream Consumers
    └─ Elasticsearch Queries
    ↓ (Aggregated Data)
Search Agent
    ↓ (Optimized Results)
Dashboard UI
```

### **Data Flow & Integration**

**1. Stream Consumption**
- Continuous monitoring of Kafka topics via existing `api.py` infrastructure
- Real-time enrichment using StreamProcessor class
- In-memory indexing for fast lookups

**2. Elasticsearch Integration**
- Utilize existing `api.py` `/api/search` endpoint
- Custom index mappings for fast geospatial queries
- Secondary indexing for temporal queries

**3. Cohere API Integration**
- Query Planning: Natural language understanding
- Data Execution: Insight generation from aggregated data
- Search Agent: Contextual query formulation

### **Query Types & Examples**

**Temporal Queries**:
- "What were the fire incidents in Delhi last week?"
- "Trend analysis of fire frequency in June 2024"
- "Compare fire activity between this year and last year"

**Geospatial Queries**:
- "Find all active fires within 50km of Mumbai"
- "Heat map of fire alerts in forested areas"
- "Regional analysis of fire distribution by state"

**Severity-based Queries**:
- "List all EMERGENCY tier alerts from the past 24 hours"
- "Analysis of factors contributing to WARNING level events"
- "Predictive analysis based on current weather conditions"

**Multi-source Queries**:
- "Correlate satellite thermal readings with weather patterns for fire prediction"
- "Analyze the relationship between wind speed and fire spread rate"
- "Compare ML predictions with actual fire occurrences"

### **Technical Implementation**

**Dependencies**:
- Cohere Python SDK (`pip install cohere`)
- Existing Kafka/Elasticsearch infrastructure
- FastAPI for API endpoints (extend `api.py`)
- Async processing for real-time responses

**Configuration**:
- Cohere API key management
- Kafka connection parameters
- Elasticsearch indexing strategies
- Query timeout and caching configuration

**Performance Considerations**:
- Query planning for optimal resource usage
- Data caching for frequent queries
- Parallel processing for multi-source queries
- Rate limiting and timeout handling

### **Development Roadmap**

**Phase 1: Foundation**
- Set up Cohere API integration
- Implement basic query parsing
- Connect to existing Kafka/Elasticsearch
- Build simple query-response pipeline

**Phase 2: Advanced Features**
- Implement three-agent architecture
- Add geospatial query capabilities
- Build temporal analysis modules
- Add natural language query generation

**Phase 3: Optimization**
- Implement caching strategies
- Add query optimization
- Build monitoring and analytics
- Add user feedback loops

### **Key Benefits**

1. **Real-time Intelligence**: Leverage existing streaming infrastructure for up-to-the-minute insights
2. **Specialized Expertise**: Each agent focuses on its specific domain
3. **Scalable Architecture**: Can be extended with additional data sources
4. **Intelligent Query Handling**: Natural language understanding with structured results
5. **Historical Context**: Combines real-time streams with historical Elasticsearch data

### **Expected Outputs**

- Real-time fire intelligence dashboard
- Interactive query interface
- Automated report generation
- Predictive analytics capabilities
- Historical trend analysis

This architecture leverages your existing Kafka/Elasticsearch infrastructure while adding AI-powered query understanding and response capabilities through specialized Cohere agents. The system can evolve from simple question-answering to sophisticated fire intelligence analytics.