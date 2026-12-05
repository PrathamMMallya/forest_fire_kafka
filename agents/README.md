# 🔥 Fire Intelligence Multi-Agent System

Three specialized Cohere agents that provide intelligent query answering
and real-time fire intelligence analysis for the ISRO MOSDAC Wildfire Monitor.

## Overview

This system implements a three-agent architecture for processing natural language queries
about wildfire data from the Kafka streaming pipeline:

1. **Query Planning Agent** - Orchestrator that parses user queries and plans data gathering strategies
2. **Data Execution Agent** - Information gatherer that executes query plans and aggregates data from multiple sources
3. **Search Agent** - Database interface that provides specialized geospatial and temporal search capabilities

## Architecture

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
Dashboard UI / Fire Intelligence API
```

## Quick Start

### Prerequisites

1. **Install Python dependencies**:
   ```bash
   pip install -r agents/requirements.txt
   ```

2. **Set up Cohere API key**:
   ```bash
   export COHERE_API_KEY="your_cohere_api_key_here"
   ```

3. **Start the agent loop**:
   ```bash
   python -m agents.agent_loop
   ```

### Docker Deployment

Use the provided Docker configuration:

```bash
# Start with Docker Compose
DOCKER_SERVICES="app,agents" docker compose -f deploy/docker-compose.yml --profile app --profile agents up -d

# Check agent status
DOCKER_SERVICES="app,agents" docker compose -f deploy/docker-compose.yml --profile app --profile agents ps

# View logs
DOCKER_SERVICES="app,agents" docker compose -f deploy/docker-compose.yml --profile app --profile agents logs agents
```

## API Endpoints

The agent loop provides a comprehensive API interface:

### Main Query Processing

**POST /query**
```json
{
  "query": "What were the fire incidents in Delhi last week?",
  "conversation_id": "optional-session-id",
  "streaming": false
}
```

**Response**:
```json
{
  "query_id": "query_1640992000_123",
  "conversation_id": "optional-session-id",
  "query": "What were the fire incidents in Delhi last week?",
  "processing_time_ms": 2450,
  "agents_involved": ["QueryPlanningAgent", "DataExecutionAgent", "SearchAgent"],
  "final_response": {
    "response_text": "Based on the analysis of your query...",
    "context_summary": {...},
    "key_insights": [...],
    "recommendations": [...]
  },
  "timestamp": "2024-01-01T12:00:00Z"
}
```

### Streaming Queries

**POST /query** with `streaming: true`
Returns Server-Sent Events (SSE) stream with processing updates:

```

event: started
data: {"query_id": "stream_1640992000", "status": "processing"}

event: planning
data: {"stage": "QueryPlanningAgent", "status": "analyzing"}

event: planning_complete
data: {"stage": "QueryPlanningAgent", "status": "completed", "plan_steps": 5}

event: executing
data: {"stage": "DataExecutionAgent", "status": "processing_data"}

event: executing_complete
data: {"stage": "DataExecutionAgent", "status": "completed", "data_sources": ["wildfire.alerts", "wildfire.predictions"]}

event: searching
data: {"stage": "SearchAgent", "status": "querying_elasticsearch"}

event: searching_complete
data: {"stage": "SearchAgent", "status": "completed", "total_hits": 47}

event: completed
data: {"status": "completed", "final_response": {...}}
```

### Conversation Management

**GET /conversation/{conversation_id}/history**
Retrieve conversation history for context retention:

**DELETE /conversation/{conversation_id}**
Clear conversation history:

### Health Monitoring

**GET /health**
Service health check with agent status:

**GET /**
Service information and available endpoints.

## Agent Specifications

### Query Planning Agent

**Purpose**: Natural language understanding and query planning

**Capabilities**:
- Query intent classification (temporal, spatial, severity-based, multi-source)
- Automatic extraction of temporal ranges and geographic scopes
- Structured execution plan generation
- Resource requirement validation
- Complex query decomposition

**Input Sources**:
- User natural language queries
- Available data schema (15 fire features, H3 indexing)
- System resource constraints

**Output**:
- Structured query plans with SQL/ES queries
- Required data filters and time ranges
- Estimated response time and confidence level
- Fallback strategies for incomplete data

### Data Execution Agent

**Purpose**: Data aggregation and enrichment from multiple sources

**Data Source Access**:
- **Kafka Streams**: `wildfire.raw`, `wildfire.weather`, `wildfire.features`, `wildfire.predictions`, `wildfire.alerts`, `wildfire.dlq`
- **Elasticsearch**: `wildfire-alerts` index with geospatial and temporal queries

**Processing Capabilities**:
- Real-time stream data consumption
- Temporal and spatial data joins
- Data quality validation and caching
- Cross-correlation analysis
- ML-based insight generation

**Output Format**:
- Structured JSON with temporal ordering
- Geospatially referenced data (lat/lon + H3 indices)
- Confidence scores and uncertainty quantification
- Data quality indicators

### Search Agent

**Purpose**: Specialized geospatial and temporal search interface

**Specialized Capabilities**:
- **Geospatial Search**: H3 hexagon-based queries, distance-based searches, heat map generation
- **Temporal Analysis**: Time-series pattern detection, seasonal trends, event frequency analysis
- **Severity Analysis**: Tier-based filtering, FRP analysis, weather impact correlation
- **Result Ranking**: Advanced relevance scoring and result optimization

**Search Features**:
- Natural language to Elasticsearch query translation
- Advanced geospatial filtering using Uber H3 indexing
- Multi-source query optimization
- Result aggregation and faceting

## Query Types Supported

### Temporal Queries
- "What were the fire incidents in Delhi last week?"
- "Trend analysis of fire frequency in June 2024"
- "Compare fire activity between this year and last year"

### Geospatial Queries
- "Find all active fires within 50km of Mumbai"
- "Heat map of fire alerts in forested areas"
- "Regional analysis of fire distribution by state"

### Severity-based Queries
- "List all EMERGENCY tier alerts from the past 24 hours"
- "Analysis of factors contributing to WARNING level events"
- "Predictive analysis based on current weather conditions"

### Multi-source Queries
- "Correlate satellite thermal readings with weather patterns for fire prediction"
- "Analyze the relationship between wind speed and fire spread rate"
- "Compare ML predictions with actual fire occurrences"

## Integration with Existing Pipeline

The agents integrate seamlessly with the existing ISRO MOSDAC Wildfire Monitor:

### Kafka Integration
- Real-time consumption from `wildfire.raw`, `wildfire.weather`, `wildfire.predictions`, `wildfire.alerts`
- Stream processing using Kafka consumer groups
- In-memory data caching for fast lookup

### Elasticsearch Integration
- Advanced geospatial queries using H3 indexing
- Full-text search for alert messages and region names
- Aggregated indexing for fast analytics

### FastAPI Integration
- REST API endpoints for query processing
- Server-Sent Events for streaming responses
- Conversation context management
- Health monitoring and metrics

## Development

### Running Locally

1. **Ensure all dependencies are installed**:
   ```bash
   pip install -r agents/requirements.txt
   ```

2. **Set up environment variables**:
   ```bash
   export COHERE_API_KEY="your_api_key"
   export KAFKA_BOOTSTRAP="localhost:9092"
   export ES_URL="http://localhost:9200"
   ```

3. **Start the agents**:
   ```bash
   python -m agents.agent_loop
   ```

### Testing

Run unit tests for each agent:

```bash
pytest agents/ -v
```

### Configuration

Configuration options are managed through environment variables:

- `COHERE_API_KEY`: Cohere API key for LLM processing
- `KAFKA_BOOTSTRAP`: Kafka bootstrap servers
- `ES_URL`: Elasticsearch endpoint
- `PORT`: Agent loop server port (default: 8000)
- `LOG_LEVEL`: Logging level (default: INFO)

## Monitoring and Observability

The agent system includes:

- **Health monitoring**: Service health checks
- **Performance metrics**: Query processing times and resource usage
- **Logging**: Structured logging for debugging and monitoring
- **Prometheus metrics**: Exportable metrics for monitoring systems

## Security Considerations

- API keys are managed through environment variables
- All external API calls use HTTPS where available
- Input validation and sanitization for all user queries
- Rate limiting for API endpoints
- Request logging for audit trails

## Future Enhancements

1. **Additional data sources**: Integration with satellite imagery, social media, weather APIs
2. **Advanced ML models**: Custom fire prediction models using deep learning
3. **Real-time analytics**: Streaming analytics for immediate insights
4. **User feedback loops**: Continuous improvement through user interaction
5. **Multi-language support**: Query processing in multiple languages

## Support

For issues and questions:
- Check the repository documentation
- Review agent logs for debugging
- Use the health endpoints for service status
- Consult the API documentation for integration

---

*Generated as part of the ISRO MOSDAC Wildfire Monitor Multi-Agent System*