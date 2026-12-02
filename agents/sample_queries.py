"""
Sample queries for the Fire Intelligence Multi-Agent System.

This module contains example queries that demonstrate the different capabilities
of the three specialized agents in the multi-agent system.
"""

SAMPLE_QUERIES = [
    {
        "query": "What were the fire incidents in Delhi last week?",
        "category": "temporal",
        "description": "Temporal analysis for Delhi region",
        "complexity": "medium",
        "estimated_time_ms": 1500,
        "expected_data_sources": ["wildfire.alerts", "wildfire.predictions"],
        "expected_result_type": "historical_analysis"
    },
    {
        "query": "Find all active fires within 50km of Mumbai",
        "category": "spatial",
        "description": "Geospatial search around Mumbai",
        "complexity": "high",
        "estimated_time_ms": 2000,
        "expected_data_sources": ["wildfire.raw", "wildfire.weather", "wildfire.features"],
        "expected_result_type": "spatial_search"
    },
    {
        "query": "List all EMERGENCY tier alerts from the past 24 hours",
        "category": "severity",
        "description": "Severity-based filtering for EMERGENCY alerts",
        "complexity": "medium",
        "estimated_time_ms": 1200,
        "expected_data_sources": ["wildfire.alerts"],
        "expected_result_type": "alert_filtering"
    },
    {
        "query": "Correlate satellite thermal readings with weather patterns for fire prediction",
        "category": "multi_source",
        "description": "Multi-source analysis combining satellite and weather data",
        "complexity": "complex",
        "estimated_time_ms": 3000,
        "expected_data_sources": ["wildfire.raw", "wildfire.weather", "wildfire.features", "wildfire.predictions"],
        "expected_result_type": "cross_analysis"
    },
    {
        "query": "Trend analysis of fire frequency in June 2024",
        "category": "temporal",
        "description": "Monthly trend analysis",
        "complexity": "medium",
        "estimated_time_ms": 1800,
        "expected_data_sources": ["wildfire.alerts", "wildfire.predictions"],
        "expected_result_type": "trend_analysis"
    },
    {
        "query": "Heat map of fire alerts in forested areas",
        "category": "spatial",
        "description": "Density-based heat map generation",
        "complexity": "high",
        "estimated_time_ms": 2500,
        "expected_data_sources": ["wildfire.alerts", "wildfire.features"],
        "expected_result_type": "heat_map"
    },
    {
        "query": "Analysis of factors contributing to WARNING level events",
        "category": "analysis",
        "description": "Root cause analysis for WARNING tier alerts",
        "complexity": "complex",
        "estimated_time_ms": 2800,
        "expected_data_sources": ["wildfire.raw", "wildfire.weather", "wildfire.alerts"],
        "expected_result_type": "factor_analysis"
    },
    {
        "query": "Predictive analysis based on current weather conditions",
        "category": "prediction",
        "description": "Weather-based predictive modeling",
        "complexity": "complex",
        "estimated_time_ms": 3200,
        "expected_data_sources": ["wildfire.raw", "wildfire.weather", "wildfire.predictions"],
        "expected_result_type": "prediction"
    },
    {
        "query": "Compare fire activity between this year and last year",
        "category": "comparison",
        "description": "Year-over-year comparison",
        "complexity": "medium",
        "estimated_time_ms": 1900,
        "expected_data_sources": ["wildfire.alerts", "wildfire.predictions"],
        "expected_result_type": "comparison"
    },
    {
        "query": "Analyze the relationship between wind speed and fire spread rate",
        "category": "correlation",
        "description": "Correlation analysis between weather and fire behavior",
        "complexity": "complex",
        "estimated_time_ms": 3500,
        "expected_data_sources": ["wildfire.raw", "wildfire.weather"],
        "expected_result_type": "correlation_analysis"
    }
]

# Query templates for different scenarios
QUERY_TEMPLATES = {
    "temporal_analysis": {
        "prefix": "What were the fire incidents in",
        "time_range": "last week",
        "location": "Delhi",
        "suffix": "?"
    },
    "spatial_search": {
        "prefix": "Find all active fires within 50km of",
        "location": "Mumbai"
    },
    "severity_filter": {
        "prefix": "List all",
        "severity": "EMERGENCY",
        "time_range": "past 24 hours",
        "suffix": "alerts"
    },
    "multi_source": {
        "prefix": "Correlate satellite thermal readings with weather patterns for fire prediction"
    },
    "trend_analysis": {
        "prefix": "Trend analysis of fire frequency in",
        "time_range": "June 2024"
    }
}

# Natural language patterns for different query types
NL_PATTERNS = {
    "temporal": [
        "last week", "last month", "yesterday", "today", "recent",
        "trend", "frequency", "compared to", "between", "from"
    ],
    "spatial": [
        "within", "near", "around", "within 50km", "surrounding",
        "heat map", "density", "distribution", "location", "geospatial"
    ],
    "severity": [
        "tier", "severity", "level", "紧急", "warning", "alert", "紧急"
    ],
    "multi_source": [
        "correlate", "relationship", "between", "compare", "combined",
        "multiple", "different sources", "sources"
    ]
}

# Expected response formats for different query types
EXPECTED_RESPONSES = {
    "temporal_analysis": {
        "format": "tabular",
        "fields": ["date", "incident_count", "severity_distribution"],
        "visualization": "line_chart"
    },
    "spatial_search": {
        "format": "geospatial",
        "fields": ["location", "coordinates", "alert_count", "severity"],
        "visualization": "heat_map"
    },
    "severity_filter": {
        "format": "filtered_list",
        "fields": ["alert_id", "timestamp", "severity", "location", "frp_mw"],
        "visualization": "bar_chart"
    },
    "multi_source": {
        "format": "correlation_matrix",
        "fields": ["correlation_coefficient", "p_value", "relationship_strength"],
        "visualization": "scatter_plot"
    }
}

if __name__ == "__main__":
    # Print sample queries for demonstration
    print("🔥 Fire Intelligence Multi-Agent System - Sample Queries")
    print("=" * 80)
    
    print(f"\n📋 Total sample queries: {len(SAMPLE_QUERIES)}")
    print(f"\n🎯 Query categories:")
    categories = {}
    for query in SAMPLE_QUERIES:
        category = query["category"]
        categories[category] = categories.get(category, 0) + 1
        print(f"   • {category}: {categories[category]}")
    
    print(f"\n📊 Average query complexity: {sum(q['complexity'] for q in SAMPLE_QUERIES) / len(SAMPLE_QUERIES):.1f}")
    
    print(f"\n⏱️  Average estimated processing time: {sum(q['estimated_time_ms'] for q in SAMPLE_QUERIES) / len(SAMPLE_QUERIES):.0f}ms")
    
    print(f"\n🔍 Expected result types:")
    result_types = {}
    for query in SAMPLE_QUERIES:
        result_type = query["expected_result_type"]
        result_types[result_type] = result_types.get(result_type, 0) + 1
        print(f"   • {result_type}: {result_types[result_type]}")
    
    print(f"\n💡 Usage:")
    print(f"   • Use these queries to test the agent system")
    print(f"   • Modify queries to test different scenarios")
    print(f"   • Combine queries for complex multi-agent workflows")
    print(f"   • Reference NL_PATTERNS for query type classification")
    print(f"   • Use EXPECTED_RESPONSES for response format validation")