#!/bin/bash

echo "============================================"
echo "Cassandra Data Query Script"
echo "============================================"

# Apply schema first if not already applied
echo "Step 1: Ensuring Cassandra schema is created..."
docker exec -i cassandra cqlsh -e "CREATE KEYSPACE IF NOT EXISTS speech_analytics WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};"
docker exec -i cassandra cqlsh < docker/schema.cql 2>/dev/null || echo "Schema already exists or partially created"

echo ""
echo "Step 2: Querying data from Cassandra..."
echo ""

# Query utterances count
echo "=== Total Utterances ==="
docker exec cassandra cqlsh -e "SELECT COUNT(*) FROM speech_analytics.utterances;"
echo ""

# Query latest 10 utterances
echo "=== Latest 10 Utterances ==="
docker exec cassandra cqlsh -e "SELECT utterance_id, text, speaker, duration_seconds, speaking_rate, timestamp FROM speech_analytics.utterances LIMIT 10;"
echo ""

# Query speech metrics
echo "=== Speech Metrics ==="
docker exec cassandra cqlsh -e "SELECT COUNT(*) as total_metrics FROM speech_analytics.speech_metrics;"
echo ""

# Query sustainability keywords
echo "=== Top Sustainability Keywords ==="
docker exec cassandra cqlsh -e "SELECT keyword, total_count FROM speech_analytics.sustainability_keywords LIMIT 20;"
echo ""

# Query aggregated stats
echo "=== Aggregated Statistics ==="
docker exec cassandra cqlsh -e "SELECT batch_id, total_utterances, avg_duration, avg_speaking_rate FROM speech_analytics.aggregated_stats LIMIT 5;"
echo ""

echo "============================================"
echo "Query completed!"
echo "============================================"
