#!/bin/bash

echo "============================================"
echo "Submitting Spark Streaming Job"
echo "============================================"

# Submit the Spark job
docker exec -d spark-master /spark/bin/spark-submit \
  --class com.speech.streaming.SpeechStreamingProcessor \
  --master spark://spark-master:7077 \
  --packages com.datastax.spark:spark-cassandra-connector_2.12:3.4.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.spark:spark-avro_2.12:3.3.0,io.confluent:kafka-avro-serializer:7.5.0 \
  --repositories https://packages.confluent.io/maven/ \
  --conf spark.cassandra.connection.host=cassandra \
  --conf spark.executor.memory=2g \
  --conf spark.driver.memory=2g \
  /app/spark-processor-1.0.0.jar

echo ""
echo "✓ Spark job submitted in background"
echo "Wait 30 seconds for data to flow, then run: bash scripts/query-data.sh"
echo ""
echo "To monitor Spark UI: http://localhost:8080"
echo "============================================"
