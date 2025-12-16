#!/bin/bash

echo "Stopping Speech Analytics Lambda Architecture..."

# Stop Kafka producer
pkill -f "kafka-producer-1.0.0.jar"

# Stop Spark jobs
docker exec spark-master pkill -f "SpeechStreamingProcessor"

# Stop Docker services
docker-compose down
docker volume rm $(docker volume ls -qf "name=lambda-speech")
docker volume prune -f

echo "All services stopped."
