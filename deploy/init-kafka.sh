#!/bin/bash
set -e

echo "Waiting for Kafka to be ready..."
sleep 5

echo "Creating topics..."

kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders.events \
  --partitions 3 \
  --replication-factor 1

kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders.dlq \
  --partitions 1 \
  --replication-factor 1

echo "Topics created:"
kafka-topics --bootstrap-server kafka:29092 --list

echo "Kafka init complete!"
