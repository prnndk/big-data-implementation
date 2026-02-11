#!/bin/bash
# Register Debezium PostgreSQL connector
# Run this after Kafka Connect is up and healthy

echo "Waiting for Kafka Connect to be ready..."
until curl -s http://localhost:8083/connectors > /dev/null 2>&1; do
  echo "  Kafka Connect not ready yet, retrying in 5s..."
  sleep 5
done

echo "Registering Debezium PostgreSQL connector..."
curl -X POST \
  http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @"$(dirname "$0")/register-connector.json"

echo ""
echo "Connector registered. Checking status..."
sleep 3
curl -s http://localhost:8083/connectors/bpjs-pg-connector/status | python3 -m json.tool

echo ""
echo "Done! CDC is now active."
