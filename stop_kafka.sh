#!/bin/bash
# Stop Kafka Server Script

set -e

KAFKA_VERSION="3.6.1"
SCALA_VERSION="2.13"
KAFKA_DIR="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"
KAFKA_HOME="$(pwd)/${KAFKA_DIR}"

echo "=========================================="
echo "Stopping Kafka Server"
echo "=========================================="

if [ ! -d "$KAFKA_DIR" ]; then
    echo "❌ Kafka directory not found: $KAFKA_DIR"
    echo "   Kafka may not be installed or is in a different location"
    exit 1
fi

# Stop Kafka
echo "🛑 Stopping Kafka..."
"$KAFKA_HOME/bin/kafka-server-stop.sh"

# Wait for process to stop
echo "⏳ Waiting for Kafka to stop..."
sleep 5

# Check if Kafka is still running
if pgrep -f "kafka.Kafka" > /dev/null; then
    echo "⚠️  Kafka is still running. Force killing..."
    pkill -9 -f "kafka.Kafka"
    sleep 2
fi

if ! pgrep -f "kafka.Kafka" > /dev/null; then
    echo "✓ Kafka stopped successfully"
else
    echo "❌ Failed to stop Kafka"
    exit 1
fi

echo ""
echo "=========================================="
echo "✅ Kafka Stopped"
echo "=========================================="
