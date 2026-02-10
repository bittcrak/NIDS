#!/bin/bash
# Network Logger Client Setup Script
# Sets up and runs the network logger to stream logs every 15 seconds

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
KAFKA_HOST="${KAFKA_HOST:-localhost:9092}"
INTERVAL=15
LOG_FILE="$SCRIPT_DIR/network_logger.log"

echo "=========================================="
echo "Network Logger Client Setup"
echo "=========================================="

# Check if Python is installed
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 is not installed. Please install Python 3.8 or higher."
    exit 1
fi

echo "✓ Python found: $(python3 --version)"

# Check if pip is installed
if ! command -v pip3 &> /dev/null; then
    echo "❌ pip3 is not installed. Please install pip3."
    exit 1
fi

echo "✓ pip3 found"

# Create virtual environment if it doesn't exist
if [ ! -d "$PROJECT_ROOT/venv" ]; then
    echo ""
    echo "🐍 Creating virtual environment..."
    python3 -m venv "$PROJECT_ROOT/venv"
    echo "✓ Virtual environment created"
fi

# Activate virtual environment
echo ""
echo "🔄 Activating virtual environment..."
source "$PROJECT_ROOT/venv/bin/activate"
echo "✓ Virtual environment activated"

# Install dependencies
echo ""
echo "📦 Installing dependencies..."
pip install -q --upgrade pip
pip install -q -r "$PROJECT_ROOT/requirements.txt"
echo "✓ Dependencies installed"

# Check if Kafka is accessible
echo ""
echo "🔍 Checking Kafka connection..."
if timeout 5 bash -c "cat < /dev/null > /dev/tcp/${KAFKA_HOST%:*}/${KAFKA_HOST#*:}" 2>/dev/null; then
    echo "✓ Kafka is accessible at $KAFKA_HOST"
else
    echo "⚠️  Warning: Cannot connect to Kafka at $KAFKA_HOST"
    echo "   Make sure Kafka is running before starting the logger"
    echo "   Run: ./setup_kafka.sh"
fi

# Check if running as root or with network access
if [ "$EUID" -ne 0 ] && [ ! -r /proc/net/dev ]; then
    echo ""
    echo "⚠️  Warning: May need elevated privileges to read network statistics"
    echo "   If the logger fails, try running with sudo"
fi

echo ""
echo "=========================================="
echo "✅ Client Setup Complete!"
echo "=========================================="
echo "Configuration:"
echo "  Kafka Host: $KAFKA_HOST"
echo "  Interval: ${INTERVAL}s (delta values)"
echo "  Log File: $LOG_FILE"
echo ""
echo "The client will:"
echo "  1. Register with IDS server"
echo "  2. Get assigned a dedicated topic"
echo "  3. Stream network traffic deltas every ${INTERVAL}s"
echo ""

# Ask user if they want to start the logger
read -p "Start network logger now? (y/n): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo ""
    echo "🚀 Starting network logger..."
    echo "   Press Ctrl+C to stop"
    echo ""
    
    # Run the logger
    python3 "$SCRIPT_DIR/network_logger.py" \
        --kafka-host "$KAFKA_HOST" \
        --interval "$INTERVAL" 2>&1 | tee "$LOG_FILE"
else
    echo ""
    echo "To start the logger manually, run:"
    echo "  source $PROJECT_ROOT/venv/bin/activate"
    echo "  python3 $SCRIPT_DIR/network_logger.py --kafka-host $KAFKA_HOST --interval $INTERVAL"
    echo ""
    echo "Or run in background:"
    echo "  nohup python3 $SCRIPT_DIR/network_logger.py --kafka-host $KAFKA_HOST --interval $INTERVAL > $LOG_FILE 2>&1 &"
    echo ""
fi
