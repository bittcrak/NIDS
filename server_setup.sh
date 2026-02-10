#!/bin/bash
# Complete IDS Server Setup Script
# Sets up Kafka (KRaft mode), SQLite database, and starts the IDS server with dashboard

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Kafka configuration
KAFKA_VERSION="3.6.1"
SCALA_VERSION="2.13"
KAFKA_DIR="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"
KAFKA_DOWNLOAD_URL="https://downloads.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_DIR}.tgz"
KAFKA_HOME="$SCRIPT_DIR/${KAFKA_DIR}"
KAFKA_DATA_DIR="$SCRIPT_DIR/kafka-data"
REGISTRATION_TOPIC="client-registration"

# Server configuration
KAFKA_HOST="${KAFKA_HOST:-localhost:9092}"
DB_PATH="$SCRIPT_DIR/ids_data.db"

echo "=========================================="
echo "IDS Server Complete Setup"
echo "=========================================="

# ============================================
# STEP 1: Check Prerequisites
# ============================================
echo ""
echo "📋 Checking prerequisites..."

# Check Java
if ! command -v java &> /dev/null; then
    echo "❌ Java is not installed. Please install Java 11 or higher."
    echo "   Ubuntu/Debian: sudo apt install openjdk-11-jdk"
    echo "   RHEL/CentOS: sudo yum install java-11-openjdk"
    exit 1
fi
echo "✓ Java found: $(java -version 2>&1 | head -n 1)"

# Check Python
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 is not installed. Please install Python 3.8 or higher."
    exit 1
fi
echo "✓ Python found: $(python3 --version)"

# Check pip
if ! command -v pip3 &> /dev/null; then
    echo "❌ pip3 is not installed. Please install pip3."
    exit 1
fi
echo "✓ pip3 found"

# ============================================
# STEP 2: Setup Kafka
# ============================================
echo ""
echo "=========================================="
echo "Setting up Kafka (KRaft Mode)"
echo "=========================================="

# Download Kafka if not already present
if [ ! -d "$KAFKA_DIR" ]; then
    echo ""
    echo "📥 Downloading Kafka ${KAFKA_VERSION}..."
    wget -q --show-progress "$KAFKA_DOWNLOAD_URL" -O kafka.tgz
    
    echo "📦 Extracting Kafka..."
    tar -xzf kafka.tgz
    rm kafka.tgz
    echo "✓ Kafka extracted to $KAFKA_DIR"
else
    echo "✓ Kafka already downloaded"
fi

# Create data directory
mkdir -p "$KAFKA_DATA_DIR/logs"
echo "✓ Created data directory: $KAFKA_DATA_DIR"

# Generate cluster UUID for KRaft
echo ""
echo "🔑 Generating cluster UUID..."
CLUSTER_UUID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
echo "✓ Cluster UUID: $CLUSTER_UUID"

# Configure KRaft mode
echo ""
echo "⚙️  Configuring KRaft mode..."
cat > "$KAFKA_HOME/config/kraft/server.properties" << EOF
# KRaft mode configuration
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093

# Listeners
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT

# Log directories
log.dirs=$KAFKA_DATA_DIR/logs

# Log retention
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000

# Topic auto-creation
auto.create.topics.enable=true

# Other settings
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
num.partitions=1
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
EOF

echo "✓ Configuration file created"

# Format storage
echo ""
echo "💾 Formatting storage..."
"$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_UUID" -c "$KAFKA_HOME/config/kraft/server.properties"
echo "✓ Storage formatted"

# Start Kafka
echo ""
echo "🚀 Starting Kafka server..."
"$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_HOME/config/kraft/server.properties"

# Wait for Kafka to start
echo "⏳ Waiting for Kafka to start..."
sleep 10

# Check if Kafka is running
if pgrep -f "kafka.Kafka" > /dev/null; then
    echo "✓ Kafka is running"
else
    echo "❌ Kafka failed to start. Check logs at $KAFKA_DATA_DIR/logs"
    exit 1
fi

# Create registration topic
echo ""
echo "📝 Creating registration topic: $REGISTRATION_TOPIC"
"$KAFKA_HOME/bin/kafka-topics.sh" --create \
    --topic "$REGISTRATION_TOPIC" \
    --bootstrap-server localhost:9092 \
    --partitions 1 \
    --replication-factor 1 \
    --if-not-exists

echo "✓ Registration topic created"
echo "   Client-specific topics will be auto-created on registration"

# ============================================
# STEP 3: Setup Python Environment
# ============================================
echo ""
echo "=========================================="
echo "Setting up Python Environment"
echo "=========================================="

# Create virtual environment if it doesn't exist
if [ ! -d "$SCRIPT_DIR/venv" ]; then
    echo ""
    echo "🐍 Creating virtual environment..."
    python3 -m venv "$SCRIPT_DIR/venv"
    echo "✓ Virtual environment created"
else
    echo "✓ Virtual environment already exists"
fi

# Activate virtual environment
echo ""
echo "🔄 Activating virtual environment..."
source "$SCRIPT_DIR/venv/bin/activate"

# Install dependencies
echo ""
echo "📦 Installing dependencies..."
pip install -q --upgrade pip
pip install -q -r "$SCRIPT_DIR/requirements.txt"
echo "✓ Dependencies installed"

# ============================================
# STEP 4: Initialize SQLite Database
# ============================================
echo ""
echo "=========================================="
echo "Initializing SQLite Database"
echo "=========================================="

python3 << EOF
import sqlite3
import os

db_path = "$DB_PATH"

# Create database and tables
conn = sqlite3.connect(db_path)
cursor = conn.cursor()

# Clients table
cursor.execute('''
CREATE TABLE IF NOT EXISTS clients (
    client_id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    topic TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    is_active INTEGER DEFAULT 1
)
''')

# Network logs table
cursor.execute('''
CREATE TABLE IF NOT EXISTS network_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_id TEXT NOT NULL,
    interface TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    rx_bytes INTEGER,
    rx_packets INTEGER,
    rx_errors INTEGER,
    rx_drop INTEGER,
    tx_bytes INTEGER,
    tx_packets INTEGER,
    tx_errors INTEGER,
    tx_drop INTEGER,
    is_anomaly INTEGER DEFAULT 0,
    anomaly_score REAL,
    FOREIGN KEY (client_id) REFERENCES clients(client_id)
)
''')

# Create index for faster queries
cursor.execute('''
CREATE INDEX IF NOT EXISTS idx_logs_client_timestamp 
ON network_logs(client_id, timestamp)
''')

cursor.execute('''
CREATE INDEX IF NOT EXISTS idx_logs_anomaly 
ON network_logs(client_id, is_anomaly)
''')

# Anomalies table (for quick access to anomalies)
cursor.execute('''
CREATE TABLE IF NOT EXISTS anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_id TEXT NOT NULL,
    interface TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    rx_bytes INTEGER,
    rx_packets INTEGER,
    rx_errors INTEGER,
    rx_drop INTEGER,
    tx_bytes INTEGER,
    tx_packets INTEGER,
    tx_errors INTEGER,
    tx_drop INTEGER,
    anomaly_score REAL,
    detected_at TEXT NOT NULL,
    FOREIGN KEY (client_id) REFERENCES clients(client_id)
)
''')

# Model training status table
cursor.execute('''
CREATE TABLE IF NOT EXISTS model_status (
    client_id TEXT PRIMARY KEY,
    model_type TEXT NOT NULL,
    is_trained INTEGER DEFAULT 0,
    training_samples INTEGER DEFAULT 0,
    trained_at TEXT,
    FOREIGN KEY (client_id) REFERENCES clients(client_id)
)
''')

conn.commit()
conn.close()

print(f"✓ Database initialized: {db_path}")
print("✓ Created tables: clients, network_logs, anomalies, model_status")
EOF

# ============================================
# STEP 5: Start IDS Server & Dashboard
# ============================================
echo ""
echo "=========================================="
echo "✅ Setup Complete!"
echo "=========================================="
echo "Configuration:"
echo "  Kafka: localhost:9092"
echo "  Database: $DB_PATH"
echo "  Registration Topic: $REGISTRATION_TOPIC"
echo ""
echo "Next steps:"
echo "  1. Dashboard will start at: http://localhost:8501"
echo "  2. Start client(s) with: ./client/setup_client.sh"
echo ""
echo "Useful commands:"
echo "  Stop Kafka:  ./stop_kafka.sh"
echo "  View Kafka logs: tail -f $KAFKA_DATA_DIR/logs/server.log"
echo "  List topics: $KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092"
echo ""
echo "=========================================="
echo "🚀 Starting IDS Server & Dashboard"
echo "=========================================="
echo "Press Ctrl+C to stop"
echo ""

# Start Streamlit dashboard with unified server
streamlit run "$SCRIPT_DIR/ids/server.py"
