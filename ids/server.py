#!/usr/bin/env python3
"""
Unified IDS Server with Web Dashboard, Client Registration, and SQLite Persistence
"""
import streamlit as st
import pandas as pd
import json
import time
import os
from datetime import datetime
from collections import deque, defaultdict
from pykafka import KafkaClient
from models import AnomalyDetector
from db import get_database
import threading


class IDSServer:
    def __init__(self, kafka_host='localhost:9092', db_path='ids_data.db'):
        self.kafka_host = kafka_host
        self.db_path = db_path
        self.db = get_database(db_path)
        self.client = None
        self.registration_topic = 'client-registration'
        
        # Client management
        self.registered_clients = {}  # {client_id: {hostname, topic, last_seen}}
        self.client_detectors = {}  # {client_id: AnomalyDetector}
        self.client_logs = defaultdict(lambda: deque(maxlen=100))
        self.client_anomalies = defaultdict(lambda: deque(maxlen=50))
        self.client_training_buffers = defaultdict(lambda: deque(maxlen=100))
        self.client_stats = defaultdict(lambda: {'total_logs': 0, 'total_anomalies': 0, 'is_trained': False})
        
        # Server state
        self.is_running = False
        self.consumer_thread = None
        
        # Load existing clients from database
        self.load_clients_from_db()
    
    def load_clients_from_db(self):
        """Load registered clients from database on startup"""
        try:
            clients = self.db.get_all_clients(active_only=True)
            
            for client in clients:
                client_id = client['client_id']
                self.registered_clients[client_id] = {
                    'hostname': client['hostname'],
                    'topic': client['topic'],
                    'registered_at': client['registered_at'],
                    'last_seen': client['last_seen']
                }
                
                # Initialize detector
                self.client_detectors[client_id] = AnomalyDetector(model_type='svm')
                
                # Load model status
                model_status = self.db.get_model_status(client_id)
                if model_status:
                    self.client_stats[client_id]['is_trained'] = bool(model_status['is_trained'])
                
                # Load stats
                self.client_stats[client_id]['total_logs'] = self.db.get_total_logs_count(client_id)
                self.client_stats[client_id]['total_anomalies'] = self.db.get_anomaly_count(client_id)
            
            if self.registered_clients:
                print(f"✓ Loaded {len(self.registered_clients)} clients from database")
                
        except Exception as e:
            print(f"Error loading clients from database: {e}")
        
    def initialize_kafka(self):
        """Initialize Kafka client and ensure registration topic exists"""
        try:
            self.client = KafkaClient(hosts=self.kafka_host)
            
            # Create registration topic if it doesn't exist
            if self.registration_topic.encode('utf-8') not in self.client.topics:
                # Note: Topic auto-creation should be enabled in Kafka config
                pass
            
            return True
        except Exception as e:
            st.error(f"Failed to connect to Kafka: {e}")
            return False
    
    def create_client_topic(self, client_id):
        """Create a dedicated topic for a client"""
        topic_name = f"client-{client_id}"
        try:
            # Topics are auto-created when first accessed if auto.create.topics.enable=true
            # For explicit creation, you'd use kafka-topics.sh or kafka-python library
            return topic_name
        except Exception as e:
            print(f"Error creating topic for {client_id}: {e}")
            return None
    
    def handle_client_registration(self, message):
        """Handle client registration requests"""
        try:
            data = json.loads(message.value.decode('utf-8'))
            client_id = data.get('client_id')
            hostname = data.get('hostname')
            
            if client_id and hostname:
                # Create dedicated topic for this client
                topic_name = self.create_client_topic(client_id)
                
                # Register client
                self.registered_clients[client_id] = {
                    'hostname': hostname,
                    'topic': topic_name,
                    'registered_at': datetime.now().isoformat(),
                    'last_seen': datetime.now().isoformat()
                }
                
                # Initialize detector for this client
                if client_id not in self.client_detectors:
                    self.client_detectors[client_id] = AnomalyDetector(model_type='svm')
                
                # Save to database
                self.db.register_client(client_id, hostname, topic_name)
                
                print(f"✓ Registered client: {client_id} ({hostname}) -> Topic: {topic_name}")
                return topic_name
        except Exception as e:
            print(f"Error handling registration: {e}")
        return None
    
    def process_client_logs(self, client_id, message):
        """Process logs from a specific client"""
        try:
            log_entry = json.loads(message.value.decode('utf-8'))
            log_entry['received_at'] = datetime.now().isoformat()
            
            stats = self.client_stats[client_id]
            stats['total_logs'] += 1
            
            detector = self.client_detectors[client_id]
            training_buffer = self.client_training_buffers[client_id]
            
            # Training phase
            if not stats['is_trained']:
                training_buffer.append(log_entry)
                if len(training_buffer) >= 50:
                    detector.train(list(training_buffer))
                    stats['is_trained'] = True
                    self.db.update_model_status(client_id, True, len(training_buffer))
                    print(f"✓ Model trained for client {client_id}")
            
            # Detection phase - Only save analyzed logs
            else:
                result = detector.predict(log_entry)
                log_entry['prediction'] = result
                
                is_anomaly = result and result['is_anomaly']
                anomaly_score = result.get('score') if result else None
                
                # Save analyzed log to database
                self.db.save_analyzed_log(client_id, log_entry, is_anomaly, anomaly_score)
                
                if is_anomaly:
                    stats['total_anomalies'] += 1
                    self.client_anomalies[client_id].append(log_entry)
                    # Save to anomalies table
                    self.db.save_anomaly(client_id, log_entry, anomaly_score)
                
                # Update daily statistics
                self.db.update_daily_statistics(client_id)
            
            self.client_logs[client_id].append(log_entry)
            
            # Update last seen
            if client_id in self.registered_clients:
                self.registered_clients[client_id]['last_seen'] = datetime.now().isoformat()
                
        except Exception as e:
            print(f"Error processing log from {client_id}: {e}")
    
    def consume_messages(self):
        """Background thread to consume messages from all client topics"""
        if not self.client:
            return
        
        # Consumer for registration topic
        reg_topic = self.client.topics[self.registration_topic.encode('utf-8')]
        reg_consumer = reg_topic.get_simple_consumer(consumer_timeout_ms=1000)
        
        # Consumers for client topics
        client_consumers = {}
        
        while self.is_running:
            try:
                # Check registration topic
                message = reg_consumer.consume(block=False)
                if message:
                    self.handle_client_registration(message)
                
                # Update client consumers
                for client_id, client_info in list(self.registered_clients.items()):
                    topic_name = client_info['topic']
                    if client_id not in client_consumers:
                        try:
                            topic = self.client.topics[topic_name.encode('utf-8')]
                            client_consumers[client_id] = topic.get_simple_consumer(consumer_timeout_ms=1000)
                        except Exception as e:
                            print(f"Error creating consumer for {client_id}: {e}")
                
                # Consume from client topics
                for client_id, consumer in list(client_consumers.items()):
                    try:
                        message = consumer.consume(block=False)
                        if message:
                            self.process_client_logs(client_id, message)
                    except Exception as e:
                        print(f"Error consuming from {client_id}: {e}")
                
                time.sleep(0.1)
                
            except Exception as e:
                print(f"Error in consume loop: {e}")
                time.sleep(1)
    
    def start(self):
        """Start the server"""
        if self.initialize_kafka():
            self.is_running = True
            self.consumer_thread = threading.Thread(target=self.consume_messages, daemon=True)
            self.consumer_thread.start()
            return True
        return False
    
    def stop(self):
        """Stop the server"""
        self.is_running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=5)


def render_dashboard(server):
    """Render the Streamlit dashboard"""
    st.set_page_config(
        page_title="Network IDS Dashboard",
        page_icon="🛡️",
        layout="wide"
    )
    
    st.title("🛡️ Network Intrusion Detection System")
    st.markdown("Real-time monitoring and anomaly detection")
    
    # Sidebar
    st.sidebar.header("Server Configuration")
    kafka_host = st.sidebar.text_input("Kafka Host", server.kafka_host)
    
    col1, col2 = st.sidebar.columns(2)
    start_btn = col1.button("▶️ Start")
    stop_btn = col2.button("⏹️ Stop")
    
    if start_btn and not server.is_running:
        if server.start():
            st.sidebar.success("Server started")
            st.rerun()
    
    if stop_btn and server.is_running:
        server.stop()
        st.sidebar.info("Server stopped")
        st.rerun()
    
    # Server status
    st.sidebar.divider()
    st.sidebar.subheader("Server Status")
    st.sidebar.write(f"Status: {'🟢 Running' if server.is_running else '🔴 Stopped'}")
    st.sidebar.write(f"Registered Clients: {len(server.registered_clients)}")
    
    # Main dashboard
    if not server.is_running:
        st.info("👆 Click 'Start' in the sidebar to begin monitoring")
        return
    
    # Registered clients overview
    st.header("📡 Registered Clients")
    
    if server.registered_clients:
        client_overview = []
        for client_id, info in server.registered_clients.items():
            stats = server.client_stats[client_id]
            client_overview.append({
                'Client ID': client_id,
                'Hostname': info['hostname'],
                'Topic': info['topic'],
                'Status': '✅ Trained' if stats['is_trained'] else f"📊 Training ({len(server.client_training_buffers[client_id])}/50)",
                'Total Logs': stats['total_logs'],
                'Anomalies': stats['total_anomalies'],
                'Last Seen': info['last_seen']
            })
        
        df_clients = pd.DataFrame(client_overview)
        st.dataframe(df_clients, use_container_width=True, hide_index=True)
    else:
        st.info("No clients registered yet. Start a client with: ./client/setup_client.sh")
    
    st.divider()
    
    # Client selector
    if server.registered_clients:
        selected_client = st.selectbox(
            "Select Client to Monitor",
            options=list(server.registered_clients.keys()),
            format_func=lambda x: f"{x} ({server.registered_clients[x]['hostname']})"
        )
        
        if selected_client:
            stats = server.client_stats[selected_client]
            
            # Client metrics
            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.metric("Total Logs", stats['total_logs'])
            with col2:
                st.metric("Anomalies", stats['total_anomalies'])
            with col3:
                anomaly_rate = (stats['total_anomalies'] / stats['total_logs'] * 100) if stats['total_logs'] > 0 else 0
                st.metric("Anomaly Rate", f"{anomaly_rate:.1f}%")
            with col4:
                st.metric("Model Status", "✅ Trained" if stats['is_trained'] else "📊 Training")
            
            st.divider()
            
            # Anomalies section
            st.subheader("🚨 Recent Anomalies")
            anomalies = list(server.client_anomalies[selected_client])
            
            if anomalies:
                anomaly_data = []
                for anomaly in anomalies[-10:]:
                    anomaly_data.append({
                        'Timestamp': anomaly.get('timestamp', 'N/A'),
                        'Interface': anomaly.get('interface', 'N/A'),
                        'RX Bytes': f"{anomaly.get('rx_bytes', 0):,}",
                        'TX Bytes': f"{anomaly.get('tx_bytes', 0):,}",
                        'RX Errors': anomaly.get('rx_errors', 0),
                        'TX Errors': anomaly.get('tx_errors', 0),
                        'Score': f"{anomaly['prediction']['score']:.4f}" if anomaly.get('prediction') and anomaly['prediction'].get('score') else 'N/A'
                    })
                
                df_anomalies = pd.DataFrame(anomaly_data)
                st.dataframe(df_anomalies, use_container_width=True, hide_index=True)
                
                # Latest anomaly details
                with st.expander("🔍 Latest Anomaly Details"):
                    latest = anomalies[-1]
                    col1, col2 = st.columns(2)
                    
                    with col1:
                        st.write("**Network Statistics:**")
                        st.write(f"- RX Bytes: {latest.get('rx_bytes', 0):,}")
                        st.write(f"- RX Packets: {latest.get('rx_packets', 0):,}")
                        st.write(f"- RX Errors: {latest.get('rx_errors', 0)}")
                        st.write(f"- RX Drop: {latest.get('rx_drop', 0)}")
                    
                    with col2:
                        st.write("**Transmission Statistics:**")
                        st.write(f"- TX Bytes: {latest.get('tx_bytes', 0):,}")
                        st.write(f"- TX Packets: {latest.get('tx_packets', 0):,}")
                        st.write(f"- TX Errors: {latest.get('tx_errors', 0)}")
                        st.write(f"- TX Drop: {latest.get('tx_drop', 0)}")
            else:
                st.info("No anomalies detected yet")
            
            st.divider()
            
            # Recent traffic
            st.subheader("📊 Recent Network Traffic")
            logs = list(server.client_logs[selected_client])
            
            if logs:
                traffic_data = []
                for log in logs[-20:]:
                    is_anomaly = log.get('prediction', {}).get('is_anomaly', False) if stats['is_trained'] else False
                    traffic_data.append({
                        'Timestamp': log.get('timestamp', 'N/A'),
                        'Interface': log.get('interface', 'N/A'),
                        'RX Bytes': f"{log.get('rx_bytes', 0):,}",
                        'TX Bytes': f"{log.get('tx_bytes', 0):,}",
                        'Status': '🚨 Anomaly' if is_anomaly else '✅ Normal'
                    })
                
                df_traffic = pd.DataFrame(traffic_data)
                st.dataframe(df_traffic, use_container_width=True, hide_index=True)
                
                # Traffic visualizations
                if stats['is_trained']:
                    col1, col2 = st.columns(2)
                    
                    with col1:
                        st.write("**Traffic by Interface**")
                        interface_counts = {}
                        for log in logs:
                            iface = log.get('interface', 'unknown')
                            interface_counts[iface] = interface_counts.get(iface, 0) + 1
                        st.bar_chart(interface_counts)
                    
                    with col2:
                        st.write("**Anomaly Distribution**")
                        normal_count = sum(1 for log in logs if not log.get('prediction', {}).get('is_anomaly', False))
                        anomaly_count = sum(1 for log in logs if log.get('prediction', {}).get('is_anomaly', False))
                        st.bar_chart({'Normal': normal_count, 'Anomaly': anomaly_count})
            else:
                st.info("Waiting for traffic data...")
    
    # Auto-refresh
    if server.is_running:
        time.sleep(2)
        st.rerun()


def main():
    # Initialize server in session state
    if 'server' not in st.session_state:
        st.session_state.server = IDSServer()
    
    render_dashboard(st.session_state.server)


if __name__ == '__main__':
    main()
