#!/usr/bin/env python3
"""
Streamlit Dashboard for Network Intrusion Detection System
"""
import streamlit as st
import pandas as pd
import json
import time
from datetime import datetime
from collections import deque
from pykafka import KafkaClient
from models import AnomalyDetector
import threading


class IDSDashboard:
    def __init__(self, kafka_host='localhost:9092', topic_name='network-logs'):
        self.kafka_host = kafka_host
        self.topic_name = topic_name
        self.detector = None
        self.model_type = 'svm'
        
        # Data storage
        self.recent_logs = deque(maxlen=100)
        self.anomalies = deque(maxlen=50)
        self.training_buffer = deque(maxlen=100)
        self.is_trained = False
        
        # Stats
        self.total_logs = 0
        self.total_anomalies = 0
        
    def initialize_kafka(self):
        """Initialize Kafka consumer"""
        try:
            client = KafkaClient(hosts=self.kafka_host)
            topic = client.topics[self.topic_name.encode('utf-8')]
            consumer = topic.get_simple_consumer(consumer_timeout_ms=1000)
            return consumer
        except Exception as e:
            st.error(f"Failed to connect to Kafka: {e}")
            return None
    
    def consume_logs(self, consumer):
        """Consume logs from Kafka in background"""
        for message in consumer:
            if message is not None:
                try:
                    log_entry = json.loads(message.value.decode('utf-8'))
                    log_entry['received_at'] = datetime.now().isoformat()
                    
                    self.total_logs += 1
                    
                    # Training phase
                    if not self.is_trained:
                        self.training_buffer.append(log_entry)
                        if len(self.training_buffer) >= 50:
                            self.detector.train(list(self.training_buffer))
                            self.is_trained = True
                    
                    # Detection phase
                    else:
                        result = self.detector.predict(log_entry)
                        log_entry['prediction'] = result
                        
                        if result and result['is_anomaly']:
                            self.total_anomalies += 1
                            self.anomalies.append(log_entry)
                    
                    self.recent_logs.append(log_entry)
                    
                except Exception as e:
                    st.error(f"Error processing message: {e}")


def main():
    st.set_page_config(
        page_title="Network IDS Dashboard",
        page_icon="🛡️",
        layout="wide"
    )
    
    st.title("🛡️ Network Intrusion Detection System")
    st.markdown("Real-time monitoring and anomaly detection")
    
    # Sidebar configuration
    st.sidebar.header("Configuration")
    kafka_host = st.sidebar.text_input("Kafka Host", "localhost:9092")
    topic_name = st.sidebar.text_input("Topic Name", "network-logs")
    model_type = st.sidebar.selectbox("ML Model", ["svm", "isolation-forest"])
    
    # Initialize session state
    if 'dashboard' not in st.session_state:
        st.session_state.dashboard = IDSDashboard(kafka_host, topic_name)
        st.session_state.dashboard.detector = AnomalyDetector(model_type=model_type)
        st.session_state.dashboard.model_type = model_type
    
    dashboard = st.session_state.dashboard
    
    # Start/Stop monitoring
    col1, col2 = st.sidebar.columns(2)
    start_monitoring = col1.button("▶️ Start")
    stop_monitoring = col2.button("⏹️ Stop")
    
    if start_monitoring:
        st.session_state.monitoring = True
    if stop_monitoring:
        st.session_state.monitoring = False
    
    # Main dashboard
    if not hasattr(st.session_state, 'monitoring'):
        st.session_state.monitoring = False
    
    # Status indicators
    status_col1, status_col2, status_col3, status_col4 = st.columns(4)
    
    with status_col1:
        st.metric("Status", "🟢 Active" if st.session_state.monitoring else "🔴 Stopped")
    
    with status_col2:
        st.metric("Total Logs", dashboard.total_logs)
    
    with status_col3:
        st.metric("Anomalies Detected", dashboard.total_anomalies)
    
    with status_col4:
        training_status = "✅ Trained" if dashboard.is_trained else f"📊 Training ({len(dashboard.training_buffer)}/50)"
        st.metric("Model Status", training_status)
    
    st.divider()
    
    # Consume logs if monitoring
    if st.session_state.monitoring:
        consumer = dashboard.initialize_kafka()
        if consumer:
            # Consume a few messages
            for _ in range(5):
                try:
                    message = next(consumer)
                    if message is not None:
                        log_entry = json.loads(message.value.decode('utf-8'))
                        log_entry['received_at'] = datetime.now().isoformat()
                        
                        dashboard.total_logs += 1
                        
                        if not dashboard.is_trained:
                            dashboard.training_buffer.append(log_entry)
                            if len(dashboard.training_buffer) >= 50:
                                dashboard.detector.train(list(dashboard.training_buffer))
                                dashboard.is_trained = True
                        else:
                            result = dashboard.detector.predict(log_entry)
                            log_entry['prediction'] = result
                            
                            if result and result['is_anomaly']:
                                dashboard.total_anomalies += 1
                                dashboard.anomalies.append(log_entry)
                        
                        dashboard.recent_logs.append(log_entry)
                except StopIteration:
                    break
                except Exception as e:
                    st.error(f"Error: {e}")
                    break
    
    # Anomalies section
    st.header("🚨 Recent Anomalies")
    
    if len(dashboard.anomalies) > 0:
        anomaly_data = []
        for anomaly in list(dashboard.anomalies)[-10:]:
            anomaly_data.append({
                'Timestamp': anomaly.get('timestamp', 'N/A'),
                'Host': anomaly.get('hostname', 'N/A'),
                'Interface': anomaly.get('interface', 'N/A'),
                'RX Bytes': f"{anomaly.get('rx_bytes', 0):,}",
                'TX Bytes': f"{anomaly.get('tx_bytes', 0):,}",
                'RX Errors': anomaly.get('rx_errors', 0),
                'TX Errors': anomaly.get('tx_errors', 0),
                'Score': f"{anomaly['prediction']['score']:.4f}" if anomaly.get('prediction') and anomaly['prediction'].get('score') else 'N/A'
            })
        
        df_anomalies = pd.DataFrame(anomaly_data)
        st.dataframe(df_anomalies, use_container_width=True, hide_index=True)
        
        # Detailed view of latest anomaly
        with st.expander("🔍 Latest Anomaly Details"):
            latest = list(dashboard.anomalies)[-1]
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
            
            if latest.get('prediction'):
                st.write(f"**Anomaly Score:** {latest['prediction'].get('score', 'N/A')}")
    else:
        st.info("No anomalies detected yet")
    
    st.divider()
    
    # Recent traffic section
    st.header("📊 Recent Network Traffic")
    
    if len(dashboard.recent_logs) > 0:
        traffic_data = []
        for log in list(dashboard.recent_logs)[-20:]:
            is_anomaly = log.get('prediction', {}).get('is_anomaly', False) if dashboard.is_trained else False
            traffic_data.append({
                'Timestamp': log.get('timestamp', 'N/A'),
                'Host': log.get('hostname', 'N/A'),
                'Interface': log.get('interface', 'N/A'),
                'RX Bytes': f"{log.get('rx_bytes', 0):,}",
                'TX Bytes': f"{log.get('tx_bytes', 0):,}",
                'Status': '🚨 Anomaly' if is_anomaly else '✅ Normal'
            })
        
        df_traffic = pd.DataFrame(traffic_data)
        st.dataframe(df_traffic, use_container_width=True, hide_index=True)
        
        # Traffic statistics
        if dashboard.is_trained:
            col1, col2 = st.columns(2)
            
            with col1:
                st.subheader("Traffic by Interface")
                interface_counts = {}
                for log in dashboard.recent_logs:
                    iface = log.get('interface', 'unknown')
                    interface_counts[iface] = interface_counts.get(iface, 0) + 1
                
                st.bar_chart(interface_counts)
            
            with col2:
                st.subheader("Anomaly Rate")
                normal_count = sum(1 for log in dashboard.recent_logs 
                                 if dashboard.is_trained and not log.get('prediction', {}).get('is_anomaly', False))
                anomaly_count = sum(1 for log in dashboard.recent_logs 
                                  if dashboard.is_trained and log.get('prediction', {}).get('is_anomaly', False))
                
                st.bar_chart({'Normal': normal_count, 'Anomaly': anomaly_count})
    else:
        st.info("Waiting for network traffic data...")
    
    # Auto-refresh
    if st.session_state.monitoring:
        time.sleep(2)
        st.rerun()


if __name__ == '__main__':
    main()
