#!/usr/bin/env python3
"""
IDS Server - Consumes network logs from Kafka and performs anomaly detection
"""
import json
import argparse
from collections import deque
from pykafka import KafkaClient
from models import AnomalyDetector


class IDSServer:
    def __init__(self, kafka_host, model_type='svm', topic_name='network-logs'):
        self.client = KafkaClient(hosts=kafka_host)
        self.topic = self.client.topics[topic_name.encode('utf-8')]
        self.consumer = self.topic.get_simple_consumer()
        
        self.detector = AnomalyDetector(model_type=model_type)
        self.training_buffer = deque(maxlen=100)
        self.training_threshold = 50
        
        print(f"IDS Server initialized with {model_type} model")
    
    def start_monitoring(self):
        """Start consuming and analyzing network logs"""
        print("Starting IDS monitoring...")
        print("Collecting initial data for training...")
        
        try:
            for message in self.consumer:
                if message is not None:
                    log_entry = json.loads(message.value.decode('utf-8'))
                    
                    # Training phase
                    if not self.detector.is_trained:
                        self.training_buffer.append(log_entry)
                        
                        if len(self.training_buffer) >= self.training_threshold:
                            print(f"\nTraining model with {len(self.training_buffer)} samples...")
                            self.detector.train(list(self.training_buffer))
                            print("Model training complete. Starting detection...\n")
                        else:
                            print(f"Collecting training data: {len(self.training_buffer)}/{self.training_threshold}", end='\r')
                    
                    # Detection phase
                    else:
                        result = self.detector.predict(log_entry)
                        
                        if result and result['is_anomaly']:
                            self.handle_anomaly(log_entry, result)
                        else:
                            print(f"✓ Normal: {log_entry['hostname']}:{log_entry['interface']} "
                                  f"RX:{log_entry['rx_bytes']} TX:{log_entry['tx_bytes']}")
                        
        except KeyboardInterrupt:
            print("\nStopping IDS server...")
        except Exception as e:
            print(f"Error: {e}")
    
    def handle_anomaly(self, log_entry, result):
        """Handle detected anomalies"""
        print(f"\n{'='*60}")
        print(f"⚠️  ANOMALY DETECTED!")
        print(f"{'='*60}")
        print(f"Host: {log_entry['hostname']}")
        print(f"Interface: {log_entry['interface']}")
        print(f"Timestamp: {log_entry['timestamp']}")
        print(f"RX Bytes: {log_entry['rx_bytes']}")
        print(f"TX Bytes: {log_entry['tx_bytes']}")
        print(f"RX Errors: {log_entry['rx_errors']}")
        print(f"TX Errors: {log_entry['tx_errors']}")
        print(f"Anomaly Score: {result['score']:.4f}" if result['score'] else "")
        print(f"{'='*60}\n")


def main():
    parser = argparse.ArgumentParser(description='IDS Server')
    parser.add_argument('--kafka-host', default='localhost:9092', help='Kafka host:port')
    parser.add_argument('--topic', default='network-logs', help='Kafka topic name')
    parser.add_argument('--model', choices=['svm', 'isolation-forest'], 
                       default='svm', help='ML model to use')
    
    args = parser.parse_args()
    
    server = IDSServer(args.kafka_host, args.model, args.topic)
    server.start_monitoring()


if __name__ == '__main__':
    main()
