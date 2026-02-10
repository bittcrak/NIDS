#!/usr/bin/env python3
"""
Network Logger Client - Captures network statistics and streams to Kafka
Registers with central server and gets dedicated topic
"""
import os
import time
import json
import argparse
import uuid
from datetime import datetime
from pykafka import KafkaClient


class NetworkLogger:
    def __init__(self, kafka_host, interval=15):
        self.kafka_host = kafka_host
        self.interval = interval
        self.client = KafkaClient(hosts=kafka_host)
        self.client_id = str(uuid.uuid4())[:8]
        self.hostname = os.uname().nodename
        self.topic_name = None
        self.producer = None
        self.previous_stats = {}
        
        print(f"Client ID: {self.client_id}")
        print(f"Hostname: {self.hostname}")
    
    def register_with_server(self):
        """Register with the central IDS server"""
        print("\n🔗 Registering with IDS server...")
        
        try:
            # Send registration message
            reg_topic = self.client.topics[b'client-registration']
            reg_producer = reg_topic.get_producer()
            
            registration_msg = {
                'client_id': self.client_id,
                'hostname': self.hostname,
                'timestamp': datetime.now().isoformat()
            }
            
            reg_producer.produce(json.dumps(registration_msg).encode('utf-8'))
            print(f"✓ Registration sent")
            
            # Wait for topic to be created
            time.sleep(2)
            
            # Set dedicated topic name
            self.topic_name = f"client-{self.client_id}"
            
            # Initialize producer for dedicated topic
            topic = self.client.topics[self.topic_name.encode('utf-8')]
            self.producer = topic.get_producer()
            
            print(f"✓ Assigned topic: {self.topic_name}")
            return True
            
        except Exception as e:
            print(f"❌ Registration failed: {e}")
            return False
    
    def capture_network_stats(self):
        """Capture network statistics using /proc/net/dev"""
        stats = {}
        try:
            with open('/proc/net/dev', 'r') as f:
                lines = f.readlines()[2:]  # Skip header lines
                
            for line in lines:
                if ':' in line:
                    interface, data = line.split(':')
                    interface = interface.strip()
                    values = data.split()
                    
                    stats[interface] = {
                        'rx_bytes': int(values[0]),
                        'rx_packets': int(values[1]),
                        'rx_errors': int(values[2]),
                        'rx_drop': int(values[3]),
                        'tx_bytes': int(values[8]),
                        'tx_packets': int(values[9]),
                        'tx_errors': int(values[10]),
                        'tx_drop': int(values[11]),
                    }
        except Exception as e:
            print(f"Error capturing network stats: {e}")
            
        return stats
    
    def calculate_deltas(self, current_stats):
        """Calculate the difference in network stats since last capture"""
        deltas = {}
        
        for interface, current in current_stats.items():
            if interface in self.previous_stats:
                previous = self.previous_stats[interface]
                deltas[interface] = {
                    'rx_bytes': max(0, current['rx_bytes'] - previous['rx_bytes']),
                    'rx_packets': max(0, current['rx_packets'] - previous['rx_packets']),
                    'rx_errors': max(0, current['rx_errors'] - previous['rx_errors']),
                    'rx_drop': max(0, current['rx_drop'] - previous['rx_drop']),
                    'tx_bytes': max(0, current['tx_bytes'] - previous['tx_bytes']),
                    'tx_packets': max(0, current['tx_packets'] - previous['tx_packets']),
                    'tx_errors': max(0, current['tx_errors'] - previous['tx_errors']),
                    'tx_drop': max(0, current['tx_drop'] - previous['tx_drop']),
                }
            else:
                # First capture, use current values
                deltas[interface] = current.copy()
        
        return deltas
    
    def stream_logs(self):
        """Continuously capture and stream network logs every interval"""
        if not self.producer:
            print("❌ Not registered. Cannot stream logs.")
            return
        
        print(f"\n📡 Starting network log streaming (interval: {self.interval}s)")
        print("Press Ctrl+C to stop\n")
        
        # Initial capture to establish baseline
        self.previous_stats = self.capture_network_stats()
        time.sleep(self.interval)
        
        while True:
            try:
                # Capture current stats
                current_stats = self.capture_network_stats()
                
                # Calculate deltas (traffic in the last interval)
                deltas = self.calculate_deltas(current_stats)
                
                # Send deltas for each interface
                for interface, data in deltas.items():
                    if interface != 'lo':  # Skip loopback
                        log_entry = {
                            'client_id': self.client_id,
                            'interface': interface,
                            'hostname': self.hostname,
                            'timestamp': datetime.now().isoformat(),
                            **data
                        }
                        
                        message = json.dumps(log_entry).encode('utf-8')
                        self.producer.produce(message)
                        
                        print(f"[{datetime.now().strftime('%H:%M:%S')}] {interface:8s} | "
                              f"RX: {data['rx_bytes']:>10,} bytes | "
                              f"TX: {data['tx_bytes']:>10,} bytes | "
                              f"Errors: RX={data['rx_errors']} TX={data['tx_errors']}")
                
                # Update previous stats
                self.previous_stats = current_stats
                
                # Wait for next interval
                time.sleep(self.interval)
                
            except KeyboardInterrupt:
                print("\n\n🛑 Stopping network logger...")
                break
            except Exception as e:
                print(f"❌ Error: {e}")
                time.sleep(self.interval)


def main():
    parser = argparse.ArgumentParser(description='Network Logger Client')
    parser.add_argument('--kafka-host', default='localhost:9092', help='Kafka host:port')
    parser.add_argument('--interval', type=int, default=15, help='Logging interval in seconds')
    
    args = parser.parse_args()
    
    logger = NetworkLogger(args.kafka_host, args.interval)
    
    # Register with server
    if logger.register_with_server():
        # Start streaming logs
        logger.stream_logs()
    else:
        print("Failed to register with server. Exiting.")


if __name__ == '__main__':
    main()
