"""
Database module for IDS - Handles all SQLite operations
"""
import sqlite3
import os
from datetime import datetime
from contextlib import contextmanager


class IDSDatabase:
    def __init__(self, db_path='ids_data.db'):
        self.db_path = db_path
        self.init_database()
    
    @contextmanager
    def get_connection(self):
        """Context manager for database connections"""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row  # Enable column access by name
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()
    
    def init_database(self):
        """Initialize database schema"""
        with self.get_connection() as conn:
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
                analyzed_at TEXT NOT NULL,
                FOREIGN KEY (client_id) REFERENCES clients(client_id)
            )
            ''')
            
            # Create indexes for faster queries
            cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_logs_client_timestamp 
            ON network_logs(client_id, timestamp)
            ''')
            
            cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_logs_anomaly 
            ON network_logs(client_id, is_anomaly)
            ''')
            
            cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_logs_analyzed 
            ON network_logs(analyzed_at)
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
            
            cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_anomalies_client 
            ON anomalies(client_id, detected_at)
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
            
            # Statistics table for aggregated metrics
            cursor.execute('''
            CREATE TABLE IF NOT EXISTS client_statistics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id TEXT NOT NULL,
                date TEXT NOT NULL,
                total_logs INTEGER DEFAULT 0,
                total_anomalies INTEGER DEFAULT 0,
                anomaly_rate REAL DEFAULT 0.0,
                FOREIGN KEY (client_id) REFERENCES clients(client_id),
                UNIQUE(client_id, date)
            )
            ''')
    
    # ==================== Client Operations ====================
    
    def register_client(self, client_id, hostname, topic):
        """Register a new client or update existing one"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            now = datetime.now().isoformat()
            
            cursor.execute('''
                INSERT OR REPLACE INTO clients 
                (client_id, hostname, topic, registered_at, last_seen, is_active)
                VALUES (?, ?, ?, ?, ?, 1)
            ''', (client_id, hostname, topic, now, now))
            
            # Initialize model status
            cursor.execute('''
                INSERT OR IGNORE INTO model_status 
                (client_id, model_type, is_trained, training_samples)
                VALUES (?, 'svm', 0, 0)
            ''', (client_id,))
    
    def get_all_clients(self, active_only=True):
        """Get all registered clients"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            if active_only:
                cursor.execute('''
                    SELECT * FROM clients WHERE is_active = 1
                    ORDER BY last_seen DESC
                ''')
            else:
                cursor.execute('SELECT * FROM clients ORDER BY last_seen DESC')
            
            return [dict(row) for row in cursor.fetchall()]
    
    def get_client(self, client_id):
        """Get specific client information"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT * FROM clients WHERE client_id = ?', (client_id,))
            row = cursor.fetchone()
            return dict(row) if row else None
    
    def update_client_last_seen(self, client_id):
        """Update client's last seen timestamp"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE clients SET last_seen = ? WHERE client_id = ?
            ''', (datetime.now().isoformat(), client_id))
    
    def deactivate_client(self, client_id):
        """Mark client as inactive"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE clients SET is_active = 0 WHERE client_id = ?
            ''', (client_id,))
    
    # ==================== Network Log Operations ====================
    
    def save_analyzed_log(self, client_id, log_entry, is_anomaly=False, anomaly_score=None):
        """
        Save analyzed network log to database
        Only saves logs that have been analyzed by the ML model
        """
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT INTO network_logs 
                (client_id, interface, timestamp, rx_bytes, rx_packets, rx_errors, rx_drop,
                 tx_bytes, tx_packets, tx_errors, tx_drop, is_anomaly, anomaly_score, analyzed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                client_id,
                log_entry.get('interface'),
                log_entry.get('timestamp'),
                log_entry.get('rx_bytes'),
                log_entry.get('rx_packets'),
                log_entry.get('rx_errors'),
                log_entry.get('rx_drop'),
                log_entry.get('tx_bytes'),
                log_entry.get('tx_packets'),
                log_entry.get('tx_errors'),
                log_entry.get('tx_drop'),
                1 if is_anomaly else 0,
                anomaly_score,
                datetime.now().isoformat()
            ))
            
            # Update client last seen
            self.update_client_last_seen(client_id)
    
    def get_client_logs(self, client_id, limit=100, anomalies_only=False):
        """Get network logs for a specific client"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            if anomalies_only:
                cursor.execute('''
                    SELECT * FROM network_logs 
                    WHERE client_id = ? AND is_anomaly = 1
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', (client_id, limit))
            else:
                cursor.execute('''
                    SELECT * FROM network_logs 
                    WHERE client_id = ?
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', (client_id, limit))
            
            return [dict(row) for row in cursor.fetchall()]
    
    def get_logs_by_date_range(self, client_id, start_date, end_date):
        """Get logs within a date range"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM network_logs 
                WHERE client_id = ? AND timestamp BETWEEN ? AND ?
                ORDER BY timestamp DESC
            ''', (client_id, start_date, end_date))
            
            return [dict(row) for row in cursor.fetchall()]
    
    def get_total_logs_count(self, client_id):
        """Get total number of logs for a client"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT COUNT(*) as count FROM network_logs WHERE client_id = ?
            ''', (client_id,))
            return cursor.fetchone()['count']
    
    # ==================== Anomaly Operations ====================
    
    def save_anomaly(self, client_id, log_entry, anomaly_score=None):
        """Save detected anomaly to dedicated anomalies table"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT INTO anomalies 
                (client_id, interface, timestamp, rx_bytes, rx_packets, rx_errors, rx_drop,
                 tx_bytes, tx_packets, tx_errors, tx_drop, anomaly_score, detected_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                client_id,
                log_entry.get('interface'),
                log_entry.get('timestamp'),
                log_entry.get('rx_bytes'),
                log_entry.get('rx_packets'),
                log_entry.get('rx_errors'),
                log_entry.get('rx_drop'),
                log_entry.get('tx_bytes'),
                log_entry.get('tx_packets'),
                log_entry.get('tx_errors'),
                log_entry.get('tx_drop'),
                anomaly_score,
                datetime.now().isoformat()
            ))
    
    def get_anomalies(self, client_id=None, limit=50):
        """Get detected anomalies"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            if client_id:
                cursor.execute('''
                    SELECT * FROM anomalies 
                    WHERE client_id = ?
                    ORDER BY detected_at DESC
                    LIMIT ?
                ''', (client_id, limit))
            else:
                cursor.execute('''
                    SELECT * FROM anomalies 
                    ORDER BY detected_at DESC
                    LIMIT ?
                ''', (limit,))
            
            return [dict(row) for row in cursor.fetchall()]
    
    def get_anomaly_count(self, client_id):
        """Get total number of anomalies for a client"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT COUNT(*) as count FROM anomalies WHERE client_id = ?
            ''', (client_id,))
            return cursor.fetchone()['count']
    
    # ==================== Model Status Operations ====================
    
    def update_model_status(self, client_id, is_trained, training_samples):
        """Update model training status"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            cursor.execute('''
                UPDATE model_status
                SET is_trained = ?, training_samples = ?, trained_at = ?
                WHERE client_id = ?
            ''', (1 if is_trained else 0, training_samples, datetime.now().isoformat(), client_id))
    
    def get_model_status(self, client_id):
        """Get model training status for a client"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM model_status WHERE client_id = ?
            ''', (client_id,))
            row = cursor.fetchone()
            return dict(row) if row else None
    
    # ==================== Statistics Operations ====================
    
    def update_daily_statistics(self, client_id):
        """Update daily statistics for a client"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            today = datetime.now().date().isoformat()
            
            # Count logs and anomalies for today
            cursor.execute('''
                SELECT 
                    COUNT(*) as total_logs,
                    SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) as total_anomalies
                FROM network_logs
                WHERE client_id = ? AND DATE(timestamp) = ?
            ''', (client_id, today))
            
            row = cursor.fetchone()
            total_logs = row['total_logs']
            total_anomalies = row['total_anomalies'] or 0
            anomaly_rate = (total_anomalies / total_logs * 100) if total_logs > 0 else 0.0
            
            cursor.execute('''
                INSERT OR REPLACE INTO client_statistics
                (client_id, date, total_logs, total_anomalies, anomaly_rate)
                VALUES (?, ?, ?, ?, ?)
            ''', (client_id, today, total_logs, total_anomalies, anomaly_rate))
    
    def get_statistics(self, client_id, days=7):
        """Get statistics for the last N days"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT * FROM client_statistics
                WHERE client_id = ?
                ORDER BY date DESC
                LIMIT ?
            ''', (client_id, days))
            
            return [dict(row) for row in cursor.fetchall()]
    
    # ==================== Utility Operations ====================
    
    def get_database_stats(self):
        """Get overall database statistics"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            stats = {}
            
            # Total clients
            cursor.execute('SELECT COUNT(*) as count FROM clients WHERE is_active = 1')
            stats['total_clients'] = cursor.fetchone()['count']
            
            # Total logs
            cursor.execute('SELECT COUNT(*) as count FROM network_logs')
            stats['total_logs'] = cursor.fetchone()['count']
            
            # Total anomalies
            cursor.execute('SELECT COUNT(*) as count FROM anomalies')
            stats['total_anomalies'] = cursor.fetchone()['count']
            
            # Database size
            if os.path.exists(self.db_path):
                stats['db_size_mb'] = os.path.getsize(self.db_path) / (1024 * 1024)
            else:
                stats['db_size_mb'] = 0
            
            return stats
    
    def cleanup_old_logs(self, days=30):
        """Delete logs older than specified days"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            
            cutoff_date = datetime.now().date()
            cutoff_date = cutoff_date.replace(day=cutoff_date.day - days).isoformat()
            
            cursor.execute('''
                DELETE FROM network_logs WHERE DATE(timestamp) < ?
            ''', (cutoff_date,))
            
            deleted = cursor.rowcount
            return deleted


# Singleton instance
_db_instance = None

def get_database(db_path='ids_data.db'):
    """Get or create database singleton instance"""
    global _db_instance
    if _db_instance is None:
        _db_instance = IDSDatabase(db_path)
    return _db_instance
