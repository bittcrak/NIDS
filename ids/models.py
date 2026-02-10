"""
Machine Learning Models for Anomaly Detection
"""
import numpy as np
from sklearn.svm import OneClassSVM
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler


class AnomalyDetector:
    def __init__(self, model_type='svm'):
        self.model_type = model_type
        self.scaler = StandardScaler()
        self.model = None
        self.is_trained = False
        
        if model_type == 'svm':
            self.model = OneClassSVM(kernel='rbf', gamma='auto', nu=0.1)
        elif model_type == 'isolation-forest':
            self.model = IsolationForest(contamination=0.1, random_state=42)
        else:
            raise ValueError(f"Unknown model type: {model_type}")
    
    def extract_features(self, log_entry):
        """Extract numerical features from log entry"""
        features = [
            log_entry.get('rx_bytes', 0),
            log_entry.get('rx_packets', 0),
            log_entry.get('rx_errors', 0),
            log_entry.get('rx_drop', 0),
            log_entry.get('tx_bytes', 0),
            log_entry.get('tx_packets', 0),
            log_entry.get('tx_errors', 0),
            log_entry.get('tx_drop', 0),
        ]
        return np.array(features).reshape(1, -1)
    
    def train(self, training_data):
        """Train the model on normal traffic data"""
        if len(training_data) < 10:
            print("Warning: Insufficient training data")
            return False
        
        features = np.vstack([self.extract_features(entry) for entry in training_data])
        features_scaled = self.scaler.fit_transform(features)
        
        self.model.fit(features_scaled)
        self.is_trained = True
        print(f"Model trained on {len(training_data)} samples")
        return True
    
    def predict(self, log_entry):
        """Predict if log entry is anomalous (-1) or normal (1)"""
        if not self.is_trained:
            return None
        
        features = self.extract_features(log_entry)
        features_scaled = self.scaler.transform(features)
        
        prediction = self.model.predict(features_scaled)[0]
        
        # Get anomaly score if available
        score = None
        if hasattr(self.model, 'decision_function'):
            score = self.model.decision_function(features_scaled)[0]
        elif hasattr(self.model, 'score_samples'):
            score = self.model.score_samples(features_scaled)[0]
        
        return {
            'is_anomaly': prediction == -1,
            'prediction': int(prediction),
            'score': float(score) if score is not None else None
        }
