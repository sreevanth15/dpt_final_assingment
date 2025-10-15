"""
Incremental Model - Online Learning with CDC Events
Processes change events from Kafka and updates ML models incrementally
"""

import json
import numpy as np
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from sklearn.linear_model import SGDClassifier, SGDRegressor
from sklearn.cluster import MiniBatchKMeans
from sklearn.preprocessing import StandardScaler
import joblib
import os
from datetime import datetime
from collections import deque
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class IncrementalModelProcessor:
    """
    Process CDC events and update ML models incrementally
    """
    
    def __init__(self, bootstrap_servers='localhost:9092',
                 topics=['cdc.public.sensor_data'],
                 model_dir='../models'):
        """
        Initialize incremental processor
        
        Args:
            bootstrap_servers: Kafka broker address
            topics: CDC topics to consume
            model_dir: Directory for model persistence
        """
        self.bootstrap_servers = bootstrap_servers
        self.topics = topics
        self.model_dir = model_dir
        
        os.makedirs(model_dir, exist_ok=True)
        
        # Initialize models
        self.init_models()
        
        # Statistics tracking
        self.stats = {
            'total_events': 0,
            'inserts': 0,
            'updates': 0,
            'deletes': 0,
            'model_updates': 0
        }
        
        # Mini-batch buffer
        self.batch_size = 32
        self.feature_buffer = deque(maxlen=self.batch_size)
        self.label_buffer = deque(maxlen=self.batch_size)
        
        # Model versioning
        self.model_version = 0
        
        logger.info("Incremental Model Processor initialized")
    
    def init_models(self):
        """Initialize or load incremental learning models"""
        self.scaler = StandardScaler()
        
        # Online Anomaly Classifier (SGDClassifier)
        self.anomaly_model = SGDClassifier(
            loss='log_loss',  # Logistic regression
            penalty='l2',
            alpha=0.0001,
            max_iter=1,
            warm_start=True,
            random_state=42
        )
        
        # Online Temperature Regressor (SGDRegressor)
        self.temp_model = SGDRegressor(
            loss='squared_error',
            penalty='l2',
            alpha=0.0001,
            max_iter=1,
            warm_start=True,
            random_state=42
        )
        
        # Online Clustering (MiniBatchKMeans)
        self.clustering_model = MiniBatchKMeans(
            n_clusters=5,
            random_state=42,
            batch_size=self.batch_size
        )
        
        # Try to load existing models
        self.load_models()
        
        logger.info("✓ Models initialized")
    
    def load_models(self):
        """Load models from disk if they exist"""
        try:
            scaler_path = os.path.join(self.model_dir, 'incremental_scaler.pkl')
            anomaly_path = os.path.join(self.model_dir, 'incremental_anomaly.pkl')
            temp_path = os.path.join(self.model_dir, 'incremental_temperature.pkl')
            cluster_path = os.path.join(self.model_dir, 'incremental_clustering.pkl')
            
            if os.path.exists(scaler_path):
                self.scaler = joblib.load(scaler_path)
                logger.info("✓ Loaded scaler")
            
            if os.path.exists(anomaly_path):
                self.anomaly_model = joblib.load(anomaly_path)
                logger.info("✓ Loaded anomaly model")
            
            if os.path.exists(temp_path):
                self.temp_model = joblib.load(temp_path)
                logger.info("✓ Loaded temperature model")
            
            if os.path.exists(cluster_path):
                self.clustering_model = joblib.load(cluster_path)
                logger.info("✓ Loaded clustering model")
        
        except Exception as e:
            logger.warning(f"Could not load models: {str(e)}")
    
    def save_models(self):
        """Save models to disk"""
        try:
            self.model_version += 1
            
            joblib.dump(
                self.scaler,
                os.path.join(self.model_dir, 'incremental_scaler.pkl')
            )
            joblib.dump(
                self.anomaly_model,
                os.path.join(self.model_dir, 'incremental_anomaly.pkl')
            )
            joblib.dump(
                self.temp_model,
                os.path.join(self.model_dir, 'incremental_temperature.pkl')
            )
            joblib.dump(
                self.clustering_model,
                os.path.join(self.model_dir, 'incremental_clustering.pkl')
            )
            
            logger.info(f"✓ Models saved (version {self.model_version})")
        
        except Exception as e:
            logger.error(f"Failed to save models: {str(e)}")
    
    def extract_features(self, data):
        """
        Extract features from CDC event data
        
        Args:
            data: Sensor data dictionary
            
        Returns:
            Feature array
        """
        try:
            features = [
                float(data.get('co', 0)),
                float(data.get('humidity', 0)),
                1.0 if data.get('light') else 0.0,
                float(data.get('lpg', 0)),
                1.0 if data.get('motion') else 0.0,
                float(data.get('smoke', 0)),
                float(data.get('temperature', 0))
            ]
            return np.array(features)
        
        except Exception as e:
            logger.error(f"Feature extraction error: {str(e)}")
            return None
    
    def create_label(self, data):
        """
        Create label for supervised learning (anomaly detection)
        
        Args:
            data: Sensor data
            
        Returns:
            Label (0 or 1)
        """
        # Simple threshold-based labeling
        temp = float(data.get('temperature', 20))
        smoke = float(data.get('smoke', 0))
        
        # Label as anomaly if extreme values
        if temp > 30 or temp < 15 or smoke > 0.05:
            return 1
        return 0
    
    def update_scaler(self, features):
        """
        Update feature scaler incrementally
        
        Args:
            features: Feature array
        """
        # Reshape for partial_fit
        features_2d = features.reshape(1, -1)
        self.scaler.partial_fit(features_2d)
    
    def update_models(self, features, label, temperature):
        """
        Update all models with new data
        
        Args:
            features: Feature array
            label: Anomaly label
            temperature: Temperature value
        """
        try:
            # Scale features
            scaled_features = self.scaler.transform(features.reshape(1, -1))
            
            # Update anomaly classifier
            self.anomaly_model.partial_fit(
                scaled_features,
                [label],
                classes=[0, 1]
            )
            
            # Update temperature regressor
            # Use all features except temperature to predict temperature
            temp_features = scaled_features[:, :-1]
            self.temp_model.partial_fit(
                temp_features,
                [temperature]
            )
            
            # Update clustering
            self.clustering_model.partial_fit(scaled_features)
            
            self.stats['model_updates'] += 1
        
        except Exception as e:
            logger.error(f"Model update error: {str(e)}")
    
    def process_cdc_event(self, event):
        """
        Process CDC change event
        
        Args:
            event: CDC event from Kafka
        """
        try:
            self.stats['total_events'] += 1
            
            # Determine operation type
            op = event.get('__op')
            
            # Handle different operations
            if op == 'c' or op == 'r':  # Create or Read (snapshot)
                data = event
                self.stats['inserts'] += 1
                operation = 'INSERT'
            
            elif op == 'u':  # Update
                data = event
                self.stats['updates'] += 1
                operation = 'UPDATE'
            
            elif op == 'd':  # Delete
                # Don't update models on delete
                self.stats['deletes'] += 1
                logger.info(f"← DELETE event (ID: {event.get('id')})")
                return
            
            else:
                # Handle unwrapped format
                data = event
                operation = 'CHANGE'
            
            # Extract features
            features = self.extract_features(data)
            if features is None:
                return
            
            # Update scaler
            self.update_scaler(features)
            
            # Create label
            label = self.create_label(data)
            temperature = float(data.get('temperature', 20))
            
            # Add to buffer
            self.feature_buffer.append(features)
            self.label_buffer.append((label, temperature))
            
            # Update models when buffer is full
            if len(self.feature_buffer) >= self.batch_size:
                for feat, (lbl, temp) in zip(self.feature_buffer, self.label_buffer):
                    self.update_models(feat, lbl, temp)
                
                logger.info(
                    f"✓ Updated models with batch of {self.batch_size} samples "
                    f"(Total updates: {self.stats['model_updates']})"
                )
                
                # Save models periodically
                if self.stats['model_updates'] % 10 == 0:
                    self.save_models()
            
            # Log periodic statistics
            if self.stats['total_events'] % 100 == 0:
                self.print_statistics()
        
        except Exception as e:
            logger.error(f"Error processing CDC event: {str(e)}")
    
    def print_statistics(self):
        """Print processing statistics"""
        logger.info(
            f"\n=== Incremental Processing Statistics ===\n"
            f"  Total events: {self.stats['total_events']}\n"
            f"  Inserts: {self.stats['inserts']}\n"
            f"  Updates: {self.stats['updates']}\n"
            f"  Deletes: {self.stats['deletes']}\n"
            f"  Model updates: {self.stats['model_updates']}\n"
            f"  Model version: {self.model_version}\n"
            f"  Buffer size: {len(self.feature_buffer)}/{self.batch_size}"
        )
    
    def consume(self):
        """Start consuming CDC events"""
        logger.info(f"Starting CDC event consumer for topics: {self.topics}")
        logger.info("Press Ctrl+C to stop...\n")
        
        try:
            consumer = KafkaConsumer(
                *self.topics,
                bootstrap_servers=self.bootstrap_servers,
                group_id='incremental-model-group',
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                max_poll_records=100
            )
            
            logger.info("✓ Connected to Kafka")
            
            for message in consumer:
                self.process_cdc_event(message.value)
        
        except KeyboardInterrupt:
            logger.info("\n⚠ Processor stopped by user")
        
        except KafkaError as e:
            logger.error(f"Kafka error: {str(e)}")
        
        except Exception as e:
            logger.error(f"Error during consumption: {str(e)}")
        
        finally:
            # Save models on exit
            self.save_models()
            self.print_statistics()
            logger.info("✓ Incremental processor stopped")


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Incremental Model with CDC')
    parser.add_argument(
        '--broker',
        type=str,
        default='localhost:9092',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--topics',
        type=str,
        nargs='+',
        default=['cdc.public.sensor_data'],
        help='CDC topics to consume'
    )
    parser.add_argument(
        '--models',
        type=str,
        default='../models',
        help='Model directory'
    )
    
    args = parser.parse_args()
    
    # Initialize processor
    processor = IncrementalModelProcessor(
        bootstrap_servers=args.broker,
        topics=args.topics,
        model_dir=args.models
    )
    
    logger.info(
        f"\nConfiguration:\n"
        f"  Broker: {args.broker}\n"
        f"  Topics: {args.topics}\n"
        f"  Model directory: {args.models}\n"
    )
    
    # Start processing
    processor.consume()


if __name__ == "__main__":
    main()
