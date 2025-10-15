"""
Kafka Consumer for Real-Time IoT Sensor Data Processing
Consumes streaming data and performs real-time analytics with ML predictions
"""

import json
import logging
from collections import deque, defaultdict
from datetime import datetime
import numpy as np
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import joblib
import os

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class IoTDataConsumer:
    """
    Kafka consumer for processing IoT sensor data streams
    """
    
    def __init__(self, bootstrap_servers='localhost:9092', 
                 topics=['sensor-data'], group_id='sensor-consumer-group'):
        """
        Initialize Kafka consumer
        
        Args:
            bootstrap_servers: Kafka broker address
            topics: List of topics to subscribe to
            group_id: Consumer group ID
        """
        self.topics = topics
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        
        # Rolling window for analytics
        self.window_size = 100  # Last 100 messages
        self.data_windows = defaultdict(lambda: {
            'temperature': deque(maxlen=self.window_size),
            'humidity': deque(maxlen=self.window_size),
            'co': deque(maxlen=self.window_size),
            'lpg': deque(maxlen=self.window_size),
            'smoke': deque(maxlen=self.window_size)
        })
        
        # Statistics tracking
        self.message_count = 0
        self.anomaly_count = 0
        self.device_counts = defaultdict(int)
        
        # Load ML models
        self.load_models()
        
        try:
            self.consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                auto_commit_interval_ms=1000,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                max_poll_records=500,
                session_timeout_ms=30000
            )
            logger.info(f"✓ Connected to Kafka and subscribed to topics: {topics}")
        
        except KafkaError as e:
            logger.error(f"Failed to connect to Kafka: {str(e)}")
            raise
    
    def load_models(self):
        """Load pre-trained ML models"""
        self.models = {}
        model_dir = '../models'
        
        # Try to load models if they exist
        if os.path.exists(model_dir):
            try:
                anomaly_model_path = os.path.join(model_dir, 'anomaly_detector.pkl')
                temp_model_path = os.path.join(model_dir, 'temperature_predictor.pkl')
                
                if os.path.exists(anomaly_model_path):
                    self.models['anomaly'] = joblib.load(anomaly_model_path)
                    logger.info("✓ Loaded anomaly detection model")
                
                if os.path.exists(temp_model_path):
                    self.models['temperature'] = joblib.load(temp_model_path)
                    logger.info("✓ Loaded temperature prediction model")
            
            except Exception as e:
                logger.warning(f"Could not load models: {str(e)}")
        else:
            logger.warning(f"Model directory not found: {model_dir}")
    
    def extract_features(self, message):
        """
        Extract features from message for ML inference
        
        Args:
            message: Sensor data message
            
        Returns:
            Feature array
        """
        try:
            measurements = message['measurements']
            features = [
                measurements['co'],
                measurements['humidity'],
                1 if measurements['light'] else 0,
                measurements['lpg'],
                1 if measurements['motion'] else 0,
                measurements['smoke'],
                measurements['temperature']
            ]
            return np.array(features).reshape(1, -1)
        
        except Exception as e:
            logger.error(f"Error extracting features: {str(e)}")
            return None
    
    def predict_anomaly(self, message):
        """
        Predict if sensor reading is anomalous
        
        Args:
            message: Sensor data message
            
        Returns:
            Tuple of (is_anomaly, confidence)
        """
        if 'anomaly' not in self.models:
            return None, None
        
        features = self.extract_features(message)
        if features is None:
            return None, None
        
        try:
            prediction = self.models['anomaly'].predict(features)[0]
            
            # Get probability if available
            if hasattr(self.models['anomaly'], 'predict_proba'):
                proba = self.models['anomaly'].predict_proba(features)[0]
                confidence = max(proba)
            else:
                confidence = None
            
            return prediction, confidence
        
        except Exception as e:
            logger.error(f"Prediction error: {str(e)}")
            return None, None
    
    def calculate_rolling_statistics(self, device_id):
        """
        Calculate rolling statistics for a device
        
        Args:
            device_id: Device identifier
            
        Returns:
            Dictionary of statistics
        """
        window = self.data_windows[device_id]
        stats = {}
        
        for metric, values in window.items():
            if len(values) > 0:
                values_list = list(values)
                stats[metric] = {
                    'mean': np.mean(values_list),
                    'std': np.std(values_list),
                    'min': np.min(values_list),
                    'max': np.max(values_list),
                    'latest': values_list[-1]
                }
        
        return stats
    
    def update_window(self, message):
        """
        Update rolling window with new data
        
        Args:
            message: Sensor data message
        """
        device_id = message['device_id']
        measurements = message['measurements']
        
        self.data_windows[device_id]['temperature'].append(measurements['temperature'])
        self.data_windows[device_id]['humidity'].append(measurements['humidity'])
        self.data_windows[device_id]['co'].append(measurements['co'])
        self.data_windows[device_id]['lpg'].append(measurements['lpg'])
        self.data_windows[device_id]['smoke'].append(measurements['smoke'])
    
    def detect_threshold_anomalies(self, message):
        """
        Detect anomalies using simple threshold rules
        
        Args:
            message: Sensor data message
            
        Returns:
            List of detected anomalies
        """
        anomalies = []
        measurements = message['measurements']
        
        # Temperature thresholds
        if measurements['temperature'] > 30:
            anomalies.append(f"High temperature: {measurements['temperature']:.1f}°C")
        elif measurements['temperature'] < 15:
            anomalies.append(f"Low temperature: {measurements['temperature']:.1f}°C")
        
        # Humidity thresholds
        if measurements['humidity'] > 80:
            anomalies.append(f"High humidity: {measurements['humidity']:.1f}%")
        elif measurements['humidity'] < 20:
            anomalies.append(f"Low humidity: {measurements['humidity']:.1f}%")
        
        # Gas level thresholds
        if measurements['smoke'] > 0.05:
            anomalies.append(f"High smoke level: {measurements['smoke']:.4f}")
        
        if measurements['co'] > 0.01:
            anomalies.append(f"High CO level: {measurements['co']:.4f}")
        
        if measurements['lpg'] > 0.015:
            anomalies.append(f"High LPG level: {measurements['lpg']:.4f}")
        
        return anomalies
    
    def process_message(self, message):
        """
        Process incoming sensor message
        
        Args:
            message: Sensor data from Kafka
        """
        try:
            self.message_count += 1
            device_id = message['device_id']
            self.device_counts[device_id] += 1
            
            # Update rolling window
            self.update_window(message)
            
            # ML-based anomaly detection
            is_anomaly, confidence = self.predict_anomaly(message)
            
            # Threshold-based anomaly detection
            threshold_anomalies = self.detect_threshold_anomalies(message)
            
            # Log interesting events
            if threshold_anomalies or (is_anomaly == 1):
                self.anomaly_count += 1
                logger.warning(
                    f"\n⚠ ANOMALY DETECTED (Device: {device_id})\n"
                    f"  Timestamp: {datetime.fromtimestamp(message['timestamp'])}\n"
                    f"  Temperature: {message['measurements']['temperature']:.1f}°C\n"
                    f"  Humidity: {message['measurements']['humidity']:.1f}%\n"
                    f"  Smoke: {message['measurements']['smoke']:.4f}\n"
                    f"  ML Prediction: {'Anomaly' if is_anomaly == 1 else 'Normal'}"
                    f" (confidence: {confidence:.2f})" if confidence else "\n"
                    f"  Threshold Alerts: {', '.join(threshold_anomalies) if threshold_anomalies else 'None'}"
                )
            
            # Periodic statistics
            if self.message_count % 100 == 0:
                self.print_statistics()
        
        except Exception as e:
            logger.error(f"Error processing message: {str(e)}")
    
    def print_statistics(self):
        """Print current processing statistics"""
        logger.info(
            f"\n=== Processing Statistics ===\n"
            f"  Messages processed: {self.message_count}\n"
            f"  Anomalies detected: {self.anomaly_count}\n"
            f"  Active devices: {len(self.device_counts)}\n"
            f"  Anomaly rate: {(self.anomaly_count/self.message_count*100):.2f}%"
        )
        
        # Top devices by message count
        top_devices = sorted(
            self.device_counts.items(),
            key=lambda x: x[1],
            reverse=True
        )[:5]
        
        logger.info("\n  Top 5 Devices:")
        for device, count in top_devices:
            logger.info(f"    {device}: {count} messages")
    
    def consume(self):
        """
        Start consuming messages from Kafka
        """
        logger.info(f"Started consuming from topics: {self.topics}")
        logger.info("Press Ctrl+C to stop...\n")
        
        try:
            for message in self.consumer:
                self.process_message(message.value)
        
        except KeyboardInterrupt:
            logger.info("\n⚠ Consumer stopped by user")
        
        except Exception as e:
            logger.error(f"Error during consumption: {str(e)}")
            raise
        
        finally:
            self.close()
    
    def close(self):
        """Close consumer connection"""
        if self.consumer:
            self.consumer.close()
            logger.info("✓ Consumer closed")
            
            # Final statistics
            logger.info(
                f"\n=== Final Statistics ===\n"
                f"  Total messages: {self.message_count}\n"
                f"  Total anomalies: {self.anomaly_count}\n"
                f"  Devices tracked: {len(self.device_counts)}"
            )


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='IoT Data Kafka Consumer')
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
        default=['sensor-data'],
        help='Kafka topics to consume'
    )
    parser.add_argument(
        '--group',
        type=str,
        default='sensor-consumer-group',
        help='Consumer group ID'
    )
    
    args = parser.parse_args()
    
    # Initialize and start consumer
    consumer = IoTDataConsumer(
        bootstrap_servers=args.broker,
        topics=args.topics,
        group_id=args.group
    )
    
    logger.info(
        f"\nConfiguration:\n"
        f"  Broker: {args.broker}\n"
        f"  Topics: {args.topics}\n"
        f"  Group ID: {args.group}\n"
    )
    
    consumer.consume()


if __name__ == "__main__":
    main()
