"""
Streaming Analytics - Real-time data processing with rolling windows
Calculates rolling averages, aggregations, and detects patterns
"""

import json
import logging
from collections import deque, defaultdict
from datetime import datetime
import numpy as np
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import time

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StreamingAnalytics:
    """
    Real-time streaming analytics for IoT sensor data
    """
    
    def __init__(self, bootstrap_servers='localhost:9092', 
                 topics=['sensor-data'], window_seconds=60):
        """
        Initialize streaming analytics
        
        Args:
            bootstrap_servers: Kafka broker address
            topics: List of topics to consume
            window_seconds: Window size in seconds
        """
        self.topics = topics
        self.bootstrap_servers = bootstrap_servers
        self.window_seconds = window_seconds
        
        # Time-based rolling windows (1-min, 5-min, 15-min)
        self.windows = {
            '1min': {'size': 60, 'data': defaultdict(lambda: defaultdict(deque))},
            '5min': {'size': 300, 'data': defaultdict(lambda: defaultdict(deque))},
            '15min': {'size': 900, 'data': defaultdict(lambda: defaultdict(deque))}
        }
        
        # Global statistics
        self.global_stats = defaultdict(lambda: {
            'count': 0,
            'sum': 0,
            'sum_sq': 0,
            'min': float('inf'),
            'max': float('-inf')
        })
        
        # Device-specific statistics
        self.device_stats = defaultdict(lambda: defaultdict(lambda: {
            'count': 0,
            'sum': 0,
            'sum_sq': 0,
            'min': float('inf'),
            'max': float('-inf')
        }))
        
        # Initialize consumer
        try:
            self.consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=bootstrap_servers,
                group_id='analytics-consumer-group',
                auto_offset_reset='latest',
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                max_poll_records=500
            )
            logger.info(f"✓ Analytics consumer initialized for topics: {topics}")
        
        except KafkaError as e:
            logger.error(f"Failed to initialize consumer: {str(e)}")
            raise
    
    def update_windows(self, message):
        """
        Update all time windows with new data
        
        Args:
            message: Sensor data message
        """
        timestamp = message['timestamp']
        device_id = message['device_id']
        measurements = message['measurements']
        
        # Update each window
        for window_name, window_info in self.windows.items():
            window_data = window_info['data'][device_id]
            window_size = window_info['size']
            
            # Add timestamp and data
            for metric, value in measurements.items():
                if isinstance(value, (int, float)):
                    window_data[metric].append((timestamp, value))
                    
                    # Remove old data outside window
                    cutoff_time = timestamp - window_size
                    while (window_data[metric] and 
                           window_data[metric][0][0] < cutoff_time):
                        window_data[metric].popleft()
    
    def update_global_stats(self, message):
        """
        Update global statistics
        
        Args:
            message: Sensor data message
        """
        measurements = message['measurements']
        
        for metric, value in measurements.items():
            if isinstance(value, (int, float)):
                stats = self.global_stats[metric]
                stats['count'] += 1
                stats['sum'] += value
                stats['sum_sq'] += value ** 2
                stats['min'] = min(stats['min'], value)
                stats['max'] = max(stats['max'], value)
    
    def update_device_stats(self, message):
        """
        Update device-specific statistics
        
        Args:
            message: Sensor data message
        """
        device_id = message['device_id']
        measurements = message['measurements']
        
        for metric, value in measurements.items():
            if isinstance(value, (int, float)):
                stats = self.device_stats[device_id][metric]
                stats['count'] += 1
                stats['sum'] += value
                stats['sum_sq'] += value ** 2
                stats['min'] = min(stats['min'], value)
                stats['max'] = max(stats['max'], value)
    
    def calculate_rolling_average(self, device_id, metric, window_name='1min'):
        """
        Calculate rolling average for a metric
        
        Args:
            device_id: Device identifier
            metric: Metric name
            window_name: Window size ('1min', '5min', '15min')
            
        Returns:
            Dictionary with mean, std, min, max
        """
        window_data = self.windows[window_name]['data'][device_id][metric]
        
        if not window_data:
            return None
        
        values = [v for _, v in window_data]
        
        return {
            'mean': np.mean(values),
            'std': np.std(values),
            'min': np.min(values),
            'max': np.max(values),
            'count': len(values),
            'latest': values[-1] if values else None
        }
    
    def calculate_aggregate_stats(self, metric):
        """
        Calculate aggregate statistics for a metric across all devices
        
        Args:
            metric: Metric name
            
        Returns:
            Dictionary with aggregated statistics
        """
        stats = self.global_stats[metric]
        
        if stats['count'] == 0:
            return None
        
        mean = stats['sum'] / stats['count']
        variance = (stats['sum_sq'] / stats['count']) - (mean ** 2)
        std = np.sqrt(max(0, variance))
        
        return {
            'mean': mean,
            'std': std,
            'min': stats['min'],
            'max': stats['max'],
            'count': stats['count']
        }
    
    def detect_anomalies(self, message):
        """
        Detect anomalies using statistical methods
        
        Args:
            message: Sensor data message
            
        Returns:
            List of detected anomalies
        """
        anomalies = []
        device_id = message['device_id']
        measurements = message['measurements']
        
        # Check each metric
        for metric, value in measurements.items():
            if not isinstance(value, (int, float)):
                continue
            
            # Get global statistics
            global_stats = self.calculate_aggregate_stats(metric)
            
            if global_stats and global_stats['count'] > 30:
                mean = global_stats['mean']
                std = global_stats['std']
                
                # Z-score method (3-sigma rule)
                if std > 0:
                    z_score = abs(value - mean) / std
                    if z_score > 3:
                        anomalies.append({
                            'metric': metric,
                            'value': value,
                            'z_score': z_score,
                            'mean': mean,
                            'std': std
                        })
        
        return anomalies
    
    def print_analytics(self, interval=10):
        """
        Print analytics summary
        
        Args:
            interval: Print interval counter
        """
        logger.info("\n" + "="*60)
        logger.info("REAL-TIME ANALYTICS SUMMARY")
        logger.info("="*60)
        
        # Global statistics
        logger.info("\n📊 GLOBAL STATISTICS (All Devices)")
        logger.info("-" * 60)
        
        for metric in ['temperature', 'humidity', 'smoke', 'co', 'lpg']:
            stats = self.calculate_aggregate_stats(metric)
            if stats:
                logger.info(
                    f"{metric.upper():12s}: "
                    f"μ={stats['mean']:7.3f} "
                    f"σ={stats['std']:6.3f} "
                    f"[{stats['min']:7.3f}, {stats['max']:7.3f}] "
                    f"n={stats['count']}"
                )
        
        # Rolling averages for top devices
        logger.info("\n📈 ROLLING AVERAGES (1-minute window)")
        logger.info("-" * 60)
        
        # Get top 3 active devices
        device_counts = {
            device: sum(stats['count'] for stats in metrics.values())
            for device, metrics in self.device_stats.items()
        }
        top_devices = sorted(
            device_counts.items(),
            key=lambda x: x[1],
            reverse=True
        )[:3]
        
        for device, _ in top_devices:
            logger.info(f"\nDevice: {device}")
            for metric in ['temperature', 'humidity', 'smoke']:
                rolling = self.calculate_rolling_average(device, metric, '1min')
                if rolling:
                    logger.info(
                        f"  {metric:12s}: "
                        f"{rolling['mean']:7.3f} ± {rolling['std']:6.3f} "
                        f"(latest: {rolling['latest']:7.3f})"
                    )
        
        logger.info("\n" + "="*60 + "\n")
    
    def process_message(self, message):
        """
        Process incoming message
        
        Args:
            message: Sensor data message
        """
        # Update windows and statistics
        self.update_windows(message)
        self.update_global_stats(message)
        self.update_device_stats(message)
        
        # Detect anomalies
        anomalies = self.detect_anomalies(message)
        
        if anomalies:
            logger.warning(
                f"\n⚠️  ANOMALY DETECTED - Device: {message['device_id']}"
            )
            for anomaly in anomalies:
                logger.warning(
                    f"  {anomaly['metric']}: {anomaly['value']:.4f} "
                    f"(z-score: {anomaly['z_score']:.2f}, "
                    f"expected: {anomaly['mean']:.4f} ± {anomaly['std']:.4f})"
                )
    
    def run(self, print_interval=100):
        """
        Start streaming analytics
        
        Args:
            print_interval: Messages between analytics prints
        """
        logger.info("🚀 Starting streaming analytics...")
        logger.info(f"Window sizes: {list(self.windows.keys())}")
        logger.info("Press Ctrl+C to stop...\n")
        
        message_count = 0
        start_time = time.time()
        
        try:
            for kafka_message in self.consumer:
                message_count += 1
                
                # Process message
                self.process_message(kafka_message.value)
                
                # Print analytics periodically
                if message_count % print_interval == 0:
                    elapsed = time.time() - start_time
                    throughput = message_count / elapsed
                    
                    logger.info(
                        f"📈 Processed {message_count} messages "
                        f"({throughput:.1f} msg/sec)"
                    )
                    
                    self.print_analytics(message_count)
        
        except KeyboardInterrupt:
            logger.info("\n⚠️  Analytics stopped by user")
        
        except Exception as e:
            logger.error(f"Error during analytics: {str(e)}")
            raise
        
        finally:
            self.close()
    
    def close(self):
        """Close consumer"""
        if self.consumer:
            self.consumer.close()
            logger.info("✓ Analytics consumer closed")


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Streaming Analytics for IoT Data')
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
        '--window',
        type=int,
        default=60,
        help='Window size in seconds'
    )
    parser.add_argument(
        '--print-interval',
        type=int,
        default=100,
        help='Messages between analytics prints'
    )
    
    args = parser.parse_args()
    
    # Initialize analytics
    analytics = StreamingAnalytics(
        bootstrap_servers=args.broker,
        topics=args.topics,
        window_seconds=args.window
    )
    
    # Run analytics
    analytics.run(print_interval=args.print_interval)


if __name__ == "__main__":
    main()
