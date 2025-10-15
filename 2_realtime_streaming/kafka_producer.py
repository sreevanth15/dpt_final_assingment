"""
Kafka Producer for Real-Time IoT Sensor Data Streaming
Reads IoT telemetry data and streams it to Kafka topics
"""

import csv
import json
import time
import argparse
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class IoTDataProducer:
    """
    Kafka producer for streaming IoT sensor data
    """
    
    def __init__(self, bootstrap_servers='localhost:9092', topic='sensor-data'):
        """
        Initialize Kafka producer
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Target Kafka topic
        """
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas
                retries=3,
                max_in_flight_requests_per_connection=1,
                compression_type='gzip',
                linger_ms=10,  # Batch messages for 10ms
                batch_size=16384  # 16KB batch size
            )
            logger.info(f"✓ Connected to Kafka broker at {bootstrap_servers}")
        except KafkaError as e:
            logger.error(f"Failed to connect to Kafka: {str(e)}")
            raise
    
    def load_iot_data(self, file_path):
        """
        Load IoT telemetry data from CSV
        
        Args:
            file_path: Path to IoT data file
            
        Returns:
            List of sensor records
        """
        logger.info(f"Loading IoT data from {file_path}")
        records = []
        
        try:
            with open(file_path, 'r') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    records.append(row)
            
            logger.info(f"Loaded {len(records)} sensor records")
            return records
        
        except FileNotFoundError:
            logger.error(f"File not found: {file_path}")
            raise
        except Exception as e:
            logger.error(f"Error loading data: {str(e)}")
            raise
    
    def prepare_message(self, record):
        """
        Prepare sensor record for Kafka
        
        Args:
            record: Sensor data dictionary
            
        Returns:
            Formatted message dictionary
        """
        try:
            message = {
                'timestamp': float(record['ts']),
                'device_id': record['device'],
                'measurements': {
                    'co': float(record['co']),
                    'humidity': float(record['humidity']),
                    'light': record['light'].lower() == 'true',
                    'lpg': float(record['lpg']),
                    'motion': record['motion'].lower() == 'true',
                    'smoke': float(record['smoke']),
                    'temperature': float(record['temp'])
                },
                'metadata': {
                    'produced_at': datetime.now().isoformat(),
                    'source': 'iot_telemetry_data'
                }
            }
            return message
        except (ValueError, KeyError) as e:
            logger.warning(f"Skipping malformed record: {str(e)}")
            return None
    
    def send_message(self, message, key=None):
        """
        Send message to Kafka topic
        
        Args:
            message: Message dictionary
            key: Optional message key for partitioning
            
        Returns:
            Future object
        """
        try:
            # Use device_id as key for partitioning
            if key is None:
                key = message.get('device_id', 'default')
            
            future = self.producer.send(
                self.topic,
                value=message,
                key=key
            )
            
            return future
        
        except Exception as e:
            logger.error(f"Error sending message: {str(e)}")
            return None
    
    def stream_data(self, records, interval=0.1, batch_size=10, max_messages=None):
        """
        Stream data to Kafka in batches
        
        Args:
            records: List of sensor records
            interval: Seconds between batches
            batch_size: Number of messages per batch
            max_messages: Maximum messages to send (None for all)
        """
        logger.info(f"Starting data stream: batch_size={batch_size}, interval={interval}s")
        
        sent_count = 0
        batch_count = 0
        failed_count = 0
        
        try:
            for i in range(0, len(records), batch_size):
                batch = records[i:i + batch_size]
                batch_count += 1
                
                for record in batch:
                    message = self.prepare_message(record)
                    
                    if message:
                        future = self.send_message(message)
                        
                        if future:
                            try:
                                # Wait for acknowledgment (with timeout)
                                record_metadata = future.get(timeout=10)
                                sent_count += 1
                                
                                if sent_count % 100 == 0:
                                    logger.info(
                                        f"→ Sent {sent_count} messages "
                                        f"(batch {batch_count}, "
                                        f"topic: {record_metadata.topic}, "
                                        f"partition: {record_metadata.partition})"
                                    )
                            
                            except Exception as e:
                                logger.error(f"Message delivery failed: {str(e)}")
                                failed_count += 1
                    
                    else:
                        failed_count += 1
                    
                    # Check max messages limit
                    if max_messages and sent_count >= max_messages:
                        logger.info(f"Reached max messages limit: {max_messages}")
                        break
                
                # Break outer loop if max reached
                if max_messages and sent_count >= max_messages:
                    break
                
                # Wait before next batch
                time.sleep(interval)
            
            # Flush remaining messages
            self.producer.flush()
            
            logger.info(
                f"\n✓ Streaming complete!\n"
                f"  Total sent: {sent_count}\n"
                f"  Failed: {failed_count}\n"
                f"  Batches: {batch_count}"
            )
        
        except KeyboardInterrupt:
            logger.info("\n⚠ Streaming interrupted by user")
        
        except Exception as e:
            logger.error(f"Error during streaming: {str(e)}")
            raise
        
        finally:
            self.close()
    
    def close(self):
        """Close producer connection"""
        if self.producer:
            self.producer.close()
            logger.info("✓ Producer closed")


def main():
    """Main execution function"""
    parser = argparse.ArgumentParser(description='IoT Data Kafka Producer')
    parser.add_argument(
        '--input',
        type=str,
        default='../iot_telemetry_data.csv',
        help='Path to IoT telemetry data file'
    )
    parser.add_argument(
        '--broker',
        type=str,
        default='localhost:9092',
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--topic',
        type=str,
        default='sensor-data',
        help='Kafka topic name'
    )
    parser.add_argument(
        '--interval',
        type=float,
        default=0.1,
        help='Seconds between batches (default: 0.1)'
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=10,
        help='Messages per batch (default: 10)'
    )
    parser.add_argument(
        '--max-messages',
        type=int,
        default=None,
        help='Maximum messages to send (default: all)'
    )
    
    args = parser.parse_args()
    
    # Initialize producer
    producer = IoTDataProducer(
        bootstrap_servers=args.broker,
        topic=args.topic
    )
    
    # Load and stream data
    records = producer.load_iot_data(args.input)
    
    logger.info(
        f"\nConfiguration:\n"
        f"  Data file: {args.input}\n"
        f"  Broker: {args.broker}\n"
        f"  Topic: {args.topic}\n"
        f"  Batch size: {args.batch_size}\n"
        f"  Interval: {args.interval}s\n"
        f"  Max messages: {args.max_messages or 'All'}\n"
    )
    
    producer.stream_data(
        records=records,
        interval=args.interval,
        batch_size=args.batch_size,
        max_messages=args.max_messages
    )


if __name__ == "__main__":
    main()
