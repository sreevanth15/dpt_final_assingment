"""
CDC (Change Data Capture) Setup for Incremental Data Processing
Configures Kafka Connect with Debezium for PostgreSQL CDC
"""

import psycopg2
import json
import requests
import time
import csv
import random
from datetime import datetime
import argparse
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CDCSetup:
    """
    Setup and manage CDC with Kafka Connect
    """
    
    def __init__(self,
                 db_config=None,
                 kafka_connect_url='http://localhost:8083'):
        """
        Initialize CDC setup
        
        Args:
            db_config: PostgreSQL configuration
            kafka_connect_url: Kafka Connect REST API URL
        """
        self.kafka_connect_url = kafka_connect_url
        
        if db_config is None:
            self.db_config = {
                'host': 'localhost',
                'port': 5432,
                'database': 'dataprocessing',
                'user': 'admin',
                'password': 'admin123'
            }
        else:
            self.db_config = db_config
        
        logger.info("CDC Setup initialized")
    
    def init_database(self):
        """Initialize PostgreSQL database and create tables"""
        logger.info("Initializing database...")
        
        try:
            # Connect to PostgreSQL
            conn = psycopg2.connect(**self.db_config)
            conn.autocommit = True
            cursor = conn.cursor()
            
            # Create sensor_data table
            cursor.execute("""
                DROP TABLE IF EXISTS sensor_data CASCADE;
                
                CREATE TABLE sensor_data (
                    id SERIAL PRIMARY KEY,
                    timestamp BIGINT NOT NULL,
                    device_id VARCHAR(50) NOT NULL,
                    temperature FLOAT,
                    humidity FLOAT,
                    smoke FLOAT,
                    co FLOAT,
                    lpg FLOAT,
                    light BOOLEAN,
                    motion BOOLEAN,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                
                CREATE INDEX idx_device_timestamp ON sensor_data(device_id, timestamp);
                CREATE INDEX idx_created_at ON sensor_data(created_at);
            """)
            
            logger.info("✓ Created sensor_data table")
            
            # Enable logical replication (required for CDC)
            cursor.execute("ALTER TABLE sensor_data REPLICA IDENTITY FULL;")
            logger.info("✓ Enabled replica identity for CDC")
            
            # Create trigger for updated_at
            cursor.execute("""
                CREATE OR REPLACE FUNCTION update_updated_at_column()
                RETURNS TRIGGER AS $$
                BEGIN
                    NEW.updated_at = CURRENT_TIMESTAMP;
                    RETURN NEW;
                END;
                $$ language 'plpgsql';
                
                CREATE TRIGGER update_sensor_data_updated_at 
                    BEFORE UPDATE ON sensor_data 
                    FOR EACH ROW 
                    EXECUTE FUNCTION update_updated_at_column();
            """)
            
            logger.info("✓ Created update trigger")
            
            cursor.close()
            conn.close()
            
            logger.info("✓ Database initialized successfully")
            return True
        
        except Exception as e:
            logger.error(f"Database initialization failed: {str(e)}")
            return False
    
    def load_initial_data(self, csv_file='../iot_telemetry_data.csv', limit=1000):
        """
        Load initial data from CSV into database
        
        Args:
            csv_file: Path to CSV file
            limit: Number of records to load
        """
        logger.info(f"Loading initial data from {csv_file}...")
        
        try:
            conn = psycopg2.connect(**self.db_config)
            cursor = conn.cursor()
            
            with open(csv_file, 'r') as f:
                reader = csv.DictReader(f)
                count = 0
                
                for row in reader:
                    if count >= limit:
                        break
                    
                    try:
                        cursor.execute("""
                            INSERT INTO sensor_data 
                            (timestamp, device_id, temperature, humidity, smoke, co, lpg, light, motion)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """, (
                            int(float(row['ts'])),
                            row['device'],
                            float(row['temp']),
                            float(row['humidity']),
                            float(row['smoke']),
                            float(row['co']),
                            float(row['lpg']),
                            row['light'].lower() == 'true',
                            row['motion'].lower() == 'true'
                        ))
                        count += 1
                    
                    except Exception as e:
                        logger.warning(f"Skipping row: {str(e)}")
                        continue
                
                conn.commit()
                logger.info(f"✓ Loaded {count} records into database")
            
            cursor.close()
            conn.close()
            return True
        
        except Exception as e:
            logger.error(f"Failed to load data: {str(e)}")
            return False
    
    def check_kafka_connect(self):
        """Check if Kafka Connect is available"""
        try:
            response = requests.get(f"{self.kafka_connect_url}/connectors")
            if response.status_code == 200:
                logger.info("✓ Kafka Connect is available")
                return True
            else:
                logger.error(f"Kafka Connect returned status: {response.status_code}")
                return False
        
        except requests.exceptions.ConnectionError:
            logger.error("Cannot connect to Kafka Connect. Is it running?")
            return False
    
    def deploy_connector(self, config_file='kafka_connect_config.json'):
        """
        Deploy Debezium connector to Kafka Connect
        
        Args:
            config_file: Path to connector configuration
        """
        logger.info("Deploying CDC connector...")
        
        # Check Kafka Connect availability
        if not self.check_kafka_connect():
            logger.error("Kafka Connect not available. Start it first.")
            return False
        
        try:
            # Load connector configuration
            with open(config_file, 'r') as f:
                config = json.load(f)
            
            connector_name = config['name']
            
            # Delete existing connector if present
            delete_url = f"{self.kafka_connect_url}/connectors/{connector_name}"
            requests.delete(delete_url)
            time.sleep(2)
            
            # Deploy new connector
            headers = {'Content-Type': 'application/json'}
            response = requests.post(
                f"{self.kafka_connect_url}/connectors",
                json=config,
                headers=headers
            )
            
            if response.status_code in [200, 201]:
                logger.info(f"✓ Connector '{connector_name}' deployed successfully")
                
                # Wait for connector to start
                time.sleep(5)
                
                # Check connector status
                status_response = requests.get(
                    f"{self.kafka_connect_url}/connectors/{connector_name}/status"
                )
                
                if status_response.status_code == 200:
                    status = status_response.json()
                    logger.info(f"Connector status: {status['connector']['state']}")
                    for task in status.get('tasks', []):
                        logger.info(f"  Task {task['id']}: {task['state']}")
                
                return True
            
            else:
                logger.error(f"Failed to deploy connector: {response.text}")
                return False
        
        except Exception as e:
            logger.error(f"Connector deployment failed: {str(e)}")
            return False
    
    def simulate_changes(self, duration=60, interval=1):
        """
        Simulate database changes for CDC testing
        
        Args:
            duration: How long to run (seconds)
            interval: Seconds between changes
        """
        logger.info(f"Simulating data changes for {duration} seconds...")
        
        try:
            conn = psycopg2.connect(**self.db_config)
            cursor = conn.cursor()
            
            # Get existing device IDs
            cursor.execute("SELECT DISTINCT device_id FROM sensor_data LIMIT 10")
            devices = [row[0] for row in cursor.fetchall()]
            
            if not devices:
                logger.error("No devices found in database")
                return
            
            start_time = time.time()
            change_count = 0
            
            while time.time() - start_time < duration:
                operation = random.choice(['INSERT', 'UPDATE', 'DELETE'])
                device = random.choice(devices)
                
                if operation == 'INSERT':
                    # Insert new record
                    cursor.execute("""
                        INSERT INTO sensor_data 
                        (timestamp, device_id, temperature, humidity, smoke, co, lpg, light, motion)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                        int(time.time()),
                        device,
                        random.uniform(15, 30),
                        random.uniform(30, 80),
                        random.uniform(0.01, 0.05),
                        random.uniform(0.001, 0.01),
                        random.uniform(0.005, 0.015),
                        random.choice([True, False]),
                        random.choice([True, False])
                    ))
                    logger.info(f"→ INSERT: New record for device {device}")
                
                elif operation == 'UPDATE':
                    # Update existing record
                    cursor.execute("""
                        UPDATE sensor_data 
                        SET temperature = %s, humidity = %s 
                        WHERE device_id = %s 
                        AND id = (
                            SELECT id FROM sensor_data 
                            WHERE device_id = %s 
                            ORDER BY created_at DESC 
                            LIMIT 1
                        )
                    """, (
                        random.uniform(15, 30),
                        random.uniform(30, 80),
                        device,
                        device
                    ))
                    logger.info(f"→ UPDATE: Modified record for device {device}")
                
                else:  # DELETE
                    # Delete oldest record for device
                    cursor.execute("""
                        DELETE FROM sensor_data 
                        WHERE id = (
                            SELECT id FROM sensor_data 
                            WHERE device_id = %s 
                            ORDER BY created_at ASC 
                            LIMIT 1
                        )
                    """, (device,))
                    logger.info(f"→ DELETE: Removed record for device {device}")
                
                conn.commit()
                change_count += 1
                
                time.sleep(interval)
            
            logger.info(f"✓ Simulation complete: {change_count} changes made")
            
            cursor.close()
            conn.close()
        
        except Exception as e:
            logger.error(f"Simulation failed: {str(e)}")


def main():
    """Main execution function"""
    parser = argparse.ArgumentParser(description='CDC Setup for Incremental Processing')
    parser.add_argument(
        '--init-db',
        action='store_true',
        help='Initialize database and create tables'
    )
    parser.add_argument(
        '--load-data',
        action='store_true',
        help='Load initial data from CSV'
    )
    parser.add_argument(
        '--deploy-connector',
        action='store_true',
        help='Deploy Debezium connector'
    )
    parser.add_argument(
        '--simulate-changes',
        action='store_true',
        help='Simulate database changes'
    )
    parser.add_argument(
        '--duration',
        type=int,
        default=60,
        help='Duration for simulation (seconds)'
    )
    
    args = parser.parse_args()
    
    # Initialize CDC setup
    cdc = CDCSetup()
    
    if args.init_db:
        cdc.init_database()
    
    if args.load_data:
        cdc.load_initial_data()
    
    if args.deploy_connector:
        cdc.deploy_connector()
    
    if args.simulate_changes:
        cdc.simulate_changes(duration=args.duration)
    
    # If no arguments, run complete setup
    if not any([args.init_db, args.load_data, args.deploy_connector, args.simulate_changes]):
        logger.info("\n" + "="*60)
        logger.info("Running Complete CDC Setup")
        logger.info("="*60 + "\n")
        
        if cdc.init_database():
            if cdc.load_initial_data():
                if cdc.deploy_connector():
                    logger.info("\n✓ CDC Setup Complete!")
                    logger.info("\nYou can now:")
                    logger.info("  1. Run incremental_model.py to process CDC events")
                    logger.info("  2. Run --simulate-changes to test CDC")


if __name__ == "__main__":
    main()
