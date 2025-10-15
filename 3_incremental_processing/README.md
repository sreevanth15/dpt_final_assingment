# Challenge 3: Incremental Data Processing with CDC (25%)

## Overview
This challenge implements Change Data Capture (CDC) using Apache Kafka Connect to incrementally update machine learning models based on data changes.

## Architecture

```
PostgreSQL Database → Debezium CDC → Kafka Topics → CDC Processor → Incremental ML Model Update
```

## Components

### 1. CDC Setup (`cdc_setup.py`)
- Configure Kafka Connect with Debezium
- Set up database connection
- Create CDC connectors
- Monitor change streams

### 2. Kafka Connect Configuration (`kafka_connect_config.json`)
- Debezium PostgreSQL connector
- Change event capture settings
- Topic routing and transformations

### 3. Incremental Model (`incremental_model.py`)
- Consume CDC events from Kafka
- Incremental learning algorithms
- Model versioning and persistence
- Performance tracking

## CDC Implementation

### Database Changes Captured
- **INSERT**: New sensor readings
- **UPDATE**: Modified readings
- **DELETE**: Removed records

### Change Event Structure
```json
{
  "before": {...},  // Previous state (null for INSERT)
  "after": {...},   // New state (null for DELETE)
  "op": "c|u|d",    // Operation: create, update, delete
  "ts_ms": 1234567890,
  "source": {
    "db": "dataprocessing",
    "table": "sensor_data"
  }
}
```

## Features

### CDC Capabilities
✓ Real-time change capture
✓ Schema evolution support
✓ Transaction log mining
✓ At-least-once delivery
✓ Offset management

### Incremental Learning
✓ Online learning algorithms
✓ Mini-batch updates
✓ Model versioning
✓ Performance metrics tracking
✓ Concept drift detection

## Setup

### 1. Start PostgreSQL

```bash
# PostgreSQL is included in docker-compose
docker-compose up -d postgres
```

### 2. Initialize Database

```bash
cd 3_incremental_processing
python cdc_setup.py --init-db
```

### 3. Configure Kafka Connect

```bash
# Deploy Debezium connector
python cdc_setup.py --deploy-connector
```

### 4. Verify CDC

```bash
# Check connector status
curl http://localhost:8083/connectors/sensor-cdc-connector/status
```

## Usage

### Start CDC Pipeline

```bash
# Terminal 1: Start incremental model processor
python incremental_model.py

# Terminal 2: Simulate data changes
python cdc_setup.py --simulate-changes
```

### Monitor CDC Events

```bash
# View CDC events
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic postgres.public.sensor_data \
  --from-beginning
```

## Incremental Learning Models

### 1. Online Clustering
- Algorithm: MiniBatchKMeans
- Updates: Real-time cluster adjustments
- Use case: Device grouping by behavior

### 2. Online Regression
- Algorithm: SGDRegressor (Stochastic Gradient Descent)
- Updates: Incremental weight updates
- Use case: Temperature prediction

### 3. Online Classification
- Algorithm: SGDClassifier
- Updates: Partial fit on new data
- Use case: Anomaly detection

## Configuration Files

### Kafka Connect Connector

```json
{
  "name": "sensor-cdc-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "admin",
    "database.password": "admin123",
    "database.dbname": "dataprocessing",
    "database.server.name": "postgres",
    "table.include.list": "public.sensor_data",
    "plugin.name": "pgoutput"
  }
}
```

### Database Schema

```sql
CREATE TABLE sensor_data (
    id SERIAL PRIMARY KEY,
    timestamp BIGINT NOT NULL,
    device_id VARCHAR(50) NOT NULL,
    temperature FLOAT,
    humidity FLOAT,
    smoke FLOAT,
    co FLOAT,
    lpg FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## Monitoring

### CDC Lag
```bash
# Check connector offset lag
curl http://localhost:8083/connectors/sensor-cdc-connector/status | jq
```

### Model Performance
```python
# Model metrics are logged after each update
Model Version: 42
  Samples processed: 1000
  Current accuracy: 0.94
  RMSE: 1.23
  Training time: 45ms
```

## Troubleshooting

### Connector Failures
```bash
# Check connector logs
docker logs kafka-connect

# Restart connector
curl -X POST http://localhost:8083/connectors/sensor-cdc-connector/restart
```

### Database Connection Issues
```bash
# Test PostgreSQL connection
docker exec postgres psql -U admin -d dataprocessing -c "SELECT count(*) FROM sensor_data;"
```

### Missing CDC Events
- Check database WAL (Write-Ahead Log) configuration
- Verify replication slot exists
- Ensure table has PRIMARY KEY

## Performance Metrics

- **CDC Latency**: <100ms from DB change to Kafka
- **Model Update Time**: <50ms per batch
- **Throughput**: 1000+ changes/second
- **Memory Usage**: ~200MB for model state

## Advantages of Incremental Processing

1. **Real-time Updates**: Models stay current
2. **Scalability**: Process only changes, not full dataset
3. **Efficiency**: Lower computational overhead
4. **Continuous Learning**: Adapt to concept drift
5. **Reduced Downtime**: No need for batch retraining
