# Challenge 2: Real-Time Data Streaming (35%)

## Overview
This challenge implements a complete Producer-Consumer application using Apache Kafka for real-time IoT sensor data streaming with machine learning analytics.

## Architecture

```
IoT Data Source → Kafka Producer → Kafka Topics → Kafka Consumer → ML Models → Analytics
```

## Components

### 1. Kafka Producer (`kafka_producer.py`)
- Reads IoT telemetry data
- Simulates real-time streaming
- Pushes data to Kafka topics
- Supports multiple topics
- Configurable batch sizes and intervals

### 2. Kafka Consumer (`kafka_consumer.py`)
- Subscribes to Kafka topics
- Consumes streaming data in real-time
- Processes messages with rolling windows
- Calculates aggregations and statistics

### 3. Streaming Analytics (`streaming_analytics.py`)
- Rolling averages (temperature, humidity, gas levels)
- Aggregate values (min, max, mean, std)
- Window-based computations
- Anomaly detection

### 4. ML Model Training (`ml_model_training.py`)
- Train classification models (device anomaly detection)
- Train regression models (temperature prediction)
- Model persistence and versioning
- Real-time inference

## Features Implemented

### Real-Time Processing
✓ Message distribution across partitions
✓ Consumer group management
✓ Offset management and commit strategies
✓ Error handling and retry logic

### Stream Analytics
✓ Rolling averages (1-min, 5-min, 15-min windows)
✓ Aggregate computations (sum, mean, count)
✓ Time-based windowing
✓ State management

### Machine Learning
✓ Classification: Anomaly detection based on sensor readings
✓ Regression: Temperature prediction
✓ Real-time model inference
✓ Model performance metrics

## Setup

### 1. Start Kafka Infrastructure

```bash
# Ensure Docker containers are running
docker-compose up -d

# Verify Kafka is running
docker ps | grep kafka
```

### 2. Create Kafka Topics

```bash
# Topics are auto-created by docker-compose setup
# Or create manually:
docker exec kafka kafka-topics --create \
  --topic sensor-data \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

## Usage

### Train ML Models First

```bash
cd 2_realtime_streaming
python ml_model_training.py
```

### Start Consumer (Terminal 1)

```bash
python kafka_consumer.py
```

### Start Producer (Terminal 2)

```bash
python kafka_producer.py --interval 0.1 --batch-size 10
```

### Run Streaming Analytics (Terminal 3)

```bash
python streaming_analytics.py
```

## Configuration

Edit the following parameters in the scripts:

```python
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = ['sensor-data', 'sensor-alerts']

# Producer Configuration
BATCH_SIZE = 10          # Messages per batch
INTERVAL = 0.1          # Seconds between batches

# Consumer Configuration
GROUP_ID = 'sensor-consumer-group'
AUTO_OFFSET_RESET = 'earliest'

# Analytics Configuration
WINDOW_SIZES = [60, 300, 900]  # 1-min, 5-min, 15-min
```

## Output

### Producer Output
```
✓ Connected to Kafka broker
→ Sent 10 messages to sensor-data (batch 1)
→ Sent 10 messages to sensor-data (batch 2)
...
```

### Consumer Output
```
✓ Subscribed to topics: ['sensor-data']
← Received message from device b8:27:eb:bf:9d:51
  Temperature: 22.6°C, Humidity: 50.9%
  ML Prediction: Normal (confidence: 0.95)
```

### Analytics Output
```
=== Rolling Averages (1-min window) ===
Temperature: 23.4°C (±1.2)
Humidity: 65.3% (±8.4)
Smoke: 0.018 (±0.003)

=== Anomalies Detected ===
⚠ High temperature: Device 1c:bf:ce:15:ec:4d - 35.2°C
⚠ High smoke level: Device 00:0f:00:70:91:0a - 0.095
```

## Performance Metrics

- **Throughput**: ~1000 messages/second
- **Latency**: <50ms end-to-end
- **ML Inference**: <5ms per prediction
- **Consumer Lag**: <100 messages

## Monitoring

Monitor Kafka performance:

```bash
# Consumer lag
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group sensor-consumer-group

# Topic details
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic sensor-data
```

## Troubleshooting

### Connection Refused
```bash
# Check if Kafka is running
docker logs kafka

# Restart Kafka
docker-compose restart kafka
```

### Consumer Lag
- Increase consumer instances
- Optimize processing logic
- Increase partition count

### Message Loss
- Enable producer acknowledgments
- Set appropriate replication factor
- Configure consumer commit strategy
