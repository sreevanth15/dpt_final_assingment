# How to Complete Remaining Challenges

This guide explains how to run Challenges 2 and 3 which require Docker services.

## Prerequisites

### 1. Start Docker Desktop
Ensure Docker Desktop is running on your system.

### 2. Start Docker Services
```bash
cd "/Users/sreevanthsv/Desktop/dpt-final assessment"
docker-compose up -d
```

This will start:
- Zookeeper (port 2181)
- Kafka (port 9092)
- PostgreSQL (port 5432)
- Kafka Connect (port 8083)
- Schema Registry (port 8081)

### 3. Verify Services
```bash
# Check all containers are running
docker-compose ps

# Should show 5 services: zookeeper, kafka, postgres, kafka-connect, schema-registry
```

---

## Challenge 2: Real-Time Streaming

### Step 1: Train ML Models (Already Done ✅)
```bash
cd 2_realtime_streaming
source ../venv/bin/activate
python ml_model_training.py
```

**Status:** ✅ Completed
- Models saved to `models/` directory
- Anomaly detector: 990 KB
- Temperature predictor: 18 MB

### Step 2: Start Kafka Producer
```bash
# Terminal 1
cd 2_realtime_streaming
source ../venv/bin/activate
python kafka_producer.py
```

**What it does:**
- Streams IoT data from `iot_telemetry_data.csv`
- Sends to Kafka topic: `iot-telemetry`
- Batch size: 100 records every 1 second
- Total: 405,184 records

**Expected Output:**
```
✓ Connected to Kafka broker
✓ Streaming started...
Sent batch 1: 100 records
Sent batch 2: 100 records
...
```

### Step 3: Start Kafka Consumer (ML Inference)
```bash
# Terminal 2
cd 2_realtime_streaming
source ../venv/bin/activate
python kafka_consumer.py
```

**What it does:**
- Consumes from `iot-telemetry` topic
- Runs ML inference on each record:
  - Anomaly detection (Isolation Forest)
  - Temperature prediction (Random Forest)
- Publishes results to `iot-predictions` topic
- Logs anomalies and predictions

**Expected Output:**
```
✓ Consumer connected
✓ Loaded ML models
Processing record 1...
  → Anomaly: False
  → Predicted temp: 22.5°C (Actual: 22.3°C)
⚠️  ANOMALY DETECTED in record 42!
  → Sensor readings: {co: 0.005, temp: 35.2, ...}
```

### Step 4: Start Streaming Analytics (Optional)
```bash
# Terminal 3
cd 2_realtime_streaming
source ../venv/bin/activate
python streaming_analytics.py
```

**What it does:**
- Rolling window analytics:
  - 1-minute window
  - 5-minute window
  - 15-minute window
- Statistical anomaly detection
- Publishes aggregates to `iot-analytics` topic

**Expected Output:**
```
Window: 1-min
  Avg temp: 22.5°C
  Avg humidity: 45.2%
  Anomalies: 0
  
Window: 5-min
  Avg temp: 22.7°C
  Avg humidity: 44.8%
  Anomalies: 2
```

### Step 5: Monitor Kafka Topics
```bash
# List topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Consume from predictions topic
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic iot-predictions \
  --from-beginning
```

---

## Challenge 3: Incremental Data Processing (CDC)

### Step 1: Setup PostgreSQL and CDC
```bash
cd 3_incremental_processing
source ../venv/bin/activate
python cdc_setup.py
```

**What it does:**
- Creates `iot_sensors` table in PostgreSQL
- Configures Debezium connector for CDC
- Inserts initial 1,000 sample records
- Simulates 100 updates, 50 inserts, 20 deletes

**Expected Output:**
```
✓ PostgreSQL connection established
✓ Table 'iot_sensors' created
✓ Debezium connector deployed
✓ Inserted 1,000 initial records
✓ Simulated 100 updates
✓ Simulated 50 inserts
✓ Simulated 20 deletes
✓ CDC setup complete
```

### Step 2: Run Incremental Model Training
```bash
# Terminal 1 (keep CDC running)
cd 3_incremental_processing
source ../venv/bin/activate
python incremental_model.py
```

**What it does:**
- Consumes CDC events from `postgres.public.iot_sensors` topic
- Updates ML models incrementally using `partial_fit()`:
  - **SGDClassifier:** Anomaly detection (online learning)
  - **SGDRegressor:** Temperature prediction (online learning)
  - **MiniBatchKMeans:** Sensor clustering (online learning)
- Logs model performance metrics

**Expected Output:**
```
✓ Connected to Kafka CDC topic
✓ Initial models trained on 1,000 records
✓ Incremental learning started...

Processing CDC event 1 (INSERT):
  → Updated anomaly model
  → Current accuracy: 92.3%
  
Processing CDC event 2 (UPDATE):
  → Updated temperature model
  → Current RMSE: 1.05°C
  
Processing CDC event 3 (UPDATE):
  → Updated clustering model
  → Cluster assignments updated
  
...

Processed 170 CDC events
✓ Models updated incrementally
Final metrics:
  - Anomaly detection accuracy: 93.1%
  - Temperature RMSE: 1.02°C
  - Number of clusters: 3
```

### Step 3: Verify Debezium Connector
```bash
# Check connector status
curl http://localhost:8083/connectors/iot-postgres-connector/status

# List all connectors
curl http://localhost:8083/connectors
```

**Expected Response:**
```json
{
  "name": "iot-postgres-connector",
  "connector": {
    "state": "RUNNING",
    "worker_id": "kafka-connect:8083"
  },
  "tasks": [{
    "id": 0,
    "state": "RUNNING",
    "worker_id": "kafka-connect:8083"
  }]
}
```

### Step 4: Monitor CDC Events
```bash
# Consume CDC events directly
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic postgres.public.iot_sensors \
  --from-beginning
```

---

## Cleanup

### Stop All Services
```bash
# Stop Docker containers
cd "/Users/sreevanthsv/Desktop/dpt-final assessment"
docker-compose down

# Or keep volumes (preserves data)
docker-compose down -v
```

### Clear Kafka Topics (if needed)
```bash
# Delete a topic
docker exec -it kafka kafka-topics --delete \
  --bootstrap-server localhost:9092 \
  --topic iot-telemetry
```

---

## Troubleshooting

### Issue: "Connection refused" to Kafka
**Solution:**
```bash
# Check Kafka is running
docker ps | grep kafka

# View Kafka logs
docker logs kafka

# Restart Kafka
docker-compose restart kafka
```

### Issue: "Cannot connect to PostgreSQL"
**Solution:**
```bash
# Check PostgreSQL is running
docker ps | grep postgres

# Test connection
docker exec -it postgres psql -U iot_user -d iot_db -c "\dt"

# View logs
docker logs postgres
```

### Issue: Debezium connector not running
**Solution:**
```bash
# Check Kafka Connect logs
docker logs kafka-connect

# Restart connector
curl -X POST http://localhost:8083/connectors/iot-postgres-connector/restart

# Delete and recreate connector
curl -X DELETE http://localhost:8083/connectors/iot-postgres-connector
python cdc_setup.py
```

### Issue: "Topic not found"
**Solution:**
```bash
# Create topic manually
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic iot-telemetry \
  --partitions 3 \
  --replication-factor 1
```

---

## Expected Timeline

| Task | Duration |
|------|----------|
| Docker services startup | 2-3 minutes |
| Kafka producer (full dataset) | 67-70 minutes (405K records @ 100/sec) |
| Kafka consumer (real-time) | Continuous |
| Streaming analytics | Continuous |
| CDC setup | 1-2 minutes |
| Incremental model training | 2-3 minutes |

**Note:** You can reduce the dataset size in `kafka_producer.py` (line 60) for faster testing:
```python
# Change from:
df = pd.read_csv(filepath)

# To (first 10,000 records):
df = pd.read_csv(filepath, nrows=10000)
```

---

## Verification Checklist

- [ ] Docker services running (5 containers)
- [ ] Kafka topics created (`iot-telemetry`, `iot-predictions`, `iot-analytics`)
- [ ] Producer streaming data
- [ ] Consumer processing with ML inference
- [ ] Streaming analytics calculating windows
- [ ] PostgreSQL table created and populated
- [ ] Debezium connector running
- [ ] Incremental model consuming CDC events
- [ ] Model metrics improving over time

---

**Ready to proceed?**
1. Start Docker Desktop
2. Run: `docker-compose up -d`
3. Follow steps above for Challenges 2 & 3

For questions or issues, refer to individual README files in each challenge directory.
