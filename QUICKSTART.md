# 🚀 Quick Start Guide

## Complete Setup in 5 Minutes

### Step 1: Initial Setup (2 minutes)

```bash
# Navigate to project
cd "/Users/sreevanthsv/Desktop/dpt-final assessment"

# Make setup script executable and run
chmod +x setup.sh
./setup.sh
```

This will:
- Create Python virtual environment
- Install all dependencies
- Start Docker containers (Kafka, Zookeeper, PostgreSQL, Kafka Connect)
- Create Kafka topics

### Step 2: Activate Environment

```bash
source venv/bin/activate
```

### Step 3: Run Each Challenge

#### Challenge 1: Data Preprocessing (30%)
```bash
cd 1_data_preprocessing
python preprocessing_spark.py

# Expected output:
# ✓ Loaded 405,184 records
# ✓ Data preprocessing completed successfully!
```

#### Challenge 2: Real-Time Streaming (35%)
```bash
cd ../2_realtime_streaming

# Terminal 1: Train models
python ml_model_training.py

# Terminal 2: Start consumer
python kafka_consumer.py

# Terminal 3: Start producer
python kafka_producer.py --max-messages 500
```

#### Challenge 3: Incremental Processing (25%)
```bash
cd ../3_incremental_processing

# Setup database and CDC
python cdc_setup.py

# Start incremental model
python incremental_model.py &

# Simulate changes
python cdc_setup.py --simulate-changes --duration 30
```

#### Challenge 4: In-Memory Processing (10%)
```bash
cd ../4_inmemory_processing
python spark_inmemory.py
```

---

## Verification Commands

### Check Docker Services
```bash
docker-compose ps

# Should show: kafka, zookeeper, postgres, kafka-connect, schema-registry
```

### Check Kafka Topics
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Should show: sensor-data, transaction-data, cdc-events, processed-data
```

### Check Database
```bash
docker exec postgres psql -U admin -d dataprocessing -c "\dt"

# Should show sensor_data table (after Challenge 3 setup)
```

---

## Common Issues

### Issue: Port already in use
```bash
# Kill process on port 9092
lsof -ti:9092 | xargs kill -9

# Restart Docker
docker-compose down
docker-compose up -d
```

### Issue: Python package errors
```bash
# Reinstall dependencies
pip install -r requirements.txt --force-reinstall
```

### Issue: Kafka not responding
```bash
# Check logs
docker logs kafka

# Restart
docker-compose restart kafka
```

---

## What Each Challenge Does

### 1️⃣ Data Preprocessing
- Loads 405K IoT sensor records
- Cleans missing values
- Normalizes features
- Engineers new features
- Outputs processed Parquet files

### 2️⃣ Real-Time Streaming
- Streams IoT data through Kafka
- Detects anomalies in real-time
- Predicts temperature using ML
- Calculates rolling averages
- Shows throughput metrics

### 3️⃣ Incremental Processing
- Captures database changes (CDC)
- Updates ML models incrementally
- Processes INSERT/UPDATE/DELETE
- Maintains model versions
- Shows online learning

### 4️⃣ In-Memory Processing
- Demonstrates RDD operations
- Shows DataFrame caching benefits
- Compares storage strategies
- Proves 8x speedup with caching
- Uses broadcast variables

---

## Expected Outputs

### Challenge 1
```
=== Data Quality Report ===
Total Rows: 405,184
Total Columns: 9
Duplicates: 123
Columns with Missing Values: 2

✓ Data preprocessing completed successfully!
```

### Challenge 2
```
→ Sent 500 messages to sensor-data
← Processed 500 messages (1,000 msg/sec)
⚠ ANOMALY DETECTED - Device: b8:27:eb:bf:9d:51
  Temperature: 32.5°C (z-score: 3.45)
```

### Challenge 3
```
→ INSERT: New record for device b8:27:eb:bf:9d:51
✓ Updated models with batch of 32 samples
Model version: 5
```

### Challenge 4
```
First execution: 2.450s
Cached execution: 0.310s
Speedup: 7.9x faster
```

---

## Next Steps

1. ✅ All challenges complete
2. 📊 Review generated reports in `data/processed/`
3. 🤖 Check trained models in `models/`
4. 📝 Read detailed READMEs in each challenge directory
5. 🚀 Push to GitHub for submission

---

## Stopping Services

```bash
# Stop all Docker containers
docker-compose down

# Deactivate Python environment
deactivate
```

---

## Need Help?

- Check `README.md` for detailed documentation
- Check `IMPLEMENTATION_SUMMARY.md` for overview
- Check individual challenge READMEs
- Review logs: `docker-compose logs -f`

---

**Total Time: ~5-10 minutes for complete setup and all challenges!**
