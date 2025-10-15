# Data Processing and Streaming Assessment

This repository contains implementations for all four challenges of the Data Processing and Streaming assessment.

## Project Structure

```
dpt-final-assessment/
├── README.md
├── requirements.txt
├── docker-compose.yml
├── setup.sh
├── data/
│   ├── raw/
│   │   └── sample_transactions.csv
│   └── processed/
├── 1_data_preprocessing/
│   ├── README.md
│   ├── preprocessing_spark.py
│   └── preprocessing_notebook.ipynb
├── 2_realtime_streaming/
│   ├── README.md
│   ├── kafka_producer.py
│   ├── kafka_consumer.py
│   ├── ml_model_training.py
│   └── streaming_analytics.py
├── 3_incremental_processing/
│   ├── README.md
│   ├── cdc_setup.py
│   ├── kafka_connect_config.json
│   └── incremental_model.py
└── 4_inmemory_processing/
    ├── README.md
    ├── spark_inmemory.py
    └── performance_benchmark.py
```

## Technologies Used

- **Apache Kafka**: Real-time data streaming and message handling
- **Apache Spark**: Stream processing and in-memory computing
- **Python 3.8+**: Data processing logic and ML models
- **Scikit-learn**: Machine learning models
- **Docker**: Containerization for Kafka, Zookeeper
- **Jupyter Notebooks**: Interactive development and presentation

## Prerequisites

- Python 3.8 or higher
- Docker and Docker Compose
- Java 8 or higher (for Spark)
- At least 8GB RAM

## Quick Start

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd dpt-final-assessment
```

### 2. Set Up the Environment

```bash
# Make setup script executable
chmod +x setup.sh

# Run setup
./setup.sh
```

### 3. Start Kafka and Zookeeper

```bash
docker-compose up -d
```

### 4. Install Python Dependencies

```bash
pip install -r requirements.txt
```

## Challenge Implementation Details

### Challenge 1: Data Preprocessing (30%)

**Location**: `1_data_preprocessing/`

**Features**:
- Missing value imputation (mean, median, mode)
- Data type conversion and validation
- Duplicate removal
- Normalization and standardization
- Feature engineering (temporal features, aggregations, ratios)

**Run**:
```bash
cd 1_data_preprocessing
python preprocessing_spark.py
# OR
jupyter notebook preprocessing_notebook.ipynb
```

### Challenge 2: Real-Time Data Streaming (35%)

**Location**: `2_realtime_streaming/`

**Features**:
- Kafka producer for sensor/log data
- Kafka consumer with stream processing
- Rolling averages and aggregations
- Real-time ML classification/regression
- Multiple topic handling

**Run**:
```bash
cd 2_realtime_streaming

# Terminal 1: Start producer
python kafka_producer.py

# Terminal 2: Start consumer
python kafka_consumer.py
```

### Challenge 3: Incremental Data Processing (25%)

**Location**: `3_incremental_processing/`

**Features**:
- CDC implementation with Kafka Connect
- Incremental model updates
- Change event processing
- Model versioning and persistence

**Run**:
```bash
cd 3_incremental_processing
python cdc_setup.py
python incremental_model.py
```

### Challenge 4: In-Memory Data Processing (10%)

**Location**: `4_inmemory_processing/`

**Features**:
- Spark RDD operations
- DataFrame optimizations
- Caching and persistence strategies
- Performance benchmarking

**Run**:
```bash
cd 4_inmemory_processing
python spark_inmemory.py
```

## Configuration

### Kafka Configuration

- Bootstrap servers: `localhost:9092`
- Zookeeper: `localhost:2181`
- Default topics: `sensor-data`, `transaction-data`, `cdc-events`

### Spark Configuration

- Master: `local[*]` (uses all available cores)
- Memory: 4GB (configurable in scripts)

## Sample Data

Sample datasets are provided in the `data/raw/` directory:
- `sample_transactions.csv`: Customer transaction data
- `sensor_data.csv`: IoT sensor readings

## Testing

Each challenge includes test data and validation scripts. Run tests with:

```bash
pytest tests/
```

## Performance Metrics

The implementation includes performance monitoring:
- Processing latency
- Throughput (messages/second)
- Memory usage
- Model accuracy

## Troubleshooting

### Kafka Connection Issues
```bash
# Check if Kafka is running
docker ps

# View Kafka logs
docker logs kafka
```

### Spark Memory Issues
```bash
# Increase driver memory in scripts
spark = SparkSession.builder \
    .config("spark.driver.memory", "8g") \
    .getOrCreate()
```

### Python Dependencies
```bash
# Reinstall dependencies
pip install -r requirements.txt --force-reinstall
```

## Author

Sreevanth SV

## License

MIT License

## Submission Checklist

- [x] Data Preprocessing with Spark
- [x] Kafka Producer-Consumer application
- [x] Real-time ML analytics
- [x] CDC implementation
- [x] Incremental model updates
- [x] In-memory processing with RDDs/DataFrames
- [x] Performance benchmarks
- [x] Documentation
- [x] Sample data
- [x] Requirements file

## Contact

For questions or issues, please open an issue on GitHub.
