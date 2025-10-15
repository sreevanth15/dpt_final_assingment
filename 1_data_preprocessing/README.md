# Challenge 1: Data Preprocessing (30%)

## Overview
This challenge demonstrates comprehensive data preprocessing using Apache Spark, handling various data quality issues and feature engineering tasks.

## Features Implemented

### 1. Missing Value Handling
- **Numerical columns**: Mean/Median imputation
- **Categorical columns**: Mode imputation
- **Advanced**: Forward fill, backward fill options

### 2. Data Type Inconsistencies
- Automatic type detection and conversion
- Date/timestamp parsing
- Numeric string conversion
- Boolean standardization

### 3. Duplicate Removal
- Row-level deduplication
- Subset-based duplicate detection
- Keep first/last/none strategies

### 4. Normalization/Standardization
- **Min-Max Normalization**: Scale to [0,1]
- **Z-Score Standardization**: Mean=0, Std=1
- **Robust Scaling**: Using median and IQR

### 5. Feature Engineering
- **Temporal Features**: Day, Month, Year, DayOfWeek, Hour
- **Aggregation Features**: Rolling means, sums
- **Ratio Features**: Custom business ratios
- **Binning**: Categorical from continuous
- **One-Hot Encoding**: Categorical expansion

## Files

- `preprocessing_spark.py`: Main Spark preprocessing script
- `preprocessing_notebook.ipynb`: Interactive Jupyter notebook
- `README.md`: This file

## Usage

### Using Python Script

```bash
# Run with default settings (uses iot_telemetry_data.csv)
python preprocessing_spark.py

# Run with custom input
python preprocessing_spark.py --input ../iot_telemetry_data.csv --output ../data/processed/
```

### Using Jupyter Notebook

```bash
jupyter notebook preprocessing_notebook.ipynb
```

## Input Data Format

IoT Telemetry Data CSV format with headers:
- `ts`: Timestamp (Unix epoch)
- `device`: Device MAC address
- `co`: Carbon monoxide level
- `humidity`: Humidity percentage
- `light`: Light sensor (boolean)
- `lpg`: LPG gas level
- `motion`: Motion sensor (boolean)
- `smoke`: Smoke level
- `temp`: Temperature in Celsius

## Output

Processed data with:
- No missing values
- Consistent data types
- No duplicates
- Normalized numerical features
- Engineered features
- Quality report

## Performance Metrics

- Processing time
- Records processed
- Missing values handled
- Duplicates removed
- Features created

## Example

```python
from preprocessing_spark import DataPreprocessor

# Initialize
preprocessor = DataPreprocessor(spark_session)

# Load and process IoT data
df = preprocessor.load_data('../iot_telemetry_data.csv')
processed_df = preprocessor.preprocess_pipeline(df)

# Save
preprocessor.save_processed_data(processed_df, '../data/processed/')
```
