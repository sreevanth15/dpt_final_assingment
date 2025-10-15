"""
Data Preprocessing Challenge - Apache Spark Implementation
Handles missing values, data type inconsistencies, duplicates, 
normalization, and feature engineering
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, isnan, count, mean, stddev, min as spark_min, max as spark_max,
    to_date, year, month, dayofweek, hour, date_format, lit, concat,
    avg, sum as spark_sum, lag, lead, coalesce, trim, lower, upper,
    regexp_replace, round as spark_round, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, FloatType, DateType, TimestampType, BooleanType
)
from pyspark.sql.window import Window
from pyspark.ml.feature import (
    StandardScaler, MinMaxScaler, VectorAssembler, 
    StringIndexer, OneHotEncoder, Bucketizer
)
from pyspark.ml import Pipeline
import argparse
import os
from datetime import datetime
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DataPreprocessor:
    """
    Comprehensive data preprocessing using Apache Spark
    """
    
    def __init__(self, app_name="DataPreprocessing"):
        """Initialize Spark session"""
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.driver.memory", "4g") \
            .config("spark.executor.memory", "4g") \
            .config("spark.sql.adaptive.enabled", "true") \
            .master("local[*]") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized successfully")
    
    def load_data(self, file_path, file_format="csv", **options):
        """
        Load data from various sources
        
        Args:
            file_path: Path to data file
            file_format: Format (csv, parquet, json)
            **options: Additional read options
        """
        logger.info(f"Loading data from {file_path}")
        
        default_options = {
            "header": "true",
            "inferSchema": "true"
        }
        default_options.update(options)
        
        df = self.spark.read.format(file_format).options(**default_options).load(file_path)
        logger.info(f"Loaded {df.count()} rows and {len(df.columns)} columns")
        
        return df
    
    def analyze_data_quality(self, df):
        """
        Analyze data quality issues
        
        Returns:
            Dictionary with quality metrics
        """
        logger.info("Analyzing data quality...")
        
        total_rows = df.count()
        quality_report = {
            "total_rows": total_rows,
            "total_columns": len(df.columns),
            "missing_values": {},
            "data_types": {},
            "duplicates": 0
        }
        
        # Check missing values for each column
        for column in df.columns:
            col_type = dict(df.dtypes)[column]
            
            # For string columns
            if col_type == 'string':
                null_count = df.filter(
                    col(column).isNull() | 
                    (col(column) == "") |
                    (col(column) == "null") |
                    (col(column) == "NULL")
                ).count()
            # For numeric columns (double, float, int, bigint)
            elif col_type in ['double', 'float']:
                null_count = df.filter(
                    col(column).isNull() | 
                    isnan(col(column))
                ).count()
            # For other types (boolean, int, etc.) - just check null
            else:
                null_count = df.filter(col(column).isNull()).count()
            
            if null_count > 0:
                quality_report["missing_values"][column] = {
                    "count": null_count,
                    "percentage": round((null_count / total_rows) * 100, 2)
                }
        
        # Check data types
        for field in df.schema.fields:
            quality_report["data_types"][field.name] = str(field.dataType)
        
        # Check duplicates
        quality_report["duplicates"] = total_rows - df.dropDuplicates().count()
        
        logger.info(f"Quality Analysis Complete: {quality_report['duplicates']} duplicates found")
        return quality_report
    
    def handle_missing_values(self, df, strategy="smart"):
        """
        Handle missing values using various strategies
        
        Args:
            df: Input DataFrame
            strategy: 'smart', 'drop', 'mean', 'median', 'mode'
        """
        logger.info(f"Handling missing values with strategy: {strategy}")
        
        if strategy == "drop":
            return df.dropna()
        
        # Smart strategy: different handling for different types
        # First, convert all columns to proper types and replace empty strings with nulls
        for column in df.columns:
            col_type = dict(df.dtypes)[column]
            
            # For string columns that should be numeric, replace empty with null first
            if col_type == 'string' and column != 'device':
                df = df.withColumn(
                    column,
                    when((col(column) == "") | (col(column).isNull()), lit(None))
                    .otherwise(col(column))
                )
                # Now safe to cast
                df = df.withColumn(column, col(column).cast('double'))
            # For the device column, replace null representations
            elif col_type == 'string':
                df = df.withColumn(
                    column,
                    when(
                        col(column).isin("", "null", "NULL", "NA", "N/A", "nan", "NaN"),
                        lit(None)
                    ).otherwise(col(column))
                )
        
        # Now handle missing values per column type
        for column in df.columns:
            col_type = dict(df.dtypes)[column]
            
            # Numerical columns: mean imputation
            if col_type in ['int', 'bigint', 'double', 'float']:
                mean_value = df.select(mean(col(column))).first()[0]
                if mean_value is not None:
                    df = df.withColumn(
                        column,
                        coalesce(col(column), lit(mean_value))
                    )
            
            # String columns: mode imputation
            elif col_type == 'string':
                mode_value = df.groupBy(column).count() \
                    .orderBy(col("count").desc()) \
                    .first()
                
                if mode_value is not None and mode_value[0] is not None:
                    df = df.withColumn(
                        column,
                        coalesce(col(column), lit(mode_value[0]))
                    )
                else:
                    df = df.withColumn(
                        column,
                        coalesce(col(column), lit("UNKNOWN"))
                    )
        
        logger.info("Missing values handled successfully")
        return df
    
    def fix_data_types(self, df):
        """
        Fix data type inconsistencies
        """
        logger.info("Fixing data type inconsistencies...")
        
        for column in df.columns:
            col_lower = column.lower()
            
            # Date columns
            if any(keyword in col_lower for keyword in ['date', 'time', 'timestamp']):
                df = df.withColumn(
                    column,
                    to_date(col(column))
                )
            
            # Amount/Price columns
            elif any(keyword in col_lower for keyword in ['amount', 'price', 'cost', 'revenue']):
                df = df.withColumn(
                    column,
                    regexp_replace(col(column), "[^0-9.]", "").cast(DoubleType())
                )
            
            # ID columns
            elif 'id' in col_lower:
                # Keep as string for IDs
                df = df.withColumn(column, col(column).cast(StringType()))
            
            # Quantity columns
            elif any(keyword in col_lower for keyword in ['quantity', 'count', 'number']):
                df = df.withColumn(
                    column,
                    regexp_replace(col(column), "[^0-9]", "").cast(IntegerType())
                )
        
        logger.info("Data types fixed successfully")
        return df
    
    def remove_duplicates(self, df, subset=None, keep='first'):
        """
        Remove duplicate records
        
        Args:
            df: Input DataFrame
            subset: List of columns to consider for duplicates
            keep: 'first', 'last', or 'none'
        """
        logger.info("Removing duplicates...")
        
        initial_count = df.count()
        
        if keep == 'none':
            # Remove all duplicates
            df = df.dropDuplicates(subset=subset)
        else:
            # Keep first or last
            if subset:
                window = Window.partitionBy(subset).orderBy(
                    col(df.columns[0]).desc() if keep == 'last' else col(df.columns[0])
                )
            else:
                window = Window.partitionBy(df.columns).orderBy(lit(1))
            
            df = df.dropDuplicates(subset=subset)
        
        final_count = df.count()
        duplicates_removed = initial_count - final_count
        
        logger.info(f"Removed {duplicates_removed} duplicate records")
        return df
    
    def normalize_features(self, df, columns=None, method='minmax'):
        """
        Normalize numerical features
        
        Args:
            df: Input DataFrame
            columns: List of columns to normalize
            method: 'minmax' or 'standard'
        """
        logger.info(f"Normalizing features using {method} method...")
        
        if columns is None:
            # Auto-detect numerical columns
            columns = [
                field.name for field in df.schema.fields
                if isinstance(field.dataType, (IntegerType, DoubleType, FloatType))
            ]
        
        if not columns:
            logger.warning("No numerical columns found for normalization")
            return df
        
        # Simple column-by-column normalization to avoid Vector extraction issues
        for column in columns:
            if method == 'minmax':
                # Min-Max normalization: (x - min) / (max - min)
                stats = df.select(
                    spark_min(col(column)).alias('min_val'),
                    spark_max(col(column)).alias('max_val')
                ).first()
                
                min_val = stats['min_val']
                max_val = stats['max_val']
                
                if min_val is not None and max_val is not None and max_val != min_val:
                    df = df.withColumn(
                        f"{column}_normalized",
                        (col(column) - min_val) / (max_val - min_val)
                    )
            else:  # standard
                # Standard normalization: (x - mean) / stddev
                stats = df.select(
                    mean(col(column)).alias('mean_val'),
                    stddev(col(column)).alias('std_val')
                ).first()
                
                mean_val = stats['mean_val']
                std_val = stats['std_val']
                
                if mean_val is not None and std_val is not None and std_val != 0:
                    df = df.withColumn(
                        f"{column}_normalized",
                        (col(column) - mean_val) / std_val
                    )
        
        logger.info(f"Normalized {len(columns)} columns")
        return df
    
    def engineer_features(self, df):
        """
        Create new features from existing data
        """
        logger.info("Engineering new features...")
        
        # Temporal features
        date_columns = [
            field.name for field in df.schema.fields
            if isinstance(field.dataType, (DateType, TimestampType))
        ]
        
        for date_col in date_columns:
            df = df.withColumn(f"{date_col}_year", year(col(date_col))) \
                   .withColumn(f"{date_col}_month", month(col(date_col))) \
                   .withColumn(f"{date_col}_dayofweek", dayofweek(col(date_col))) \
                   .withColumn(f"{date_col}_quarter", expr(f"quarter({date_col})"))
            
            # Check if timestamp (has hour)
            if isinstance(df.schema[date_col].dataType, TimestampType):
                df = df.withColumn(f"{date_col}_hour", hour(col(date_col)))
        
        # Numerical feature interactions
        numerical_cols = [
            field.name for field in df.schema.fields
            if isinstance(field.dataType, (IntegerType, DoubleType))
            and not any(suffix in field.name for suffix in ['_year', '_month', '_day', '_hour', '_quarter'])
        ]
        
        # Create ratio features if we have amount-like columns
        amount_cols = [c for c in numerical_cols if 'amount' in c.lower() or 'price' in c.lower()]
        if len(amount_cols) >= 2:
            df = df.withColumn(
                f"{amount_cols[0]}_{amount_cols[1]}_ratio",
                col(amount_cols[0]) / (col(amount_cols[1]) + lit(0.0001))
            )
        
        # Binning numerical features
        if numerical_cols:
            sample_col = numerical_cols[0]
            # Get min and max for binning
            stats = df.select(
                spark_min(col(sample_col)).alias('min'),
                spark_max(col(sample_col)).alias('max')
            ).first()
            
            if stats['min'] is not None and stats['max'] is not None:
                min_val = float(stats['min'])
                max_val = float(stats['max'])
                
                # Create 5 bins
                splits = [min_val] + [min_val + (max_val - min_val) * i / 5 for i in range(1, 5)] + [max_val + 1]
                
                bucketizer = Bucketizer(
                    splits=splits,
                    inputCol=sample_col,
                    outputCol=f"{sample_col}_binned"
                )
                df = bucketizer.transform(df)
        
        # String features: Create length features
        string_cols = [
            field.name for field in df.schema.fields
            if isinstance(field.dataType, StringType)
        ]
        
        for str_col in string_cols[:3]:  # Limit to first 3 to avoid too many features
            df = df.withColumn(
                f"{str_col}_length",
                expr(f"length({str_col})")
            )
        
        logger.info("Feature engineering completed")
        return df
    
    def preprocess_pipeline(self, df, config=None):
        """
        Complete preprocessing pipeline
        
        Args:
            df: Input DataFrame
            config: Configuration dictionary
        """
        logger.info("Starting preprocessing pipeline...")
        
        # Default config
        if config is None:
            config = {
                "handle_missing": True,
                "fix_types": True,
                "remove_duplicates": True,
                "normalize": True,
                "engineer_features": True
            }
        
        # Store original count
        original_count = df.count()
        
        # Step 1: Fix data types
        if config.get("fix_types"):
            df = self.fix_data_types(df)
        
        # Step 2: Handle missing values
        if config.get("handle_missing"):
            df = self.handle_missing_values(df)
        
        # Step 3: Remove duplicates
        if config.get("remove_duplicates"):
            df = self.remove_duplicates(df)
        
        # Step 4: Engineer features
        if config.get("engineer_features"):
            df = self.engineer_features(df)
        
        # Step 5: Normalize features
        if config.get("normalize"):
            df = self.normalize_features(df)
        
        final_count = df.count()
        logger.info(f"Pipeline complete: {original_count} -> {final_count} records")
        
        return df
    
    def save_processed_data(self, df, output_path, format="parquet"):
        """
        Save processed data
        
        Args:
            df: Processed DataFrame
            output_path: Output directory
            format: Output format (parquet, csv, json)
        """
        logger.info(f"Saving processed data to {output_path}")
        
        # Create output directory if it doesn't exist
        os.makedirs(output_path, exist_ok=True)
        
        # Add processing timestamp
        df = df.withColumn("processed_at", lit(datetime.now()))
        
        if format == "csv":
            df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)
        elif format == "json":
            df.coalesce(1).write.mode("overwrite").json(output_path)
        else:  # parquet
            df.write.mode("overwrite").parquet(output_path)
        
        logger.info(f"Data saved successfully in {format} format")
    
    def generate_report(self, original_df, processed_df, output_path):
        """
        Generate preprocessing report
        """
        logger.info("Generating preprocessing report...")
        
        report = {
            "timestamp": datetime.now().isoformat(),
            "original_records": original_df.count(),
            "processed_records": processed_df.count(),
            "original_columns": len(original_df.columns),
            "processed_columns": len(processed_df.columns),
            "new_features_created": len(processed_df.columns) - len(original_df.columns)
        }
        
        # Save report
        report_path = os.path.join(output_path, "preprocessing_report.txt")
        with open(report_path, 'w') as f:
            for key, value in report.items():
                f.write(f"{key}: {value}\n")
        
        logger.info(f"Report saved to {report_path}")
        return report
    
    def stop(self):
        """Stop Spark session"""
        self.spark.stop()
        logger.info("Spark session stopped")


def main():
    """Main execution function"""
    parser = argparse.ArgumentParser(description='Data Preprocessing with Apache Spark')
    parser.add_argument('--input', type=str, default='../iot_telemetry_data.csv',
                       help='Input data file path')
    parser.add_argument('--output', type=str, default='../data/processed/',
                       help='Output directory path')
    parser.add_argument('--format', type=str, default='parquet',
                       choices=['csv', 'parquet', 'json'],
                       help='Output format')
    
    args = parser.parse_args()
    
    # Initialize preprocessor
    preprocessor = DataPreprocessor()
    
    try:
        # Load data
        df = preprocessor.load_data(args.input)
        
        # Analyze quality
        quality_report = preprocessor.analyze_data_quality(df)
        print("\n=== Data Quality Report ===")
        print(f"Total Rows: {quality_report['total_rows']}")
        print(f"Total Columns: {quality_report['total_columns']}")
        print(f"Duplicates: {quality_report['duplicates']}")
        print(f"Columns with Missing Values: {len(quality_report['missing_values'])}")
        
        # Process data
        processed_df = preprocessor.preprocess_pipeline(df)
        
        # Save processed data
        preprocessor.save_processed_data(processed_df, args.output, args.format)
        
        # Generate report
        report = preprocessor.generate_report(df, processed_df, args.output)
        print("\n=== Processing Report ===")
        for key, value in report.items():
            print(f"{key}: {value}")
        
        print("\n✓ Data preprocessing completed successfully!")
        
    except Exception as e:
        logger.error(f"Error during preprocessing: {str(e)}")
        raise
    
    finally:
        preprocessor.stop()


if __name__ == "__main__":
    main()
