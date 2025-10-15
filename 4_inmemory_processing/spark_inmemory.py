"""
In-Memory Data Processing with Apache Spark
Demonstrates RDD and DataFrame operations with caching for performance
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, min as spark_min, max as spark_max, count, stddev
from pyspark import StorageLevel
import time
import argparse
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class InMemoryProcessor:
    """
    In-memory data processing with Spark RDDs and DataFrames
    """
    
    def __init__(self, app_name="InMemoryProcessing"):
        """Initialize Spark session with in-memory optimizations"""
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.driver.memory", "4g") \
            .config("spark.executor.memory", "4g") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.default.parallelism", "8") \
            .config("spark.sql.shuffle.partitions", "8") \
            .master("local[*]") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("✓ Spark session initialized for in-memory processing")
    
    def load_data(self, file_path):
        """
        Load data into DataFrame
        
        Args:
            file_path: Path to data file
            
        Returns:
            Spark DataFrame
        """
        logger.info(f"Loading data from {file_path}...")
        
        df = self.spark.read.csv(
            file_path,
            header=True,
            inferSchema=True
        )
        
        record_count = df.count()
        logger.info(f"✓ Loaded {record_count:,} records")
        
        return df
    
    def demonstrate_rdd_operations(self, df):
        """
        Demonstrate RDD operations with persistence
        
        Args:
            df: Input DataFrame
        """
        logger.info("\n" + "="*60)
        logger.info("RDD OPERATIONS DEMONSTRATION")
        logger.info("="*60)
        
        # Convert to RDD
        rdd = df.rdd
        
        # RDD transformations (lazy)
        logger.info("\n1. RDD Transformations:")
        
        # Map transformation
        mapped_rdd = rdd.map(lambda row: (row['device'], row['temp']))
        logger.info("  ✓ Map: Extract device and temperature")
        
        # Filter transformation
        filtered_rdd = mapped_rdd.filter(lambda x: x[1] is not None and x[1] > 25)
        logger.info("  ✓ Filter: Temperature > 25°C")
        
        # Persist in memory for reuse
        filtered_rdd.persist(StorageLevel.MEMORY_ONLY)
        logger.info("  ✓ Persisted RDD in memory")
        
        # RDD actions (trigger execution)
        logger.info("\n2. RDD Actions:")
        
        start = time.time()
        count = filtered_rdd.count()
        duration = time.time() - start
        logger.info(f"  ✓ Count: {count:,} records (First execution: {duration:.3f}s)")
        
        start = time.time()
        count = filtered_rdd.count()
        duration = time.time() - start
        logger.info(f"  ✓ Count: {count:,} records (Cached execution: {duration:.3f}s)")
        
        # Take sample
        sample = filtered_rdd.take(5)
        logger.info(f"  ✓ Sample: {len(sample)} records")
        
        # Reduce operation
        if count > 0:
            max_temp = filtered_rdd.map(lambda x: x[1]).reduce(lambda a, b: max(a, b))
            logger.info(f"  ✓ Max temperature: {max_temp:.2f}°C")
        
        # Unpersist
        filtered_rdd.unpersist()
        logger.info("\n  ✓ RDD unpersisted from memory")
    
    def demonstrate_dataframe_operations(self, df):
        """
        Demonstrate DataFrame operations with caching
        
        Args:
            df: Input DataFrame
        """
        logger.info("\n" + "="*60)
        logger.info("DATAFRAME OPERATIONS DEMONSTRATION")
        logger.info("="*60)
        
        # DataFrame transformations
        logger.info("\n1. DataFrame Transformations:")
        
        # Select columns
        selected_df = df.select("device", "temp", "humidity", "smoke")
        logger.info("  ✓ Selected columns: device, temp, humidity, smoke")
        
        # Filter
        filtered_df = selected_df.filter(col("temp").isNotNull() & (col("temp") > 20))
        logger.info("  ✓ Filtered: temp > 20°C")
        
        # Cache for multiple operations
        filtered_df.cache()
        logger.info("  ✓ DataFrame cached")
        
        # GroupBy and aggregate
        logger.info("\n2. DataFrame Aggregations:")
        
        start = time.time()
        device_stats = filtered_df.groupBy("device").agg(
            count("*").alias("count"),
            avg("temp").alias("avg_temp"),
            spark_min("temp").alias("min_temp"),
            spark_max("temp").alias("max_temp"),
            stddev("temp").alias("std_temp")
        )
        result_count = device_stats.count()
        duration1 = time.time() - start
        logger.info(f"  ✓ First aggregation: {result_count} devices ({duration1:.3f}s)")
        
        start = time.time()
        result_count = device_stats.count()
        duration2 = time.time() - start
        logger.info(f"  ✓ Second aggregation: {result_count} devices ({duration2:.3f}s)")
        logger.info(f"  → Speedup: {duration1/duration2:.2f}x faster")
        
        # Show sample
        logger.info("\n3. Sample Results:")
        device_stats.show(5, truncate=False)
        
        # SQL operations
        logger.info("\n4. SQL Operations:")
        filtered_df.createOrReplaceTempView("sensors")
        
        start = time.time()
        high_temp_devices = self.spark.sql("""
            SELECT device, AVG(temp) as avg_temp
            FROM sensors
            WHERE temp > 25
            GROUP BY device
            HAVING AVG(temp) > 26
            ORDER BY avg_temp DESC
        """)
        result = high_temp_devices.collect()
        duration = time.time() - start
        logger.info(f"  ✓ SQL query executed: {len(result)} devices ({duration:.3f}s)")
        
        # Unpersist
        filtered_df.unpersist()
        logger.info("\n  ✓ DataFrame unpersisted")
    
    def benchmark_caching_strategies(self, df):
        """
        Benchmark different caching strategies
        
        Args:
            df: Input DataFrame
        """
        logger.info("\n" + "="*60)
        logger.info("CACHING STRATEGY BENCHMARK")
        logger.info("="*60)
        
        strategies = {
            "MEMORY_ONLY": StorageLevel.MEMORY_ONLY,
            "MEMORY_AND_DISK": StorageLevel.MEMORY_AND_DISK,
            "MEMORY_ONLY_SER": StorageLevel.MEMORY_ONLY_SER,
            "DISK_ONLY": StorageLevel.DISK_ONLY
        }
        
        results = {}
        
        for strategy_name, storage_level in strategies.items():
            logger.info(f"\nTesting {strategy_name}:")
            
            # Prepare fresh DataFrame
            test_df = df.select("device", "temp", "humidity", "smoke")
            test_df.persist(storage_level)
            
            # Force caching
            start = time.time()
            count1 = test_df.count()
            duration1 = time.time() - start
            
            # Test cached performance
            start = time.time()
            count2 = test_df.count()
            duration2 = time.time() - start
            
            speedup = duration1 / duration2 if duration2 > 0 else 1
            results[strategy_name] = {
                'first': duration1,
                'cached': duration2,
                'speedup': speedup
            }
            
            logger.info(f"  First execution: {duration1:.3f}s")
            logger.info(f"  Cached execution: {duration2:.3f}s")
            logger.info(f"  Speedup: {speedup:.2f}x")
            
            # Unpersist
            test_df.unpersist()
        
        # Summary
        logger.info("\n" + "="*60)
        logger.info("CACHING BENCHMARK SUMMARY")
        logger.info("="*60)
        
        for strategy_name, metrics in results.items():
            logger.info(
                f"{strategy_name:20s}: "
                f"First={metrics['first']:.3f}s, "
                f"Cached={metrics['cached']:.3f}s, "
                f"Speedup={metrics['speedup']:.2f}x"
            )
    
    def demonstrate_broadcast_variables(self, df):
        """
        Demonstrate broadcast variables for optimization
        
        Args:
            df: Input DataFrame
        """
        logger.info("\n" + "="*60)
        logger.info("BROADCAST VARIABLES DEMONSTRATION")
        logger.info("="*60)
        
        # Create a lookup dictionary
        device_lookup = {
            "b8:27:eb:bf:9d:51": "Sensor_A",
            "00:0f:00:70:91:0a": "Sensor_B",
            "1c:bf:ce:15:ec:4d": "Sensor_C"
        }
        
        # Broadcast the lookup table
        broadcast_lookup = self.spark.sparkContext.broadcast(device_lookup)
        logger.info(f"✓ Broadcasted lookup table with {len(device_lookup)} entries")
        
        # Use broadcast in transformation
        from pyspark.sql.functions import udf
        from pyspark.sql.types import StringType
        
        @udf(returnType=StringType())
        def lookup_device(device_id):
            return broadcast_lookup.value.get(device_id, "Unknown")
        
        result_df = df.withColumn("device_name", lookup_device(col("device")))
        
        logger.info("✓ Applied broadcast lookup to DataFrame")
        logger.info("\nSample with device names:")
        result_df.select("device", "device_name", "temp").show(5, truncate=False)
    
    def run_complete_demo(self, file_path):
        """
        Run complete in-memory processing demonstration
        
        Args:
            file_path: Path to data file
        """
        logger.info("\n" + "="*60)
        logger.info("IN-MEMORY DATA PROCESSING DEMONSTRATION")
        logger.info("="*60 + "\n")
        
        # Load data
        df = self.load_data(file_path)
        
        # Demonstrate RDD operations
        self.demonstrate_rdd_operations(df)
        
        # Demonstrate DataFrame operations
        self.demonstrate_dataframe_operations(df)
        
        # Benchmark caching strategies
        self.benchmark_caching_strategies(df)
        
        # Demonstrate broadcast variables
        self.demonstrate_broadcast_variables(df)
        
        logger.info("\n" + "="*60)
        logger.info("✓ DEMONSTRATION COMPLETE")
        logger.info("="*60 + "\n")
    
    def stop(self):
        """Stop Spark session"""
        self.spark.stop()
        logger.info("✓ Spark session stopped")


def main():
    """Main execution function"""
    parser = argparse.ArgumentParser(description='In-Memory Data Processing with Spark')
    parser.add_argument(
        '--input',
        type=str,
        default='../iot_telemetry_data.csv',
        help='Input data file path'
    )
    
    args = parser.parse_args()
    
    # Initialize processor
    processor = InMemoryProcessor()
    
    try:
        # Run demonstration
        processor.run_complete_demo(args.input)
    
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        raise
    
    finally:
        processor.stop()


if __name__ == "__main__":
    main()
