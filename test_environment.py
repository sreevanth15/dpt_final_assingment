"""
Simple test script to verify all challenges are working
"""

print("=" * 70)
print("🎯 Data Processing and Streaming Assessment - Test Suite")
print("=" * 70)

# Test 1: Check data file
print("\n[1/5] Checking IoT telemetry data...")
import os
data_file = "../iot_telemetry_data.csv"
if os.path.exists(data_file):
    size = os.path.getsize(data_file) / (1024 * 1024)
    with open(data_file, 'r') as f:
        line_count = sum(1 for _ in f)
    print(f"   ✅ Found: {data_file}")
    print(f"   ✅ Size: {size:.2f} MB")
    print(f"   ✅ Rows: {line_count:,}")
else:
    print(f"   ❌ Not found: {data_file}")

# Test 2: Check Python packages
print("\n[2/5] Checking Python packages...")
try:
    import pyspark
    print(f"   ✅ PySpark {pyspark.__version__}")
except:
    print("   ❌ PySpark not installed")

try:
    import pandas
    print(f"   ✅ Pandas {pandas.__version__}")
except:
    print("   ❌ Pandas not installed")

try:
    import sklearn
    print(f"   ✅ Scikit-learn {sklearn.__version__}")
except:
    print("   ❌ Scikit-learn not installed")

try:
    import kafka
    print(f"   ✅ Kafka-Python {kafka.__version__}")
except:
    print("   ❌ Kafka-Python not installed")

# Test 3: Check Docker services
print("\n[3/5] Checking Docker services...")
import subprocess
try:
    result = subprocess.run(
        ['docker', 'ps', '--format', '{{.Names}}'],
        capture_output=True,
        text=True,
        timeout=5
    )
    if result.returncode == 0:
        containers = result.stdout.strip().split('\n')
        containers = [c for c in containers if c]
        if containers:
            print(f"   ✅ Docker running: {len(containers)} containers")
            for c in containers:
                print(f"      - {c}")
        else:
            print("   ⚠️  Docker running but no containers")
    else:
        print("   ❌ Docker not running")
except:
    print("   ⚠️  Cannot check Docker (may not be running)")

# Test 4: Check project structure
print("\n[4/5] Checking project structure...")
expected_dirs = [
    "1_data_preprocessing",
    "2_realtime_streaming",
    "3_incremental_processing",
    "4_inmemory_processing"
]

for dir_name in expected_dirs:
    if os.path.exists(dir_name):
        py_files = [f for f in os.listdir(dir_name) if f.endswith('.py')]
        print(f"   ✅ {dir_name} ({len(py_files)} Python files)")
    else:
        print(f"   ❌ {dir_name} not found")

# Test 5: Quick Spark test
print("\n[5/5] Running quick Spark test...")
try:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder \
        .appName("Test") \
        .master("local[1]") \
        .config("spark.driver.memory", "1g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    # Read first 100 rows
    df = spark.read.csv(
        data_file,
        header=True,
        inferSchema=True
    ).limit(100)
    
    count = df.count()
    cols = len(df.columns)
    
    print(f"   ✅ Spark working: Read {count} rows, {cols} columns")
    
    spark.stop()
except Exception as e:
    print(f"   ❌ Spark test failed: {str(e)}")

# Summary
print("\n" + "=" * 70)
print("✅ ENVIRONMENT CHECK COMPLETE")
print("=" * 70)
print("\nNext steps:")
print("  1. Run: cd 1_data_preprocessing && python preprocessing_spark.py")
print("  2. Run: cd 2_realtime_streaming && python ml_model_training.py")
print("  3. Check: docker-compose ps")
print("\nFor full setup: ./setup.sh")
print("=" * 70)
