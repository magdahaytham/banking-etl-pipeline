from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("Extract_Local_to_HDFS") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://hadoop-namenode:9000") \
    .getOrCreate()

print("=" * 60)
print("EXTRACT PHASE: Local → HDFS Bronze")
print("=" * 60)


schema = StructType([
    StructField("TransactionID", StringType(), True),
    StructField("AccountID", StringType(), True),
    StructField("TransactionAmount", StringType(), True),
    StructField("TransactionDate", StringType(), True),
    StructField("TransactionType", StringType(), True),
    StructField("Location", StringType(), True),
    StructField("DeviceID", StringType(), True),
    StructField("IP Address", StringType(), True),
    StructField("MerchantID", StringType(), True),
    StructField("Channel", StringType(), True),
    StructField("CustomerAge", StringType(), True),
    StructField("CustomerOccupation", StringType(), True),
    StructField("TransactionDuration", StringType(), True),
    StructField("LoginAttempts", StringType(), True),
    StructField("AccountBalance", StringType(), True)
])


print("\n Reading from Local storage...")
#local_path = "file:///opt/airflow/data/bank_transactions_data_2_augmented_clean_2.csv"
#local_path = "/opt/airflow/data/simulation_output/*.csv"
local_path = "file:///opt/airflow/data/simulation_output/*.csv"
df = spark.read.schema(schema).option("header", "true").csv(local_path)

record_count = df.count()
print(f"Read {record_count} records from Local")

if record_count > 0:
    # HDFS (Bronze Layer)
    hdfs_bronze_path = "hdfs://hadoop-namenode:9000/user/airflow/bronze/"
    print(f"\n Writing to HDFS Bronze layer: {hdfs_bronze_path}")
    
    df.write.mode("append").parquet(hdfs_bronze_path)
    print(f"Successfully loaded {record_count} records to HDFS Bronze")
else:
    print("No new data found in Local")

print("\n" + "=" * 60)
print("EXTRACT PHASE COMPLETED")
print("=" * 60)

spark.stop()
