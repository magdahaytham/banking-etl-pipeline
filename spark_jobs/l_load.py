from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Load_to_Snowflake") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://hadoop-namenode:9000") \
    .getOrCreate()

print("=" * 60)
print("LOAD PHASE: HDFS Gold → Snowflake")
print("=" * 60)

sfOptions = {
    "sfURL": "WMWATZG-PH45102.snowflakecomputing.com",
    "sfUser": "MagdaHaytham",                
    "sfPassword": "Magda123Haytham", 
    "sfDatabase": "BANKING_DWH",
    "sfSchema": "PUBLIC",
    "sfWarehouse": "BANKING_WH"
}

gold_path = "hdfs://hadoop-namenode:9000/user/airflow/gold/"

print(f"\nReading from HDFS Gold: {gold_path}")

fact = spark.read.parquet(gold_path + "fact_transactions")
dim_acc = spark.read.parquet(gold_path + "dim_accounts")
dim_loc = spark.read.parquet(gold_path + "dim_locations")
dim_dates = spark.read.parquet(gold_path + "dim_dates")
dim_types = spark.read.parquet(gold_path + "dim_transaction_types")

print(f"✅ Fact: {fact.count()} rows")
print(f"✅ Dim Accounts: {dim_acc.count()} rows")
print(f"✅ Dim Locations: {dim_loc.count()} rows")
print(f"✅ Dim Dates: {dim_dates.count()} rows")
print(f"✅ Dim Types: {dim_types.count()} rows")

print("\nLoading to Snowflake...")

fact.write.format("snowflake").options(**sfOptions) \
    .option("dbtable", "FACT_TRANSACTIONS") \
    .mode("overwrite").save()

dim_acc.write.format("snowflake").options(**sfOptions) \
    .option("dbtable", "DIM_ACCOUNTS") \
    .mode("overwrite").save()

dim_loc.write.format("snowflake").options(**sfOptions) \
    .option("dbtable", "DIM_LOCATIONS") \
    .mode("overwrite").save()

dim_dates.write.format("snowflake").options(**sfOptions) \
    .option("dbtable", "DIM_DATES") \
    .mode("overwrite").save()

dim_types.write.format("snowflake").options(**sfOptions) \
    .option("dbtable", "DIM_TRANSACTION_TYPES") \
    .mode("overwrite").save()

print("\nAll data loaded to Snowflake successfully!")

print("\n" + "=" * 60)
print("LOAD PHASE COMPLETED")
print("=" * 60)

spark.stop()
