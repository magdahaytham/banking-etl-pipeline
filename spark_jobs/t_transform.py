from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, month, dayofmonth, when, row_number
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("Transform_Bronze_to_Gold") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://hadoop-namenode:9000") \
    .getOrCreate()

print("=" * 60)
print("TRANSFORM PHASE: Bronze → Gold (Star Schema)")
print("=" * 60)

bronze_path = "hdfs://hadoop-namenode:9000/user/airflow/bronze/"
print(f"\nReading from HDFS Bronze: {bronze_path}")

df = spark.read.parquet(bronze_path)
total_records = df.count()
print(f"Read {total_records} records from Bronze")

df_clean = df \
    .filter(col("TransactionID").isNotNull()) \
    .dropDuplicates(["TransactionID"]) \
    .withColumn("amount", col("TransactionAmount").cast("double")) \
    .withColumn("balance_after", col("AccountBalance").cast("double")) \
    .withColumn("customer_age", col("CustomerAge").cast("int")) \
    .withColumn("transaction_date", to_date(col("TransactionDate"), "M/d/yyyy H:mm")) \
    .filter(col("amount") > 0) \
    .fillna({"TransactionType": "OTHER", "Location": "Unknown"})

clean_count = df_clean.count()
print(f"After cleaning: {clean_count} records")

df_enriched = df_clean.withColumn("fraud_flag", when(col("amount") > 10000, 1).otherwise(0))

print("\nCreating Star Schema...")

# Dimension: Accounts
dim_accounts = df_enriched.select("AccountID").distinct() \
    .withColumnRenamed("AccountID", "account_id") \
    .withColumn("account_sk", row_number().over(Window.orderBy("account_id")))


# ".. _sk" --> surrogate key  ~or~  mofta7 badil , rakam wahmy


# Dimension: Locations
dim_locations = df_enriched.select("Location").distinct() \
    .withColumnRenamed("Location", "location") \
    .withColumn("location_sk", row_number().over(Window.orderBy("location")))

# Dimension: Dates
dim_dates = df_enriched.filter(col("transaction_date").isNotNull()) \
    .select("transaction_date").distinct() \
    .withColumn("year", year("transaction_date")) \
    .withColumn("month", month("transaction_date")) \
    .withColumn("day", dayofmonth("transaction_date")) \
    .withColumn("date_sk", row_number().over(Window.orderBy("transaction_date"))) \
    .withColumnRenamed("transaction_date", "date_value")  

# Dimension: Types
dim_types = df_enriched.select("TransactionType").distinct() \
    .withColumnRenamed("TransactionType", "transaction_type")

print(f"   - Dim Accounts: {dim_accounts.count()} rows")
print(f"   - Dim Locations: {dim_locations.count()} rows")
print(f"   - Dim Dates: {dim_dates.count()} rows")
print(f"   - Dim Types: {dim_types.count()} rows")


# Joins
df_with_keys = df_enriched \
    .join(dim_accounts, df_enriched.AccountID == dim_accounts.account_id, "left") \
    .join(dim_locations, df_enriched.Location == dim_locations.location, "left") \
    .join(dim_dates, df_enriched.transaction_date == dim_dates.date_value, "left") \
    .join(dim_types, df_enriched.TransactionType == dim_types.transaction_type, "left")

# Fact Table
fact_transactions = df_with_keys.select(
    col("TransactionID").alias("transaction_id"),
    col("AccountID").alias("account_id"),
    col("amount"),
    col("TransactionType").alias("transaction_type"),
    col("transaction_date"),
    col("balance_after"),
    col("fraud_flag"),
    col("account_sk"),
    col("location_sk"),
    col("date_sk")
)

print(f"\n📊 Fact Table: {fact_transactions.count()} rows")

gold_path = "hdfs://hadoop-namenode:9000/user/airflow/gold/"
print(f"\n💾 Writing to HDFS Gold: {gold_path}")

fact_transactions.write.mode("overwrite").parquet(gold_path + "fact_transactions")
dim_accounts.write.mode("overwrite").parquet(gold_path + "dim_accounts")
dim_locations.write.mode("overwrite").parquet(gold_path + "dim_locations")
dim_dates.write.mode("overwrite").parquet(gold_path + "dim_dates")
dim_types.write.mode("overwrite").parquet(gold_path + "dim_transaction_types")

print("✅ Star Schema saved to HDFS Gold layer")

print("\n" + "=" * 60)
print("✅ TRANSFORM PHASE COMPLETED")
print("=" * 60)

spark.stop()
