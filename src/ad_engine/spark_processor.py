from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr, sum, count, max, last, when, lit
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType, TimestampType
from pyspark.ml.clustering import KMeansModel
from pyspark.ml.feature import VectorAssembler
import time
from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType
from kafka.errors import KafkaError

# i ran the following code for spark to start:
# docker exec -it -u 0 docker-spark-master-1 /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 /opt/spark/work-dir/ad_engine/spark_processor.py

# Schema
schema = StructType() \
    .add("event_time", StringType()) \
    .add("event_type", StringType()) \
    .add("product_id", IntegerType()) \
    .add("category_code", StringType()) \
    .add("brand", StringType()) \
    .add("price", DoubleType()) \
    .add("user_id", IntegerType()) \
    .add("user_session", StringType())

# Initialize Spark
# We ask it to download the Kafka and Postgres drivers automatically
spark = SparkSession.builder \
    .appName("AdTargetingEngine") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
    .getOrCreate()

# Reduce logging noise
spark.sparkContext.setLogLevel("WARN")

# Load Model
model_path = "/opt/spark/work-dir/ad_engine/kmeans_model"
print(f"Attempting to load ML Model from {model_path}...")

try:
    kmeans_model = KMeansModel.load(model_path)
    print("Model loaded successfully.")
except Exception as e:
    print(f"Could not load model. Error: {e}")
    kmeans_model = None

# Wait for Kafka to be available
def wait_for_kafka(bootstrap_servers, max_retries=30, retry_delay=2):
    """
    Wait for Kafka to be available before attempting to connect.
    
    Args:
        bootstrap_servers (str): Kafka bootstrap servers
        max_retries (int): Maximum number of retry attempts
        retry_delay (int): Delay between retries in seconds
    """
    print(f"Waiting for Kafka at {bootstrap_servers}...")
    
    for attempt in range(max_retries):
        try:
            admin_client = KafkaAdminClient(bootstrap_servers=bootstrap_servers.split(','))
            admin_client.close()
            print("✅ Kafka is available!")
            return True
        except KafkaError as e:
            attempt_num = attempt + 1
            print(f"⏳ Kafka not ready (attempt {attempt_num}/{max_retries}): {type(e).__name__}")
            if attempt_num < max_retries:
                time.sleep(retry_delay)
            else:
                print(f"❌ Kafka unavailable after {max_retries} attempts. Proceeding anyway...")
                return False
    
    return False

# Wait for Kafka before proceeding
wait_for_kafka("kafka:29092", max_retries=30, retry_delay=2)

# Read the stream from Kafka
print("Reading stream from Kafka...")
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "click_stream") \
    .option("startingOffsets", "latest") \
    .load()

# Parse JSON
parsed_stream = raw_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# keep line 45-54 in case we revert

# Filter for relevant data and rename columns to match our table
# processed_stream = parsed_stream \
#     .filter(col("user_id").isNotNull()) \
#     .select(
#         col("user_id"),
#         col("event_time").alias("latest_event_time"),
#         col("category_code").alias("favorite_category"),
#         col("price").alias("total_spend"),
#         col("category_code").alias("ad_to_serve") # Simple logic: Serve ad for current category
#     )

# Cast event_time to Timestamp
with_timestamp = parsed_stream.withColumn("event_timestamp", col("event_time").cast("timestamp"))

# Stateful Aggregation
# Calculate real-time stats per user (Memory: 10 mins)
processed_stream = with_timestamp \
    .withWatermark("event_timestamp", "10 minutes") \
    .groupBy("user_id") \
    .agg(
        max("event_time").alias("latest_event_time"),
        sum("price").alias("total_spend"),
        count("category_code").alias("total_clicks"),
        last("category_code", ignorenulls=True).alias("favorite_category")
    ) \
    .withColumn("ad_to_serve", col("favorite_category"))

# --- BATCH FUNCTION WITH ML PREDICTION ---
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    print(f"Processing Batch {batch_id} with {batch_df.count()} records...")

    # Prepare features for model
    assembler = VectorAssembler(
        inputCols=["total_clicks", "total_spend"],
        outputCol="features",
        handleInvalid="keep"
    )

    # Apply ML Model
    if kmeans_model:
        try:
            # Transform data to vector
            vectorized_df = assembler.transform(batch_df)

            # Predict Cluster (0, 1, or 2)
            predicted_df = kmeans_model.transform(vectorized_df)

            # Targeted Ad decision
            # Cluster 0, 1, 2 map to different user behaviors (Spenders vs Browsers)
            final_df = predicted_df.withColumn("ad_to_serve",
                when(col("prediction") == 2, "Promo: High Value Electronics")
                .when(col("prediction") == 1, "Promo: Bundle Deals")
                .otherwise("Promo: Budget / New User")
            )
        except Exception as e:
            print(f"Prediction Error: {e}")
            final_df = batch_df.withColumn("ad_to_serve", lit("Error in Prediction"))
    else:
        # if model missing
        final_df = batch_df.withColumn("ad_to_serve", lit("Generic Ad (Model Missing)"))

    # Clean up columns for Database
    # FIXED: Added 'total_clicks' to this list because the database expects it
    db_df = final_df.select(
        "user_id", "latest_event_time", "favorite_category", "total_spend", "total_clicks", "ad_to_serve"
    )

    # Write to Postgres
    db_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://db:5432/adstreamingdb") \
        .option("dbtable", "user_profiles") \
        .option("user", "adstream") \
        .option("password", "postgresdb") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

# Start the Streaming Job
query = processed_stream.writeStream \
    .outputMode("update") \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", "/tmp/spark_checkpoint") \
    .start()

print("Spark Streaming job started successfully. Listening for events...")
print("If no events appear, ensure the simulator is running in Tab 1 of the dashboard.")

try:
    query.awaitTermination()
except Exception as e:
    print(f"Streaming query terminated: {e}")
    query.stop()