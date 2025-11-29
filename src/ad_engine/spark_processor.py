from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType, TimestampType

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
    .getOrCreate()

# Reduce logging noise
spark.sparkContext.setLogLevel("WARN")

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

# Filter for relevant data and rename columns to match our table
processed_stream = parsed_stream \
    .filter(col("user_id").isNotNull()) \
    .select(
        col("user_id"),
        col("event_time").alias("latest_event_time"),
        col("category_code").alias("favorite_category"),
        col("price").alias("total_spend"),
        col("category_code").alias("ad_to_serve") # Simple logic: Serve ad for current category
    )

def write_to_postgres(batch_df, batch_id):
    print(f"Writing batch {batch_id} to Postgres...")
    batch_df.write \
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
    .foreachBatch(write_to_postgres) \
    .start()

query.awaitTermination()