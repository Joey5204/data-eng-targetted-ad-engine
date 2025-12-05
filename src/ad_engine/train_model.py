from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans
from pyspark.sql.functions import col, count, sum
import os

# docker exec -it -u 0 docker-spark-master-1 /opt/spark/bin/spark-submit /opt/spark/work-dir/ad_engine/train_model.py

# Initialize Spark
spark = SparkSession.builder \
    .appName("AdModelTrainer") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Define Path
# mapped via Docker volume: ../dataset -> /opt/spark/dataset
csv_path = "/opt/spark/dataset/2019-Oct.csv"
# Save the model inside src folder so the processor can find it
model_save_path = "/opt/spark/work-dir/ad_engine/kmeans_model"

print(f"Loading data from {csv_path}...")

try:
    # Read the CSV (limit to 1M rows, i tried 100k but felt it was too small)
    df = spark.read.option("header", "true").csv(csv_path).limit(1000000)

    # Cast columns to correct types
    df = df.withColumn("price", col("price").cast("double"))

    # Group by User to find "Total Spend" and "Total Activity"
    print("Aggregating user features...")
    user_features = df.groupBy("user_id").agg(
        count("event_type").alias("total_clicks"),
        sum("price").alias("total_spend")
    ).na.fill(0)

    # ML models need a single "Vector" column, not separate numbers
    print("Vectorizing features...")
    assembler = VectorAssembler(
        inputCols=["total_clicks", "total_spend"],
        outputCol="features"
    )
    training_data = assembler.transform(user_features)

    # Train Model
    print("Training K-Means Model (k=3)...")
    kmeans = KMeans().setK(3).setSeed(1)
    model = kmeans.fit(training_data)

    # Save Model
    print(f"Saving model to {model_save_path}...")
    model.write().overwrite().save(model_save_path)

    print("Model trained and saved.")

except Exception as e:
    print(f"Error during training: {e}")

spark.stop()