from pyspark.sql import SparkSession
from pyspark.ml.clustering import KMeansModel

# Initialize Spark
spark = SparkSession.builder \
    .appName("ModelInspector") \
    .master("local[*]") \
    .getOrCreate()

# Load the model
model_path = "/opt/spark/work-dir/ad_engine/kmeans_model"
print(f"Loading model from {model_path}...")
model = KMeansModel.load(model_path)

# Get the cluster centers
centers = model.clusterCenters()

print("\n" + "="*50)
print("MODEL INSPECTION")
print("="*50)
print(f"Features used during training: [total_clicks, total_spend]\n")

for i, center in enumerate(centers):
    # center[0] = avg clicks, center[1] = avg spend
    clicks = round(center[0], 1)
    spend = round(center[1], 2)
    print(f"🔹 Cluster {i}: Avg Clicks = {clicks}, Avg Spend = ${spend}")

print("="*50 + "\n")

spark.stop()