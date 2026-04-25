from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Create Spark session
spark = SparkSession.builder \
    .appName("KafkaAggregation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "sales-data") \
    .load()

# Convert value to string + keep timestamp
df = df.selectExpr("CAST(value AS STRING) as value", "timestamp")

# Define schema
schema = StructType([
    StructField("product", StringType()),
    StructField("price", IntegerType())
])

# Parse JSON safely
df = df.select(
    from_json(col("value"), schema).alias("data"),
    col("timestamp")
)

df = df.filter(col("data").isNotNull()).select(
    col("data.product").alias("product"),
    col("data.price").alias("price"),
    col("timestamp")
)

# ✅ Add watermark + window aggregation
agg_df = df \
    .withWatermark("timestamp", "20 seconds") \
    .groupBy(
        window(col("timestamp"), "10 seconds"),
        col("product")
    ).agg(
        count("*").alias("total_sales"),
        sum("price").alias("total_revenue")
    )

# Output to console (BEST for aggregation)
# query = agg_df.writeStream \
#     .outputMode("update") \
#     .format("console") \
#     .option("truncate", False) \
#     .start()
query = df.writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", "output") \
    .option("checkpointLocation", "checkpoint") \
    .start()


query.awaitTermination()