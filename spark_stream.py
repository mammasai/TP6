
import os

# Import Spark libraries
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, hour, minute, to_timestamp, window
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


# Get Kafka server address
bootstrap_servers = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "host.docker.internal:9092"
)


# Create Spark session
spark = (
    SparkSession.builder
    .appName("CampusRealTimeAnalytics")
    .getOrCreate()
)

# Show only warnings and errors
spark.sparkContext.setLogLevel("WARN")


# Define the JSON data structure
schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True),
])


# Read streaming data from Kafka
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("subscribe", "campus-events")
    .option("startingOffsets", "earliest")
    .load()
)


# Convert JSON data and prepare columns
parsed = (
    raw.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
    .filter(col("event_ts").isNotNull())
)


# Keep only check-in events
checkins = parsed.filter(col("eventType") == "check-in")


# Count check-ins by department every minute
# Use a 30-second watermark for late events
counts = (
    checkins
    .withWatermark("event_ts", "30 seconds")
    .groupBy(
        window(col("event_ts"), "1 minute"),
        col("department")
    )
    .count()
)


# Display attendance results in the console
counts_query = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/campus-events-counts")
    .start()
)


# Find students who checked in after 08:15
late_alerts = checkins.filter(
    (hour(col("event_ts")) > 8)
    | (
        (hour(col("event_ts")) == 8)
        & (minute(col("event_ts")) > 15)
    )
).select("studentId", "department", "eventTime")


# Display late student alerts in the console
alerts_query = (
    late_alerts.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/campus-events-alerts")
    .start()
)


# Keep both streaming queries running
spark.streams.awaitAnyTermination()
