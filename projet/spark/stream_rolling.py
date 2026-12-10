import sys
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

once_mode = "--once" in sys.argv

spark = (
    SparkSession.builder
    .appName("foot-structured-streaming")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("match_id", StringType()),
    StructField("match_date", StringType()),
    StructField("second_ts", IntegerType()),
    StructField("player_id", IntegerType()),
    StructField("x", DoubleType()),
    StructField("y", DoubleType()),
    StructField("speed_kmh", DoubleType()),
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "foot-tracking")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw_stream
    .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("event_time", F.timestamp_seconds(F.col("second_ts") + F.lit(1700000000)))
    .withColumn("step_dist_m", F.least(F.lit(40.0), F.col("speed_kmh")) / 3.6)
    .withColumn("is_sprint", F.when(F.col("speed_kmh") > 25.0, 1).otherwise(0))
)

# Fenêtres glissantes de 5 minutes (pas d'1 minute)
rolling = (
    parsed
    .withWatermark("event_time", "1 minute")
    .groupBy(
        F.window("event_time", "5 minutes", "1 minute").alias("win"),
        F.col("match_id"),
        F.col("player_id"),
    )
    .agg(
        F.round(F.sum("step_dist_m"), 1).alias("distance_5min_m"),
        F.sum("is_sprint").alias("sprints_5min"),
        F.round(F.max("speed_kmh"), 2).alias("max_speed_kmh"),
    )
    .select(
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        "match_id", "player_id", "distance_5min_m", "sprints_5min", "max_speed_kmh"
    )
)

writer = (
    rolling.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", "/home/iceberg/data/live/rolling_parquet")
    .option("checkpointLocation", "/home/iceberg/data/live/rolling_chk")
)

query = writer.trigger(availableNow=True).start() if once_mode else writer.trigger(processingTime="10 seconds").start()
query.awaitTermination()
print("Spark Structured Streaming terminé.")
