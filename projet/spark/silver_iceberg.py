from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("foot-silver-iceberg").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.foot_silver")

players = spark.read.parquet("/home/iceberg/data/bronze/players.parquet")
raw_track = spark.read.parquet("/home/iceberg/data/bronze/match_id=*/tracking.parquet")
raw_events = spark.read.parquet("/home/iceberg/data/bronze/match_id=*/events.parquet")

# Statistiques d'anomalies brutes avant nettoyage
n_oob = raw_track.filter((F.col("x") < 0) | (F.col("x") > 105) | (F.col("y") < 0) | (F.col("y") > 68)).count()
n_fast = raw_track.filter(F.col("speed_kmh") > 40.0).count()
print(f"Anomalies détectées en Bronze -> hors terrain: {n_oob}, vitesse > 40 km/h: {n_fast}")

# Nettoyage Silver : dédoublonnage, correction des positions hors terrain, vitesse <= 40 km/h, détection sprints
silver_track = (
    raw_track
    .dropDuplicates(["match_id", "player_id", "second_ts"])
    .withColumn("x", F.least(F.lit(105.0), F.greatest(F.lit(0.0), F.col("x"))))
    .withColumn("y", F.least(F.lit(68.0), F.greatest(F.lit(0.0), F.col("y"))))
    .withColumn("speed_kmh", F.least(F.lit(40.0), F.greatest(F.lit(0.0), F.col("speed_kmh"))))
    .withColumn("step_distance_m", F.round(F.col("speed_kmh") / 3.6, 3))
    .withColumn("is_sprint", F.col("speed_kmh") > 25.0)
    .join(players.select("player_id", "player_name", "team_id", "team_name", "role", "jersey_num"), on="player_id", how="inner")
)

spark.sql("DROP TABLE IF EXISTS demo.foot_silver.tracking")
(
    silver_track
    .writeTo("demo.foot_silver.tracking")
    .partitionedBy("match_id")
    .tableProperty("write.parquet.compression-codec", "zstd")
    .create()
)

# Démonstration MERGE INTO sur une mise à jour simulée (10 lignes) puis Time Travel
spark.table("demo.foot_silver.tracking").limit(10).createOrReplaceTempView("track_patch")
spark.sql("""
MERGE INTO demo.foot_silver.tracking t
USING track_patch s
ON t.match_id = s.match_id AND t.player_id = s.player_id AND t.second_ts = s.second_ts
WHEN MATCHED THEN UPDATE SET t.step_distance_m = s.step_distance_m
""")

snaps = spark.sql("SELECT snapshot_id, operation FROM demo.foot_silver.tracking.snapshots ORDER BY committed_at").collect()
print(f"Snapshots Iceberg tracking : {len(snaps)} ->", [(r["snapshot_id"], r["operation"]) for r in snaps])
first_snap = snaps[0]["snapshot_id"]
cnt_tt = spark.sql(f"SELECT count(*) FROM demo.foot_silver.tracking VERSION AS OF {first_snap}").collect()[0][0]
print(f"Time travel VERSION AS OF {first_snap} -> {cnt_tt} lignes")

silver_events = (
    raw_events
    .dropDuplicates(["event_id"])
    .withColumn("x", F.least(F.lit(105.0), F.greatest(F.lit(0.0), F.col("x"))))
    .withColumn("y", F.least(F.lit(68.0), F.greatest(F.lit(0.0), F.col("y"))))
    .withColumn("end_x", F.least(F.lit(105.0), F.greatest(F.lit(0.0), F.col("end_x"))))
    .withColumn("end_y", F.least(F.lit(68.0), F.greatest(F.lit(0.0), F.col("end_y"))))
    .join(players.select("player_id", "player_name", "team_name", "role"), on="player_id", how="inner")
)
spark.sql("DROP TABLE IF EXISTS demo.foot_silver.events")
silver_events.writeTo("demo.foot_silver.events").partitionedBy("match_id").create()

# Export Silver en Parquet pour dbt + DuckDB
import os
os.makedirs("/home/iceberg/data/silver", exist_ok=True)
players.toPandas().to_parquet("/home/iceberg/data/silver/players.parquet", index=False)
spark.table("demo.foot_silver.tracking").toPandas().to_parquet("/home/iceberg/data/silver/tracking.parquet", index=False)
spark.table("demo.foot_silver.events").toPandas().to_parquet("/home/iceberg/data/silver/events.parquet", index=False)
print("Export Silver terminé.")
