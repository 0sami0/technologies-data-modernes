import json

def md(text):
    return {"cell_type": "markdown", "metadata": {}, "source": [line + "\n" for line in text.splitlines()]}

def code(text):
    return {"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [], "source": [line + "\n" for line in text.splitlines()]}

cells = [
    md("# TP 2 · Couche Silver avec Spark et Apache Iceberg"),
    md("## Étape 2 · Créer la table Silver et y écrire les données nettoyées"),
    code("""from pyspark.sql import SparkSession, functions as F
from datetime import timedelta
import time

spark = (SparkSession.builder.appName("tp2")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password")
    .getOrCreate())

spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")
spark.sql(\"\"\"
CREATE TABLE IF NOT EXISTS demo.silver.orders (
    order_id STRING, customer_id BIGINT, order_ts TIMESTAMP,
    city STRING, amount DECIMAL(10,2), status STRING,
    _ingested_at TIMESTAMP)
USING iceberg
PARTITIONED BY (days(order_ts))
TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')
\"\"\")
print("Table demo.silver.orders prête.")"""),

    code("""raw = spark.read.parquet("/home/iceberg/notebooks/data/orders/")
silver = (raw
    .dropDuplicates(["order_id"])                    # unicité
    .filter(F.col("amount") > 0)                     # validité
    .withColumn("order_ts", F.col("order_ts").cast("timestamp"))
    .withColumn("amount", F.col("amount").cast("decimal(10,2)"))
    .withColumn("city", F.initcap(F.trim("city")))   # normalisation
    .withColumn("status", F.upper("status"))
    .drop("_batch_id"))

silver.writeTo("demo.silver.orders").append()
spark.table("demo.silver.orders").groupBy("status").count().show()"""),

    code("""print("=== SNAPSHOTS (Étape 2) ===")
spark.sql("SELECT snapshot_id, committed_at, operation FROM demo.silver.orders.snapshots").show(truncate=False)

print("=== FILES (LIMIT 10) ===")
spark.sql("SELECT partition, record_count, file_size_in_bytes FROM demo.silver.orders.files LIMIT 10").show(truncate=False)

print("=== NB FICHIERS & PARTITIONS (Étape 2) ===")
spark.sql("SELECT count(*) AS nb_fichiers FROM demo.silver.orders.files").show()
spark.sql("SELECT count(*) AS nb_partitions FROM demo.silver.orders.partitions").show()"""),

    code("""print("=== EXPLAIN HIDDEN PARTITIONING ===")
spark.sql("EXPLAIN SELECT count(*) FROM demo.silver.orders WHERE order_ts >= current_date() - INTERVAL 7 DAYS").show(truncate=False)"""),

    md("## Étape 3 · Upsert avec MERGE INTO (Copy-on-Write vs Merge-on-Read)"),
    code("""snaps = spark.sql("SELECT snapshot_id, committed_at FROM demo.silver.orders.snapshots ORDER BY committed_at").collect()
snap_before_merge = snaps[-1]["snapshot_id"]
ts_before_merge = (snaps[-1]["committed_at"] + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
time.sleep(2)  # garantit que le MERGE a lieu après ts_before_merge
print(f"Avant MERGE -> snapshot_id={snap_before_merge}, ts={ts_before_merge}")
spark.sql("SELECT count(*) AS nb_fichiers_avant_merge FROM demo.silver.orders.files").show()

# Matérialiser le lot updates (évite le recalcul non déterministe de uuid() dans MERGE)
updates_cow = spark.sql(\"\"\"
(SELECT order_id, customer_id, order_ts, city, amount,
        'SHIPPED' AS status, current_timestamp() AS _ingested_at
 FROM demo.silver.orders WHERE status = 'PAID' LIMIT 1000)
UNION ALL
(SELECT uuid() AS order_id, customer_id, current_timestamp() AS order_ts, city, amount,
        'PAID' AS status, current_timestamp() AS _ingested_at
 FROM demo.silver.orders LIMIT 500)
\"\"\")
updates_cow.write.mode("overwrite").parquet("/tmp/updates_cow")
spark.read.parquet("/tmp/updates_cow").createOrReplaceTempView("updates")

spark.sql(\"\"\"
MERGE INTO demo.silver.orders t
USING updates s
ON t.order_id = s.order_id
WHEN MATCHED AND t.status <> s.status THEN
    UPDATE SET t.status = s.status, t._ingested_at = s._ingested_at
WHEN NOT MATCHED THEN
    INSERT *
\"\"\")

print("=== SNAPSHOTS APRÈS MERGE COPY-ON-WRITE ===")
spark.sql(\"\"\"
SELECT snapshot_id, committed_at, operation,
       summary['added-records'] AS added_rec,
       summary['deleted-records'] AS deleted_rec,
       summary['added-data-files'] AS added_files,
       summary['deleted-data-files'] AS deleted_files
FROM demo.silver.orders.snapshots ORDER BY committed_at
\"\"\").show(truncate=False)"""),

    code("""# Expérience Merge-on-Read
spark.sql(\"\"\"
ALTER TABLE demo.silver.orders SET TBLPROPERTIES (
    'write.merge.mode'  = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.delete.mode' = 'merge-on-read')
\"\"\")

updates_mor = spark.sql(\"\"\"
(SELECT order_id, customer_id, order_ts, city, amount,
        'SHIPPED' AS status, current_timestamp() AS _ingested_at
 FROM demo.silver.orders WHERE status = 'PAID' LIMIT 1000)
UNION ALL
(SELECT uuid() AS order_id, customer_id, current_timestamp() AS order_ts, city, amount,
        'PAID' AS status, current_timestamp() AS _ingested_at
 FROM demo.silver.orders LIMIT 500)
\"\"\")
updates_mor.write.mode("overwrite").parquet("/tmp/updates_mor")
spark.read.parquet("/tmp/updates_mor").createOrReplaceTempView("updates")

spark.sql(\"\"\"
MERGE INTO demo.silver.orders t
USING updates s
ON t.order_id = s.order_id
WHEN MATCHED AND t.status <> s.status THEN
    UPDATE SET t.status = s.status, t._ingested_at = s._ingested_at
WHEN NOT MATCHED THEN
    INSERT *
\"\"\")

print("=== SNAPSHOTS APRÈS MERGE MERGE-ON-READ ===")
spark.sql(\"\"\"
SELECT snapshot_id, committed_at, operation,
       summary['added-records'] AS added_rec,
       summary['deleted-records'] AS deleted_rec,
       summary['added-data-files'] AS added_files,
       summary['deleted-data-files'] AS deleted_files,
       summary['added-position-delete-files'] AS added_pos_del
FROM demo.silver.orders.snapshots ORDER BY committed_at
\"\"\").show(truncate=False)

print("=== CONTENT DES FICHIERS (0=data, 1=position-delete) ===")
spark.sql("SELECT content, count(*) AS nb FROM demo.silver.orders.files GROUP BY content").show()"""),

    md("## Étape 4 · Time travel, rollback et évolution du schéma / partitionnement"),
    code("""print(f"=== TIME TRAVEL VERSION AS OF {snap_before_merge} ===")
spark.sql(f"SELECT status, count(*) AS nb FROM demo.silver.orders VERSION AS OF {snap_before_merge} GROUP BY status").show()

print(f"=== TIME TRAVEL TIMESTAMP AS OF '{ts_before_merge}' ===")
spark.sql(f"SELECT count(*) AS total FROM demo.silver.orders TIMESTAMP AS OF '{ts_before_merge}'").show()

# Simuler une erreur puis revenir en arrière
spark.sql("DELETE FROM demo.silver.orders WHERE status = 'SHIPPED'")
print("Après DELETE SHIPPED :", spark.table("demo.silver.orders").count())
spark.sql(f"CALL demo.system.rollback_to_snapshot('silver.orders', {snap_before_merge})")
print("Après ROLLBACK :", spark.table("demo.silver.orders").count())
spark.table("demo.silver.orders").groupBy("status").count().show()"""),

    code("""# Évolution du schéma : aucune réécriture des données
spark.sql("ALTER TABLE demo.silver.orders ADD COLUMN channel STRING")
spark.sql("ALTER TABLE demo.silver.orders RENAME COLUMN city TO delivery_city")
spark.sql("ALTER TABLE demo.silver.orders ALTER COLUMN amount TYPE DECIMAL(12,2)")

# Évolution du partitionnement : jour vers mois
spark.sql("ALTER TABLE demo.silver.orders REPLACE PARTITION FIELD order_ts_day WITH months(order_ts)")
print("=== PARTITIONS APRÈS ÉVOLUTION ===")
spark.sql("SELECT partition, record_count, file_count FROM demo.silver.orders.partitions LIMIT 15").show(truncate=False)
spark.table("demo.silver.orders").printSchema()"""),

    md("## Étape 5 · Maintenance et export vers Parquet pour le TP 3"),
    code("""print("=== MAINTENANCE ===")
spark.sql("CALL demo.system.rewrite_data_files(table => 'silver.orders', options => map('target-file-size-bytes', '134217728'))").show(truncate=False)
from datetime import datetime, timezone
now_ts = (datetime.now(timezone.utc) + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
spark.sql(f"CALL demo.system.expire_snapshots(table => 'silver.orders', older_than => TIMESTAMP '{now_ts}', retain_last => 5)").show(truncate=False)
try:
    spark.sql("CALL demo.system.remove_orphan_files(table => 'silver.orders')").show(truncate=False)
except Exception as e:
    print("remove_orphan_files info:", str(e).splitlines()[0])
spark.sql("SELECT count(*) AS nb_fichiers_final FROM demo.silver.orders.files").show()
spark.sql("SELECT count(*) AS nb_snapshots_final FROM demo.silver.orders.snapshots").show()"""),

    code("""import os
os.makedirs("/home/iceberg/notebooks/data/silver", exist_ok=True)
df = spark.table("demo.silver.orders").toPandas()
df.to_parquet("/home/iceberg/notebooks/data/silver/orders.parquet", index=False)
print(len(df), "lignes exportées")""")
]

nb = {
    "cells": cells,
    "metadata": {
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python", "version": "3.10"}
    },
    "nbformat": 4,
    "nbformat_minor": 5
}

with open("notebooks/tp2_silver.ipynb", "w") as f:
    json.dump(nb, f, indent=2)
print("Notebook généré.")
