import time
import polars as pl

storage_options = {
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadmin",
    "aws_endpoint_url": "http://localhost:9000",
    "aws_region": "us-east-1",
    "aws_allow_http": "true",
}

t0 = time.perf_counter()
res = (
    pl.scan_parquet("s3://bronze/parquet/orders/*/*.parquet", storage_options=storage_options)
    .filter(pl.col("status") == "PAID")
    .group_by("city")
    .agg(
        pl.len().alias("nb"),
        pl.col("amount").sum().round(2).alias("ca"),
    )
    .sort("ca", descending=True)
    .limit(10)
    .collect()
)
dt = time.perf_counter() - t0
print(res)
print(f"Polars time: {dt:.3f} s")
