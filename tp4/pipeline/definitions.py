import subprocess
from pathlib import Path
import duckdb
import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

HERE = Path(__file__).parent
DBT = DbtProject(project_dir=(HERE / "../../tp3/shopnova").resolve(), profiles_dir=(Path.home() / ".dbt"))
DBT.prepare_if_dev()  # génère le manifest dbt lors du développement
SILVER = (HERE / "../../tp3/data/silver/orders.parquet").resolve()
S3_SECRET = (HERE / "s3_secret.sql").read_text()

@dg.asset(group_name="bronze",
          retry_policy=dg.RetryPolicy(max_retries=3, delay=10))
def bronze_orders(context: dg.AssetExecutionContext) -> None:
    """Nouveau lot de commandes brutes déposé dans MinIO (script du TP 1)."""
    subprocess.run(["python", "ingest.py"], cwd=HERE / "../../tp1", check=True)
    context.log.info("lot Bronze ingéré")

# La clé ["silver", "orders"] correspond à la source dbt silver.orders :
# Dagster relie ainsi cet asset aux modèles dbt qui en dépendent.
@dg.asset(key=["silver", "orders"], deps=[bronze_orders], group_name="silver")
def silver_orders(context: dg.AssetExecutionContext) -> None:
    """Commandes dédoublonnées (dernière version de chaque order_id)."""
    con = duckdb.connect()
    con.sql(S3_SECRET)
    con.sql(f"""
        COPY (
            SELECT DISTINCT ON (order_id)
                order_id, customer_id, order_ts, city, amount, status, _ingested_at
            FROM read_parquet('s3://bronze/parquet/orders/*/*.parquet')
            WHERE amount > 0
            ORDER BY order_id, _ingested_at DESC
        ) TO '{SILVER}' (FORMAT parquet)""")
    n = con.sql(f"SELECT count(*) FROM '{SILVER}'").fetchall()[0][0]
    context.add_output_metadata({"nb_lignes": n})

@dbt_assets(manifest=DBT.manifest_path)
def shopnova_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()

daily_job = dg.define_asset_job("shopnova_daily", selection=dg.AssetSelection.all())
daily = dg.ScheduleDefinition(
    job=daily_job,
    cron_schedule="0 6 * * *",
    execution_timezone="Africa/Casablanca",
)

defs = dg.Definitions(
    assets=[bronze_orders, silver_orders, shopnova_dbt],
    jobs=[daily_job],
    schedules=[daily],
    resources={"dbt": DbtCliResource(project_dir=DBT, profiles_dir=Path.home() / ".dbt")},
)
