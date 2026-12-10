import subprocess
from pathlib import Path
import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

HERE = Path(__file__).parent
ROOT = HERE.parent.resolve()
DBT = DbtProject(
    project_dir=(ROOT / "dbt_foot").resolve(),
    profiles_dir=(Path.home() / ".dbt"),
)
DBT.prepare_if_dev()

@dg.asset(group_name="bronze", retry_policy=dg.RetryPolicy(max_retries=2, delay=10))
def foot_bronze(context: dg.AssetExecutionContext) -> None:
    """Génère les matchs simulés et dépose les fichiers bruts dans MinIO (Bronze)."""
    subprocess.run(["python", "src/ingest_foot.py"], cwd=ROOT, check=True)
    context.log.info("Couche Bronze football ingérée dans MinIO.")

@dg.asset(key=["silver", "tracking"], deps=[foot_bronze], group_name="silver")
def foot_silver_iceberg(context: dg.AssetExecutionContext) -> None:
    """Nettoie les positions (105x68m, <=40 km/h) et écrit les tables Apache Iceberg via Spark."""
    subprocess.run(
        ["docker", "exec", "foot-spark", "spark-submit", "/home/iceberg/spark/silver_iceberg.py"],
        cwd=ROOT,
        check=True,
    )
    context.log.info("Couche Silver Iceberg mise à jour et exportée.")

@dg.asset(key=["silver", "events"], deps=[foot_silver_iceberg], group_name="silver")
def foot_silver_events() -> None:
    """Dépendance déclarative vers la source dbt silver.events."""
    return None

@dg.asset(key=["silver", "players"], deps=[foot_silver_iceberg], group_name="silver")
def foot_silver_players() -> None:
    """Dépendance déclarative vers la source dbt silver.players."""
    return None

@dbt_assets(manifest=DBT.manifest_path)
def foot_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()

@dg.asset(deps=[foot_dbt], group_name="quality")
def foot_soda_checks(context: dg.AssetExecutionContext) -> None:
    """Exécute les contrôles Soda Core sur la couche Gold."""
    subprocess.run(
        ["soda", "scan", "-d", "foot", "-c", "soda/configuration.yml", "soda/checks.yml"],
        cwd=ROOT,
        check=True,
    )
    context.log.info("Contrôles Soda Core validés.")

post_match_job = dg.define_asset_job("foot_post_match_job", selection=dg.AssetSelection.all())
post_match_schedule = dg.ScheduleDefinition(
    job=post_match_job,
    cron_schedule="0 23 * * *",
    execution_timezone="Africa/Casablanca",
)

defs = dg.Definitions(
    assets=[foot_bronze, foot_silver_iceberg, foot_silver_events, foot_silver_players, foot_dbt, foot_soda_checks],
    jobs=[post_match_job],
    schedules=[post_match_schedule],
    resources={"dbt": DbtCliResource(project_dir=DBT, profiles_dir=(Path.home() / ".dbt"))},
)
