"""Dagster definitions: CDC sync assets (bronze ingest + dbt) and operational jobs."""

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Config,
    DefaultScheduleStatus,
    Definitions,
    In,
    Nothing,
    Out,
    MaterializeResult,
    OpExecutionContext,
    ScheduleDefinition,
    define_asset_job,
    job,
    multi_asset,
    op,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from . import config as settings
from .connector import register_connector, topic_end_offsets, wait_for_offsets
from .contract import Contract
from .download import download_olist
from .ingest import ingest_all
from .lakehouse import ensure_bucket, ensure_namespace, get_catalog
from .seed import seed_postgres, source_counts
from .simulate import SimulationConfig, apply_changes
from .verify import run_verification

dbt_project = DbtProject(project_dir=settings.DBT_PROJECT_DIR, profiles_dir=settings.DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()

BRONZE_KEYS = [AssetKey(["bronze", t]) for t in settings.TABLES] + [AssetKey(["bronze", "dead_letter"])]


# ----------------------------------------------------------------------------- assets
@multi_asset(
    specs=[AssetSpec(k, group_name="bronze", kinds={"iceberg", "kafka"},
                     description="Append-only CDC changelog validated by the data contract")
           for k in BRONZE_KEYS],
    can_subset=False,
)
def bronze_cdc_ingest(context: AssetExecutionContext):
    """Drain new Debezium events from Redpanda into bronze Iceberg tables."""
    contract = Contract.load(settings.CONTRACT_PATH)
    stats = ingest_all(get_catalog(), contract)
    dead = 0
    for table, s in stats.items():
        context.log.info(f"bronze.{table}: consumed={s.consumed} appended={s.appended} "
                         f"dead_lettered={s.dead_lettered} ops={s.ops}")
        dead += s.dead_lettered
        yield MaterializeResult(asset_key=AssetKey(["bronze", table]), metadata={
            "consumed": s.consumed, "appended": s.appended, "dead_lettered": s.dead_lettered,
            "ops": str(s.ops), "contract_version": contract.version})
    yield MaterializeResult(asset_key=AssetKey(["bronze", "dead_letter"]), metadata={"new_dead_letters": dead})


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project)
def olist_dbt(context: AssetExecutionContext, dbt: DbtCliResource):
    """silver (latest state) -> snapshots (SCD2) -> gold, plus all dbt data tests."""
    yield from dbt.cli(["build"], context=context).stream()


cdc_sync_job = define_asset_job("cdc_sync", selection="*",
                                description="Ingest new CDC events, then dbt build (incl. SCD2 snapshots)")

cdc_sync_schedule = ScheduleDefinition(job=cdc_sync_job, cron_schedule="*/10 * * * *",
                                       default_status=DefaultScheduleStatus.STOPPED)


# ----------------------------------------------------------------------------- ops
@op
def fetch_olist(context: OpExecutionContext) -> dict:
    files = download_olist(settings.RAW_DIR)
    context.log.info(f"Olist files ready: {files}")
    return files


@op
def load_source_db(context: OpExecutionContext, files: dict) -> dict:
    counts = seed_postgres(settings.PG_DSN, files)
    context.log.info(f"Postgres source rows: {counts}")
    return counts


@op(out=Out(Nothing))
def prepare_lakehouse(context: OpExecutionContext):
    ensure_bucket()
    ensure_namespace(get_catalog(), settings.BRONZE_NAMESPACE)


@op(ins={"counts": In(dict), "lake_ready": In(Nothing)})
def start_cdc(context: OpExecutionContext, counts: dict) -> dict:
    register_connector(settings.CONNECT_URL, settings.CONNECTOR_PATH)
    offsets = wait_for_offsets(settings.KAFKA_BOOTSTRAP, counts)
    context.log.info(f"Topic offsets after initial snapshot: {offsets}")
    return offsets


@job(description="One-time setup: download Olist, seed Postgres, start Debezium, wait for snapshot")
def bootstrap():
    start_cdc(counts=load_source_db(fetch_olist()), lake_ready=prepare_lakehouse())


class SimulationOpConfig(Config):
    seed: int = 42
    n_deliver: int = 200
    n_cancel: int = 50
    n_relocate: int = 300
    n_new_orders: int = 100
    n_delete: int = 30


@op
def apply_simulated_changes(context: OpExecutionContext, config: SimulationOpConfig) -> dict:
    before = topic_end_offsets(settings.KAFKA_BOOTSTRAP, settings.TABLES)
    manifest = apply_changes(settings.PG_DSN, SimulationConfig(**config.model_dump()))
    # Wait until Debezium has published every change event of this batch to Redpanda.
    expected = {t: before[t] + sum(manifest["expected_valid_events"].get(t, {}).values())
                for t in settings.TABLES}
    expected[manifest["contract_violation"]["table"]] += manifest["expected_dead_letters"]
    offsets = wait_for_offsets(settings.KAFKA_BOOTSTRAP, expected, timeout_s=300)
    context.log.info(f"Topic offsets before={before} after={offsets}")
    context.log.info(f"Simulation run {manifest['run_id']}: {manifest['expected_valid_events']}")
    context.log.info(f"Source rows now: {source_counts(settings.PG_DSN)}")
    return {"run_id": manifest["run_id"]}


@job(description="Apply a seeded batch of synthetic inserts/updates/deletes to the Postgres source")
def simulate_changes():
    apply_simulated_changes()


@op
def verify_lakehouse(context: OpExecutionContext) -> dict:
    report = run_verification()
    context.log.info(f"{report['n_checks']} checks, failed={report['n_failed']}")
    return {"passed": report["passed"]}


@job(description="Reconcile the lakehouse against Postgres and the simulation manifests")
def verify():
    verify_lakehouse()


defs = Definitions(
    assets=[bronze_cdc_ingest, olist_dbt],
    jobs=[cdc_sync_job, bootstrap, simulate_changes, verify],
    schedules=[cdc_sync_schedule],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
