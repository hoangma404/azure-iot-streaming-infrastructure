import os
import time

from delta.tables import DeltaTable

from common import build_spark_session, resolve_lakehouse_paths, table_paths

VACUUM_RETAIN_HOURS = max(0.0, float(os.getenv("VACUUM_RETAIN_HOURS", "24")))
RUN_ZORDER = os.getenv("RUN_ZORDER", "true").strip().lower() == "true"

MAINTENANCE_PLAN = [
    ("bronze_raw", None),
    ("silver_cleaned", "device_id"),
    ("silver_anomalies", "device_id"),
    ("silver_quarantine", None),
    ("gold_device_latest_state", "device_id"),
    ("gold_device_metrics_1m", "device_id"),
    ("gold_pipeline_kpi", None),
]


def log(*parts):
    print("[MAINTENANCE]", *parts, flush=True)


def maintain_table(spark, name, path, zorder_col):
    """Run Delta OPTIMIZE (with optional Z-ORDER) and VACUUM on one table."""
    if not DeltaTable.isDeltaTable(spark, path):
        log(f"Skipping {name}: not a Delta table yet ({path})")
        return

    dt = DeltaTable.forPath(spark, path)
    started = time.monotonic()

    if RUN_ZORDER and zorder_col:
        opt_df = dt.optimize().executeZOrderBy(zorder_col)
        op_label = f"OPTIMIZE ZORDER BY ({zorder_col})"
    else:
        opt_df = dt.optimize().executeCompaction()
        op_label = "OPTIMIZE"

    metrics_row = opt_df.select("metrics.numFilesAdded", "metrics.numFilesRemoved").collect()
    added = metrics_row[0]["numFilesAdded"] if metrics_row else 0
    removed = metrics_row[0]["numFilesRemoved"] if metrics_row else 0

    dt.vacuum(VACUUM_RETAIN_HOURS)
    spark.catalog.clearCache()
    elapsed = time.monotonic() - started

    log(
        f"{name}: {op_label} + VACUUM({VACUUM_RETAIN_HOURS:g}h) done in {elapsed:.2f}s "
        f"(files_added={added}, files_removed={removed})"
    )


def main():
    base_path, _ = resolve_lakehouse_paths()
    paths = table_paths(base_path)
    spark = build_spark_session("IoTLakehouseMaintenance", base_path)

    # Delta blocks VACUUM < 168h by default; disable the guard for 24h retention.
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    # Avoid Spark's default 10,000-partition VACUUM discovery stage that causes OOMs.
    vacuum_parallelism = os.getenv("SPARK_VACUUM_PARALLELISM", "8").strip()
    spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", vacuum_parallelism)
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    log(
        f"Starting Delta maintenance: lakehouse={base_path} "
        f"vacuum_retain_hours={VACUUM_RETAIN_HOURS:g} zorder={RUN_ZORDER}"
    )

    try:
        for name, zorder_col in MAINTENANCE_PLAN:
            maintain_table(spark, name, paths[name], zorder_col)
        log("Completed maintenance for all Medallion tables.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
