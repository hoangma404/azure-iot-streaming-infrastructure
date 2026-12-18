import os
from urllib.parse import urlparse

from pyspark.sql import SparkSession


def resolve_lakehouse_paths():
    """Return (lakehouse_base_path, checkpoint_base_path) for local or ADLS Gen2."""
    base_path = os.getenv("LAKEHOUSE_BASE_PATH", "").strip().rstrip("/")
    if not base_path:
        account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
        filesystem = os.getenv("AZURE_STORAGE_FILESYSTEM", "lakehouse").strip() or "lakehouse"
        if not account_name:
            raise RuntimeError(
                "Either LAKEHOUSE_BASE_PATH or AZURE_STORAGE_ACCOUNT_NAME must be configured."
            )
        base_path = f"abfss://{filesystem}@{account_name}.dfs.core.windows.net"

    checkpoint_base = os.getenv("CHECKPOINT_BASE_PATH", "").strip().rstrip("/")
    if not checkpoint_base:
        checkpoint_base = f"{base_path}/_checkpoints"

    return base_path, checkpoint_base


def table_paths(base_path):
    """Return all Medallion Delta table paths under base_path."""
    return {
        "bronze_raw": f"{base_path}/bronze/iot_raw",
        "silver_cleaned": f"{base_path}/silver/iot_cleaned",
        "silver_anomalies": f"{base_path}/silver/iot_anomalies",
        "silver_quarantine": f"{base_path}/silver/iot_quarantine",
        "gold_device_latest_state": f"{base_path}/gold/device_latest_state",
        "gold_pipeline_kpi": f"{base_path}/gold/pipeline_kpi",
        "gold_device_metrics_1m": f"{base_path}/gold/device_metrics_1m",
    }


def _extract_adls_account_name(base_path):
    account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    if account_name:
        return account_name
    if base_path.startswith("abfss://"):
        host = urlparse(base_path).hostname or ""
        return host.split(".")[0] if host else ""
    return ""


def _apply_adls_auth(builder, account_name):
    """Configure Hadoop ABFS authentication for OAuth2 Service Principal or SAS token."""
    auth_mode = os.getenv("AZURE_AUTH_MODE", "oauth").strip().lower()
    suffix = f"{account_name}.dfs.core.windows.net"

    if auth_mode == "oauth":
        tenant_id = os.getenv("AZURE_TENANT_ID", "").strip()
        client_id = os.getenv("AZURE_CLIENT_ID", "").strip()
        client_secret = os.getenv("AZURE_CLIENT_SECRET", "").strip()
        if not (tenant_id and client_id and client_secret):
            raise RuntimeError(
                "AZURE_TENANT_ID, AZURE_CLIENT_ID, and AZURE_CLIENT_SECRET are required for OAuth mode."
            )
        return (
            builder.config(f"fs.azure.account.auth.type.{suffix}", "OAuth")
            .config(
                f"fs.azure.account.oauth.provider.type.{suffix}",
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
            )
            .config(f"fs.azure.account.oauth2.client.id.{suffix}", client_id)
            .config(f"fs.azure.account.oauth2.client.secret.{suffix}", client_secret)
            .config(
                f"fs.azure.account.oauth2.client.endpoint.{suffix}",
                f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
            )
        )

    if auth_mode == "sas":
        sas_token = os.getenv("AZURE_STORAGE_SAS_TOKEN", "").strip().lstrip("?")
        if not sas_token:
            raise RuntimeError("AZURE_STORAGE_SAS_TOKEN is required for SAS mode.")
        return (
            builder.config(f"fs.azure.account.auth.type.{suffix}", "SAS")
            .config(
                f"fs.azure.sas.token.provider.type.{suffix}",
                "org.apache.hadoop.fs.azurebfs.sas.FixedSASProvider",
            )
            .config(f"fs.azure.sas.fixed.token.{suffix}", sas_token)
        )

    raise RuntimeError(f"Unsupported AZURE_AUTH_MODE: {auth_mode!r}. Expected 'oauth' or 'sas'.")


def build_spark_session(app_name, base_path):
    """Build a SparkSession configured for Delta Lake and optional ADLS Gen2."""
    shuffle_partitions = os.getenv("SPARK_SHUFFLE_PARTITIONS", "12").strip()
    spark_master = os.getenv("SPARK_MASTER", "").strip()
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "").strip()

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.scheduler.mode", "FAIR")
    )

    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)

    if spark_master:
        builder = builder.master(spark_master)

    if base_path.startswith("abfss://"):
        account_name = _extract_adls_account_name(base_path)
        if not account_name:
            raise RuntimeError("Could not determine ADLS Gen2 account name for abfss:// path.")
        builder = _apply_adls_auth(builder, account_name)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
