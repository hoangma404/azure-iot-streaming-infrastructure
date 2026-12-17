"""Đọc 3 bảng Gold Delta (local hoặc ADLS Gen2) bằng delta-rs. File này không phụ thuộc Streamlit."""
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
from deltalake import DeltaTable

LOCAL_TZ = "Asia/Ho_Chi_Minh"

# Cột cần đọc từ mỗi bảng (chỉ đọc cột cần để nhanh)
LATEST_STATE_COLS = [
    "device_id", "total_records", "avg_temperature", "avg_humidity", "avg_vibration",
    "min_temperature", "max_temperature", "min_humidity", "max_humidity", "max_vibration",
    "latest_temperature", "latest_humidity", "latest_vibration", "latest_reading_time",
    "temperature_alert_records", "vibration_alert_records",
    "temperature_alert", "vibration_alert", "last_seen", "updated_at",
]
KPI_COLS = [
    "batch_id", "recorded_at", "batch_duration_sec", "process_interval_sec",
    "within_processing_interval", "raw_records_batch", "valid_records_batch",
    "quarantine_records_batch", "anomaly_records_batch",
    "temperature_alert_records_batch", "vibration_alert_records_batch",
    "throughput_records_per_sec", "ingest_throughput_msg_per_sec", "data_quality_percent",
    "max_event_time", "data_freshness_lag_sec", "active_devices_batch",
    "temperature_alert_threshold", "vibration_alert_threshold",
]
METRICS_1M_COLS = [
    "metric_date", "window_start", "window_end", "device_id", "records",
    "avg_temperature", "min_temperature", "max_temperature",
    "avg_humidity", "avg_vibration", "max_vibration", "anomaly_count",
]


def table_uri(name):
    """name: device_latest_state | pipeline_kpi | device_metrics_1m"""
    base = os.getenv("LAKEHOUSE_BASE_PATH", "").strip()
    if base:  # chạy local (docker-compose.local.yml mount ở /lakehouse)
        return f"{base.rstrip('/')}/gold/{name}"
    account = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    fs = os.getenv("AZURE_STORAGE_FILESYSTEM", "lakehouse").strip()
    if not account:
        raise RuntimeError("Thiếu LAKEHOUSE_BASE_PATH hoặc AZURE_STORAGE_ACCOUNT_NAME.")
    return f"abfss://{fs}@{account}.dfs.core.windows.net/gold/{name}"


def storage_options():
    if os.getenv("LAKEHOUSE_BASE_PATH", "").strip():
        return None
    account = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "").strip()
    mode = os.getenv("AZURE_AUTH_MODE", "oauth").strip().lower()
    opts = {"azure_storage_account_name": account}
    if mode == "sas":
        opts["azure_storage_sas_token"] = os.getenv("AZURE_STORAGE_SAS_TOKEN", "").strip()
    else:
        opts["azure_tenant_id"] = os.getenv("AZURE_TENANT_ID", "").strip()
        opts["azure_client_id"] = os.getenv("AZURE_CLIENT_ID", "").strip()
        opts["azure_client_secret"] = os.getenv("AZURE_CLIENT_SECRET", "").strip()
    return opts


def open_table(name, version=None):
    return DeltaTable(table_uri(name), storage_options=storage_options(), version=version)


def _to_local_time(df, cols):
    for c in cols:
        if c in df.columns:
            s = pd.to_datetime(df[c], utc=True, errors="coerce")
            df[c] = s.dt.tz_convert(LOCAL_TZ).dt.tz_localize(None)
    return df


def _existing(dt, wanted):
    have = {f.name for f in dt.schema().fields}
    return [c for c in wanted if c in have]


def load_latest_state(version=None):
    dt = open_table("device_latest_state", version)
    df = dt.to_pyarrow_table(columns=_existing(dt, LATEST_STATE_COLS)).to_pandas()
    for c in ("temperature_alert", "vibration_alert"):
        if c in df.columns:
            df[c] = df[c].fillna(False).astype(bool)
    return _to_local_time(df, ["latest_reading_time", "last_seen", "updated_at"])


def load_pipeline_kpi(last_n=360):
    """360 batch x 10s = 60 phút gần nhất."""
    dt = open_table("pipeline_kpi")
    df = dt.to_pyarrow_table(columns=_existing(dt, KPI_COLS)).to_pandas()
    df = df.sort_values("batch_id").tail(last_n).reset_index(drop=True)
    return _to_local_time(df, ["recorded_at", "max_event_time"])


def load_metrics_1m(minutes=60):
    """Chỉ đọc partition metric_date của hôm nay (và hôm qua nếu gần nửa đêm UTC)."""
    dt = open_table("device_metrics_1m")
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=minutes)
    frames = []
    for d in sorted({cutoff.date(), now.date()}):
        try:
            t = dt.to_pyarrow_table(
                columns=_existing(dt, METRICS_1M_COLS),
                partitions=[("metric_date", "=", d.isoformat())],
                filters=[("window_start", ">=", cutoff)],
            )
            frames.append(t.to_pandas())
        except Exception:
            continue
    if not frames:
        return pd.DataFrame(columns=METRICS_1M_COLS)
    df = pd.concat(frames, ignore_index=True)
    ws = pd.to_datetime(df["window_start"], utc=True)
    df = df[ws >= cutoff].copy()
    return _to_local_time(df, ["window_start", "window_end"])


def table_history(name, limit=50):
    dt = open_table(name)
    hist = dt.history(limit)
    rows = [
        {
            "version": h.get("version"),
            "timestamp": pd.to_datetime(h.get("timestamp"), unit="ms", utc=True)
            .tz_convert(LOCAL_TZ).tz_localize(None) if h.get("timestamp") else None,
            "operation": h.get("operation"),
        }
        for h in hist
    ]
    return pd.DataFrame(rows).sort_values("version", ascending=False), dt.version()


SNAPSHOT_COLS = {
    "device_latest_state": LATEST_STATE_COLS,
    "device_metrics_1m": METRICS_1M_COLS,
    "pipeline_kpi": KPI_COLS,
}


def load_snapshot(name, version, limit=2000):
    """Đọc 1 version cũ của bảng; chỉ lấy `limit` dòng đầu để bảng lớn vẫn nhanh."""
    dt = open_table(name, version)
    ds = dt.to_pyarrow_dataset()
    total = ds.count_rows()
    df = ds.head(limit, columns=_existing(dt, SNAPSHOT_COLS[name])).to_pandas()
    return df, total