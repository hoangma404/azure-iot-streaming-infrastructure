import json
import os
import tempfile
import time
from datetime import datetime, timezone, timedelta

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F
from azure.storage.blob import ContentSettings

from common import blob_service_client, ensure_container, utc_now

RAW_CONTAINER = os.getenv("RAW_CONTAINER", "iot-raw")
OUT_CONTAINER = os.getenv("PROCESSED_CONTAINER", "iot-processed")
ANOMALY_CONTAINER = os.getenv("ANOMALY_CONTAINER", "iot-anomalies")
INTERVAL = max(5, int(os.getenv("PROCESS_INTERVAL", "15")))
ACTIVE_WINDOW_MINUTES = int(os.getenv("ACTIVE_WINDOW_MINUTES", "5"))
EXPECTED_SENSOR_COUNT = int(os.getenv("EXPECTED_SENSOR_COUNT", "100"))
TEMPERATURE_ALERT_THRESHOLD = float(os.getenv("TEMPERATURE_ALERT_THRESHOLD", "40"))
VIBRATION_ALERT_THRESHOLD = float(os.getenv("VIBRATION_ALERT_THRESHOLD", "1.0"))
STATE_BLOB = "state/spark_state.json"
SUMMARY_BLOB = "latest/summary.json"


def log(*parts):
    print("[M4]", *parts, flush=True)


def parse_time(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def iso_time(value):
    if value is None:
        return None
    if isinstance(value, str):
        parsed = parse_time(value)
        return parsed.isoformat() if parsed else value
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def empty_state():
    return {
        "version": 1,
        "last_blob_name": "",
        "total_raw_records": 0,
        "total_valid_records": 0,
        "dropped_records": 0,
        "raw_objects_read": 0,
        "raw_bytes_read": 0,
        "temperature_alert_records": 0,
        "vibration_alert_records": 0,
        "anomaly_records": 0,
        "max_event_time": None,
        "devices": {},
    }


def load_json_blob(container, name):
    try:
        raw = container.get_blob_client(name).download_blob().readall()
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return None


def save_json_blob(container, name, payload):
    container.get_blob_client(name).upload_blob(
        json.dumps(payload, default=str).encode("utf-8"),
        overwrite=True,
        content_settings=ContentSettings(content_type="application/json"),
    )


def archive_anomalies(local_files, source_blobs, container):
    for local_path, source_blob in zip(local_files, source_blobs):
        anomaly_lines = []
        with open(local_path, "r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    log(f"Skipping invalid JSON in {source_blob.name}:{line_number}: {exc}")
                    continue
                if not isinstance(record, dict):
                    log(f"Skipping non-object JSON in {source_blob.name}:{line_number}")
                    continue

                try:
                    temperature = float(record.get("temperature"))
                except (TypeError, ValueError):
                    temperature = None
                try:
                    vibration = float(record.get("vibration"))
                except (TypeError, ValueError):
                    vibration = None

                reasons = []
                if temperature is not None and temperature >= TEMPERATURE_ALERT_THRESHOLD:
                    reasons.append(f"temperature >= {TEMPERATURE_ALERT_THRESHOLD}")
                if vibration is not None and vibration >= VIBRATION_ALERT_THRESHOLD:
                    reasons.append(f"vibration >= {VIBRATION_ALERT_THRESHOLD}")
                if reasons:
                    archived_record = dict(record)
                    archived_record["anomaly_reasons"] = reasons
                    archived_record["source_blob"] = source_blob.name
                    anomaly_lines.append(json.dumps(archived_record))

        if anomaly_lines:
            blob = container.get_blob_client(source_blob.name)
            blob.upload_blob(
                ("\n".join(anomaly_lines) + "\n").encode("utf-8"),
                overwrite=True,
                content_settings=ContentSettings(content_type="application/x-ndjson"),
            )
            log(
                f"Archived {len(anomaly_lines)} anomalous records from "
                f"{source_blob.name} -> azure://{ANOMALY_CONTAINER}/{source_blob.name}"
            )


def state_from_previous_summary(summary, checkpoint_name):
    """Seed cumulative counters from the existing dashboard summary once."""
    state = empty_state()
    if not isinstance(summary, dict):
        return state

    metrics = summary.get("metrics") or {}
    state["last_blob_name"] = checkpoint_name or ""
    state["total_valid_records"] = int(summary.get("total_valid_records") or metrics.get("valid_records") or 0)
    state["total_raw_records"] = int(metrics.get("total_raw_records") or state["total_valid_records"])
    state["dropped_records"] = int(metrics.get("dropped_records") or max(0, state["total_raw_records"] - state["total_valid_records"]))
    state["raw_objects_read"] = int(metrics.get("raw_objects_read") or summary.get("raw_objects_read") or 0)
    state["raw_bytes_read"] = int(metrics.get("raw_bytes_read") or round(float(metrics.get("raw_size_kb") or 0) * 1024))
    state["temperature_alert_records"] = int(metrics.get("temperature_alert_records") or 0)
    state["vibration_alert_records"] = int(metrics.get("vibration_alert_records") or 0)
    state["anomaly_records"] = int(metrics.get("anomaly_records") or 0)
    state["max_event_time"] = metrics.get("max_event_time")

    for row in summary.get("devices", []):
        device_id = str(row.get("device_id") or "").strip()
        records = int(row.get("records") or 0)
        if not device_id or records <= 0:
            continue
        state["devices"][device_id] = {
            "records": records,
            # Existing dashboard averages are rounded to 2/3 decimals; this is
            # a one-time seed. New batches are accumulated using Spark sums.
            "sum_temperature": float(row.get("avg_temperature") or 0) * records,
            "sum_humidity": float(row.get("avg_humidity") or 0) * records,
            "sum_vibration": float(row.get("avg_vibration") or 0) * records,
            "min_temperature": row.get("min_temperature"),
            "max_temperature": row.get("max_temperature"),
            "min_humidity": row.get("min_humidity"),
            "max_humidity": row.get("max_humidity"),
            "max_vibration": row.get("max_vibration"),
            "temperature_alert_records": int(row.get("temperature_alert_records") or 0),
            "vibration_alert_records": int(row.get("vibration_alert_records") or 0),
            "last_seen": row.get("last_seen"),
        }
    return state


def merge_number(old, new, operation):
    if new is None:
        return old
    if old is None:
        return new
    if operation == "min":
        return min(old, new)
    return max(old, new)


# Connect to Azure with retry so a temporary startup/network delay does not kill M4.
while True:
    try:
        service = blob_service_client()
        raw_container = ensure_container(service, RAW_CONTAINER)
        out_container = ensure_container(service, OUT_CONTAINER)
        anomaly_container = ensure_container(service, ANOMALY_CONTAINER)
        break
    except Exception as exc:
        log("Waiting for Azure Blob Storage:", repr(exc))
        time.sleep(5)

spark = (
    SparkSession.builder.appName("IoTStreamingSeminarProcessing")
    .master("local[*]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

state = load_json_blob(out_container, STATE_BLOB)
if not isinstance(state, dict) or state.get("version") != 1:
    state = empty_state()
    # Reuse the already-published dashboard totals instead of re-downloading
    # thousands of historical JSONL files on the first upgraded run.
    previous_summary = load_json_blob(out_container, SUMMARY_BLOB)
    if previous_summary:
        summary_time = parse_time(previous_summary.get("generated_at"))
        checkpoint = ""
        scanned = 0
        for item in raw_container.list_blobs(name_starts_with="raw/"):
            scanned += 1
            modified = getattr(item, "last_modified", None)
            if summary_time is None or (modified is not None and modified <= summary_time):
                if item.name > checkpoint:
                    checkpoint = item.name
        state = state_from_previous_summary(previous_summary, checkpoint)
        log(f"Initialized incremental checkpoint at {checkpoint or '(none)'}; metadata_scanned={scanned}; historical totals reused.")
    else:
        log("No previous summary/state found; first run will process existing raw blobs once.")
    save_json_blob(out_container, STATE_BLOB, state)
else:
    log(f"Restored checkpoint: {state.get('last_blob_name') or '(none)'}")

log(
    f"Incremental Spark processor started. Interval={INTERVAL}s, "
    f"active window={ACTIVE_WINDOW_MINUTES}m, expected sensors={EXPECTED_SENSOR_COUNT}."
)



last_batch_start = None

while True:
    batch_start = time.perf_counter()
    df = None
    cleaned = None
    try:
        # Listing returns blob metadata only. Download content for NEW blobs only.
        new_blobs = [
            item for item in raw_container.list_blobs(name_starts_with="raw/")
            if item.name > state.get("last_blob_name", "")
        ]
        new_blobs.sort(key=lambda item: item.name)

        if not new_blobs:
            log("No new raw blobs; waiting for next cycle.")
            time.sleep(INTERVAL)
            continue

        batch_start_gap = (
            round(batch_start - last_batch_start, 3)
            if last_batch_start is not None
            else None
        )
        last_batch_start = batch_start

        new_raw_bytes = sum(int(getattr(item, "size", 0) or 0) for item in new_blobs)
        with tempfile.TemporaryDirectory() as tmp:
            local_files = []
            for idx, item in enumerate(new_blobs):
                local_path = os.path.join(tmp, f"new_{idx:06d}.jsonl")
                downloader = raw_container.download_blob(item.name)
                with open(local_path, "wb") as file:
                    file.write(downloader.readall())
                local_files.append(local_path)

            archive_anomalies(local_files, new_blobs, anomaly_container)

            log(f"Downloaded {len(new_blobs)} new blobs ({new_raw_bytes:,} bytes); starting Spark batch.")
            df = spark.read.json(local_files).persist(StorageLevel.MEMORY_AND_DISK)
            batch_raw_records = df.count()
            cleaned = (
                df.withColumn("device_id", F.trim(F.col("device_id").cast("string")))
                .withColumn("temperature", F.col("temperature").cast("double"))
                .withColumn("humidity", F.col("humidity").cast("double"))
                .withColumn("vibration", F.col("vibration").cast("double"))
                .withColumn("event_time", F.to_timestamp("timestamp"))
                .filter(F.col("device_id").isNotNull() & (F.col("device_id") != ""))
                .filter(F.col("temperature").isNotNull())
                .filter(F.col("humidity").between(0, 100))
                .filter(F.col("vibration").isNotNull() & (F.col("vibration") >= 0))
                .filter(F.col("event_time").isNotNull())
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            batch_valid_records = cleaned.count()
            batch_dropped_records = max(0, batch_raw_records - batch_valid_records)

            grouped = cleaned.groupBy("device_id").agg(
                F.count("*").alias("records"),
                F.sum("temperature").alias("sum_temperature"),
                F.sum("humidity").alias("sum_humidity"),
                F.sum("vibration").alias("sum_vibration"),
                F.min("temperature").alias("min_temperature"),
                F.max("temperature").alias("max_temperature"),
                F.min("humidity").alias("min_humidity"),
                F.max("humidity").alias("max_humidity"),
                F.max("vibration").alias("max_vibration"),
                F.sum(F.when(F.col("temperature") >= TEMPERATURE_ALERT_THRESHOLD, 1).otherwise(0)).alias("temperature_alert_records"),
                F.sum(F.when(F.col("vibration") >= VIBRATION_ALERT_THRESHOLD, 1).otherwise(0)).alias("vibration_alert_records"),
                F.max("event_time").alias("last_seen"),
            ).collect()

            latest_readings = (
                cleaned.withColumn(
                    "_reading_rank",
                    F.row_number().over(
                        Window.partitionBy("device_id").orderBy(F.col("event_time").desc())
                    ),
                )
                .filter(F.col("_reading_rank") == 1)
                .select("device_id", "event_time", "temperature", "humidity", "vibration")
                .collect()
            )

            batch_global = cleaned.agg(
                F.max("event_time").alias("max_event_time"),
                F.sum(F.when(F.col("temperature") >= TEMPERATURE_ALERT_THRESHOLD, 1).otherwise(0)).alias("temperature_alert_records"),
                F.sum(F.when(F.col("vibration") >= VIBRATION_ALERT_THRESHOLD, 1).otherwise(0)).alias("vibration_alert_records"),
                F.sum(F.when((F.col("temperature") >= TEMPERATURE_ALERT_THRESHOLD) | (F.col("vibration") >= VIBRATION_ALERT_THRESHOLD), 1).otherwise(0)).alias("anomaly_records"),
            ).first()

        # Merge the small per-device Spark result into cumulative state.
        for row in grouped:
            item = row.asDict(recursive=True)
            device_id = item["device_id"]
            current = state["devices"].setdefault(device_id, {
                "records": 0, "sum_temperature": 0.0, "sum_humidity": 0.0, "sum_vibration": 0.0,
                "min_temperature": None, "max_temperature": None, "min_humidity": None,
                "max_humidity": None, "max_vibration": None, "temperature_alert_records": 0,
                "vibration_alert_records": 0, "last_seen": None,
                "latest_reading_time": None, "latest_temperature": None,
                "latest_humidity": None, "latest_vibration": None,
            })
            for field in ("records", "temperature_alert_records", "vibration_alert_records"):
                current[field] = int(current.get(field, 0)) + int(item.get(field) or 0)
            for field in ("sum_temperature", "sum_humidity", "sum_vibration"):
                current[field] = float(current.get(field, 0.0)) + float(item.get(field) or 0.0)
            for field in ("min_temperature", "min_humidity"):
                current[field] = merge_number(current.get(field), item.get(field), "min")
            for field in ("max_temperature", "max_humidity", "max_vibration"):
                current[field] = merge_number(current.get(field), item.get(field), "max")
            new_seen = iso_time(item.get("last_seen"))
            old_seen = parse_time(current.get("last_seen"))
            new_seen_dt = parse_time(new_seen)
            if new_seen_dt and (old_seen is None or new_seen_dt > old_seen):
                current["last_seen"] = new_seen

        for row in latest_readings:
            item = row.asDict(recursive=True)
            current = state["devices"][item["device_id"]]
            new_reading_time = iso_time(item.get("event_time"))
            old_reading_time = parse_time(current.get("latest_reading_time"))
            new_reading_time_dt = parse_time(new_reading_time)
            if new_reading_time_dt and (
                old_reading_time is None or new_reading_time_dt > old_reading_time
            ):
                current["latest_reading_time"] = new_reading_time
                current["latest_temperature"] = float(item["temperature"])
                current["latest_humidity"] = float(item["humidity"])
                current["latest_vibration"] = float(item["vibration"])

        state["total_raw_records"] += int(batch_raw_records)
        state["total_valid_records"] += int(batch_valid_records)
        state["dropped_records"] += int(batch_dropped_records)
        state["raw_objects_read"] += len(new_blobs)
        state["raw_bytes_read"] += new_raw_bytes
        state["temperature_alert_records"] += int(batch_global["temperature_alert_records"] or 0)
        state["vibration_alert_records"] += int(batch_global["vibration_alert_records"] or 0)
        state["anomaly_records"] += int(batch_global["anomaly_records"] or 0)
        batch_max_time = iso_time(batch_global["max_event_time"])
        if batch_max_time:
            old_max = parse_time(state.get("max_event_time"))
            new_max = parse_time(batch_max_time)
            if new_max and (old_max is None or new_max > old_max):
                state["max_event_time"] = batch_max_time

        # Commit the checkpoint only after all blobs in this batch were processed.
        state["last_blob_name"] = new_blobs[-1].name
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(minutes=ACTIVE_WINDOW_MINUTES)
        devices = []
        active_devices = 0
        alert_devices = 0
        for device_id, item in sorted(state["devices"].items()):
            records = int(item["records"])
            last_seen = parse_time(item.get("last_seen"))
            is_active = bool(last_seen and last_seen >= cutoff)
            if is_active:
                active_devices += 1
            temp_alert = (
                is_active
                and item.get("latest_temperature") is not None
                and item["latest_temperature"] >= TEMPERATURE_ALERT_THRESHOLD
            )
            vib_alert = (
                is_active
                and item.get("latest_vibration") is not None
                and item["latest_vibration"] >= VIBRATION_ALERT_THRESHOLD
            )
            if temp_alert or vib_alert:
                alert_devices += 1
            devices.append({
                "device_id": device_id,
                "records": records,
                "avg_temperature": round(item["sum_temperature"] / records, 2),
                "avg_humidity": round(item["sum_humidity"] / records, 2),
                "avg_vibration": round(item["sum_vibration"] / records, 3),
                "min_temperature": round(item["min_temperature"], 2) if item.get("min_temperature") is not None else None,
                "max_temperature": round(item["max_temperature"], 2) if item.get("max_temperature") is not None else None,
                "min_humidity": round(item["min_humidity"], 2) if item.get("min_humidity") is not None else None,
                "max_humidity": round(item["max_humidity"], 2) if item.get("max_humidity") is not None else None,
                "max_vibration": round(item["max_vibration"], 3) if item.get("max_vibration") is not None else None,
                "latest_temperature": round(item["latest_temperature"], 2) if item.get("latest_temperature") is not None else None,
                "latest_humidity": round(item["latest_humidity"], 2) if item.get("latest_humidity") is not None else None,
                "latest_vibration": round(item["latest_vibration"], 3) if item.get("latest_vibration") is not None else None,
                "latest_reading_time": item.get("latest_reading_time"),
                "temperature_alert_records": int(item["temperature_alert_records"]),
                "vibration_alert_records": int(item["vibration_alert_records"]),
                "temperature_alert": temp_alert,
                "vibration_alert": vib_alert,
                "last_seen": item.get("last_seen"),
            })

        batch_duration = round(time.perf_counter() - batch_start, 3)
        throughput = round(batch_valid_records / batch_duration, 2) if batch_duration > 0 else 0.0
        quality = round(state["total_valid_records"] * 100.0 / state["total_raw_records"], 2) if state["total_raw_records"] else 100.0
        anomaly_rate = round(state["anomaly_records"] * 100.0 / state["total_valid_records"], 2) if state["total_valid_records"] else 0.0
        device_alert_rate = round(alert_devices * 100.0 / len(devices), 2) if devices else 0.0
        max_event_time = parse_time(state.get("max_event_time"))
        freshness = round(max(0.0, (now - max_event_time).total_seconds()), 3) if max_event_time else None

        result = {
            "generated_at": utc_now(),
            "expected_sensor_count": EXPECTED_SENSOR_COUNT,
            "total_valid_records": state["total_valid_records"],
            "raw_objects_read": state["raw_objects_read"],
            "devices": devices,
            "metrics": {
                "batch_duration_sec": batch_duration,
                "process_interval_sec": INTERVAL,
		"batch_start_gap_sec": batch_start_gap,
                "within_processing_interval": batch_duration < INTERVAL,
                "throughput_records_per_sec": throughput,
                "raw_objects_read": state["raw_objects_read"],
                "raw_bytes_read": state["raw_bytes_read"],
                "raw_size_kb": round(state["raw_bytes_read"] / 1024.0, 2),
                "total_raw_records": state["total_raw_records"],
                "valid_records": state["total_valid_records"],
                "dropped_records": state["dropped_records"],
                "data_quality_percent": quality,
                "max_event_time": state.get("max_event_time"),
                "data_freshness_lag_sec": freshness,
                "active_window_minutes": ACTIVE_WINDOW_MINUTES,
                "active_devices": active_devices,
                "inactive_devices": max(0, EXPECTED_SENSOR_COUNT - active_devices),
                "temperature_alert_records": state["temperature_alert_records"],
                "vibration_alert_records": state["vibration_alert_records"],
                "anomaly_records": state["anomaly_records"],
                "anomaly_rate_percent": anomaly_rate,
                "alert_devices": alert_devices,
                "device_alert_rate_percent": device_alert_rate,
                "temperature_alert_threshold": TEMPERATURE_ALERT_THRESHOLD,
                "vibration_alert_threshold": VIBRATION_ALERT_THRESHOLD,
                "new_raw_objects_this_batch": len(new_blobs),
                "new_valid_records_this_batch": batch_valid_records,
            },
        }

        save_json_blob(out_container, STATE_BLOB, state)
        save_json_blob(out_container, SUMMARY_BLOB, result)
        log(
            f"Processed {batch_valid_records}/{batch_raw_records} new records from {len(new_blobs)} new files; "
            f"cumulative={state['total_valid_records']:,}, duration={batch_duration}s, "
            f"throughput={throughput} rec/s, active={active_devices}/{EXPECTED_SENSOR_COUNT}; "
            f"updated azure://{OUT_CONTAINER}/{SUMMARY_BLOB}"
        )

    except Exception as exc:
        log("Processing error:", repr(exc))
    finally:
        if cleaned is not None:
            cleaned.unpersist()
        if df is not None:
            df.unpersist()

    time.sleep(INTERVAL)
