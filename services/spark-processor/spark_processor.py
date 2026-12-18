import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import build_spark_session, resolve_lakehouse_paths, table_paths

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot-sensor-data")
KAFKA_STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
PROCESS_INTERVAL = max(1, int(os.getenv("PROCESS_INTERVAL", "10")))
MAX_OFFSETS_PER_TRIGGER = max(1, int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "300000")))
TEMPERATURE_ALERT_THRESHOLD = float(os.getenv("TEMPERATURE_ALERT_THRESHOLD", "40.0"))
VIBRATION_ALERT_THRESHOLD = float(os.getenv("VIBRATION_ALERT_THRESHOLD", "1.0"))

SENSOR_JSON_SCHEMA = StructType(
    [
        StructField("device_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("vibration", DoubleType(), True),
    ]
)

PIPELINE_KPI_SCHEMA = StructType(
    [
        StructField("batch_id", LongType(), False),
        StructField("recorded_at", TimestampType(), False),
        StructField("batch_duration_sec", DoubleType(), False),
        StructField("process_interval_sec", IntegerType(), False),
        StructField("within_processing_interval", BooleanType(), False),
        StructField("raw_records_batch", LongType(), False),
        StructField("valid_records_batch", LongType(), False),
        StructField("quarantine_records_batch", LongType(), False),
        StructField("anomaly_records_batch", LongType(), False),
        StructField("temperature_alert_records_batch", LongType(), False),
        StructField("vibration_alert_records_batch", LongType(), False),
        StructField("throughput_records_per_sec", DoubleType(), False),
        StructField("ingest_throughput_msg_per_sec", DoubleType(), False),
        StructField("data_quality_percent", DoubleType(), False),
        StructField("max_event_time", TimestampType(), True),
        StructField("data_freshness_lag_sec", DoubleType(), True),
        StructField("active_devices_batch", LongType(), False),
        StructField("temperature_alert_threshold", DoubleType(), False),
        StructField("vibration_alert_threshold", DoubleType(), False),
    ]
)


_KNOWN_DELTA_TABLES = set()
_KNOWN_DELTA_TABLES_LOCK = threading.Lock()


def log(*parts):
    print("[SPARK]", *parts, flush=True)


def _is_known_delta_table(spark, target_path):
    """Avoid repeated ADLS metadata checks once a Delta table is known to exist."""
    with _KNOWN_DELTA_TABLES_LOCK:
        if target_path in _KNOWN_DELTA_TABLES:
            return True
    if DeltaTable.isDeltaTable(spark, target_path):
        with _KNOWN_DELTA_TABLES_LOCK:
            _KNOWN_DELTA_TABLES.add(target_path)
        return True
    return False


def _mark_known_delta_table(target_path):
    with _KNOWN_DELTA_TABLES_LOCK:
        _KNOWN_DELTA_TABLES.add(target_path)


def target_write_partitions(row_count, max_partitions=12):
    """Choose output file count based on batch size to avoid tiny-file ADLS overhead."""
    if row_count <= 5000:
        return 1
    if row_count <= 25000:
        return 2
    if row_count <= 100000:
        return 4
    return max_partitions


def execute_with_delta_retry(operation_name, fn, max_attempts=4, base_delay=0.5):
    """Retry Delta MERGE operations when concurrent OPTIMIZE commits first."""
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as exc:
            msg = str(exc)
            is_conflict = "DELTA_CONCURRENT_" in msg or "ConcurrentAppendException" in msg
            if not is_conflict or attempt == max_attempts:
                raise
            delay = base_delay * attempt
            log(
                f"{operation_name} hit concurrent Delta commit "
                f"(attempt {attempt}/{max_attempts}), retrying in {delay:.1f}s"
            )
            time.sleep(delay)


def write_delta_append(df, target_path, partition_by=None, num_files=None):
    out_df = df.coalesce(num_files) if num_files else df
    writer = out_df.write.format("delta").mode("append")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(target_path)


def split_silver_records(raw_stage_df):
    """Parse raw JSON payloads and split valid readings from quarantined records."""
    parsed_df = raw_stage_df.withColumn(
        "_parsed", F.from_json(F.col("raw_payload"), SENSOR_JSON_SCHEMA)
    ).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "ingest_date",
        "raw_payload",
        "_parsed",
        F.trim(F.col("_parsed.device_id")).alias("device_id"),
        F.to_timestamp(F.col("_parsed.timestamp")).alias("event_time"),
        F.col("_parsed.temperature").cast("double").alias("temperature"),
        F.col("_parsed.humidity").cast("double").alias("humidity"),
        F.col("_parsed.vibration").cast("double").alias("vibration"),
    )

    valid_condition = (
        F.col("_parsed").isNotNull()
        & F.col("device_id").isNotNull()
        & (F.col("device_id") != "")
        & F.col("event_time").isNotNull()
        & F.col("temperature").isNotNull()
        & F.col("humidity").isNotNull()
        & F.col("humidity").between(0.0, 100.0)
        & F.col("vibration").isNotNull()
        & (F.col("vibration") >= 0.0)
    )

    cleaned_df = (
        parsed_df.filter(valid_condition)
        .withColumn("event_date", F.to_date(F.col("event_time")))
        .withColumn("temperature_alert", F.col("temperature") >= F.lit(TEMPERATURE_ALERT_THRESHOLD))
        .withColumn("vibration_alert", F.col("vibration") >= F.lit(VIBRATION_ALERT_THRESHOLD))
        .withColumn("is_anomaly", F.col("temperature_alert") | F.col("vibration_alert"))
        .withColumn("ingest_timestamp", F.current_timestamp())
        .select(
            "device_id",
            "event_time",
            "event_date",
            "temperature",
            "humidity",
            "vibration",
            "temperature_alert",
            "vibration_alert",
            "is_anomaly",
            "kafka_partition",
            "kafka_offset",
            "ingest_timestamp",
        )
    )

    all_parsed_fields_null = (
        F.col("_parsed").isNull()
        | (
            F.col("_parsed.device_id").isNull()
            & F.col("_parsed.timestamp").isNull()
            & F.col("_parsed.temperature").isNull()
            & F.col("_parsed.humidity").isNull()
            & F.col("_parsed.vibration").isNull()
        )
    )

    quarantine_reason = (
        F.when(all_parsed_fields_null, F.lit("malformed_json"))
        .when(F.col("device_id").isNull() | (F.col("device_id") == ""), F.lit("invalid_device_id"))
        .when(F.col("event_time").isNull(), F.lit("invalid_timestamp"))
        .otherwise(F.lit("out_of_range_or_null_metric"))
    )

    quarantine_df = (
        parsed_df.filter(~valid_condition)
        .withColumn("quarantine_reason", quarantine_reason)
        .withColumn("quarantined_at", F.current_timestamp())
        .select(
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "ingest_date",
            "quarantine_reason",
            "raw_payload",
            "quarantined_at",
        )
    )

    return cleaned_df, quarantine_df


def upsert_device_latest_state(spark, cleaned_df, target_path, valid_records=0):
    """Aggregate sensor batch stats and ACID-MERGE into gold/device_latest_state."""
    latest_struct = F.max(
        F.struct(
            F.col("event_time").alias("t"),
            F.col("kafka_offset").alias("off"),
            F.col("temperature").alias("temp"),
            F.col("humidity").alias("hum"),
            F.col("vibration").alias("vib"),
            F.col("temperature_alert").alias("ta"),
            F.col("vibration_alert").alias("va"),
        )
    )

    updates_df = (
        cleaned_df.groupBy("device_id")
        .agg(
            F.count("*").cast("long").alias("total_records"),
            F.sum("temperature").cast("double").alias("sum_temperature"),
            F.sum("humidity").cast("double").alias("sum_humidity"),
            F.sum("vibration").cast("double").alias("sum_vibration"),
            F.min("temperature").cast("double").alias("min_temperature"),
            F.max("temperature").cast("double").alias("max_temperature"),
            F.min("humidity").cast("double").alias("min_humidity"),
            F.max("humidity").cast("double").alias("max_humidity"),
            F.max("vibration").cast("double").alias("max_vibration"),
            F.sum(F.when(F.col("temperature_alert"), 1).otherwise(0))
            .cast("long")
            .alias("temperature_alert_records"),
            F.sum(F.when(F.col("vibration_alert"), 1).otherwise(0))
            .cast("long")
            .alias("vibration_alert_records"),
            F.max("event_time").alias("last_seen"),
            latest_struct.alias("_latest"),
        )
        .select(
            "device_id",
            "total_records",
            "sum_temperature",
            "sum_humidity",
            "sum_vibration",
            (F.col("sum_temperature") / F.col("total_records")).alias("avg_temperature"),
            (F.col("sum_humidity") / F.col("total_records")).alias("avg_humidity"),
            (F.col("sum_vibration") / F.col("total_records")).alias("avg_vibration"),
            "min_temperature",
            "max_temperature",
            "min_humidity",
            "max_humidity",
            "max_vibration",
            F.col("_latest.temp").alias("latest_temperature"),
            F.col("_latest.hum").alias("latest_humidity"),
            F.col("_latest.vib").alias("latest_vibration"),
            F.col("_latest.t").alias("latest_reading_time"),
            "temperature_alert_records",
            "vibration_alert_records",
            F.col("_latest.ta").alias("temperature_alert"),
            F.col("_latest.va").alias("vibration_alert"),
            "last_seen",
            F.current_timestamp().alias("updated_at"),
        )
    )

    if 0 < valid_records <= 5000:
        updates_df = updates_df.coalesce(1)

    if not _is_known_delta_table(spark, target_path):
        updates_df.write.format("delta").mode("overwrite").save(target_path)
        _mark_known_delta_table(target_path)
        return

    def _merge():
        (
            DeltaTable.forPath(spark, target_path)
            .alias("tgt")
            .merge(updates_df.alias("src"), "tgt.device_id = src.device_id")
            .whenMatchedUpdate(
                set={
                    "total_records": "tgt.total_records + src.total_records",
                    "sum_temperature": "tgt.sum_temperature + src.sum_temperature",
                    "sum_humidity": "tgt.sum_humidity + src.sum_humidity",
                    "sum_vibration": "tgt.sum_vibration + src.sum_vibration",
                    "avg_temperature": "(tgt.sum_temperature + src.sum_temperature) / (tgt.total_records + src.total_records)",
                    "avg_humidity": "(tgt.sum_humidity + src.sum_humidity) / (tgt.total_records + src.total_records)",
                    "avg_vibration": "(tgt.sum_vibration + src.sum_vibration) / (tgt.total_records + src.total_records)",
                    "min_temperature": "least(tgt.min_temperature, src.min_temperature)",
                    "max_temperature": "greatest(tgt.max_temperature, src.max_temperature)",
                    "min_humidity": "least(tgt.min_humidity, src.min_humidity)",
                    "max_humidity": "greatest(tgt.max_humidity, src.max_humidity)",
                    "max_vibration": "greatest(tgt.max_vibration, src.max_vibration)",
                    "latest_temperature": "CASE WHEN src.latest_reading_time >= tgt.latest_reading_time THEN src.latest_temperature ELSE tgt.latest_temperature END",
                    "latest_humidity": "CASE WHEN src.latest_reading_time >= tgt.latest_reading_time THEN src.latest_humidity ELSE tgt.latest_humidity END",
                    "latest_vibration": "CASE WHEN src.latest_reading_time >= tgt.latest_reading_time THEN src.latest_vibration ELSE tgt.latest_vibration END",
                    "latest_reading_time": "greatest(tgt.latest_reading_time, src.latest_reading_time)",
                    "temperature_alert_records": "tgt.temperature_alert_records + src.temperature_alert_records",
                    "vibration_alert_records": "tgt.vibration_alert_records + src.vibration_alert_records",
                    "temperature_alert": "CASE WHEN src.latest_reading_time >= tgt.latest_reading_time THEN src.temperature_alert ELSE tgt.temperature_alert END",
                    "vibration_alert": "CASE WHEN src.latest_reading_time >= tgt.latest_reading_time THEN src.vibration_alert ELSE tgt.vibration_alert END",
                    "last_seen": "greatest(tgt.last_seen, src.last_seen)",
                    "updated_at": "src.updated_at",
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    execute_with_delta_retry("gold_device_latest_state", _merge)


def upsert_device_metrics_1m(
    spark,
    cleaned_df,
    target_path,
    valid_records=0,
    min_win_utc=None,
    max_win_utc=None,
):
    """Aggregate 1-minute tumbling windows and ACID-MERGE into gold/device_metrics_1m."""
    updates_df = (
        cleaned_df.groupBy(F.window("event_time", "1 minute").alias("_w"), F.col("device_id"))
        .agg(
            F.count("*").cast("long").alias("records"),
            F.sum("temperature").cast("double").alias("sum_temperature"),
            F.sum("humidity").cast("double").alias("sum_humidity"),
            F.sum("vibration").cast("double").alias("sum_vibration"),
            F.min("temperature").cast("double").alias("min_temperature"),
            F.max("temperature").cast("double").alias("max_temperature"),
            F.max("vibration").cast("double").alias("max_vibration"),
            F.sum(F.when(F.col("is_anomaly"), 1).otherwise(0))
            .cast("long")
            .alias("anomaly_count"),
        )
        .select(
            F.to_date(F.col("_w.start")).alias("metric_date"),
            F.col("_w.start").alias("window_start"),
            F.col("_w.end").alias("window_end"),
            "device_id",
            "records",
            "sum_temperature",
            "sum_humidity",
            "sum_vibration",
            (F.col("sum_temperature") / F.col("records")).alias("avg_temperature"),
            "min_temperature",
            "max_temperature",
            (F.col("sum_humidity") / F.col("records")).alias("avg_humidity"),
            (F.col("sum_vibration") / F.col("records")).alias("avg_vibration"),
            "max_vibration",
            "anomaly_count",
        )
    )

    if 0 < valid_records <= 5000:
        updates_df = updates_df.coalesce(1)

    if not _is_known_delta_table(spark, target_path):
        updates_df.write.format("delta").mode("overwrite").partitionBy("metric_date").save(
            target_path
        )
        _mark_known_delta_table(target_path)
        return

    if min_win_utc and max_win_utc:
        merge_condition = (
            f"tgt.metric_date >= DATE '{min_win_utc[:10]}' "
            f"AND tgt.metric_date <= DATE '{max_win_utc[:10]}' "
            f"AND tgt.window_start >= TIMESTAMP '{min_win_utc}' "
            f"AND tgt.window_start <= TIMESTAMP '{max_win_utc}' "
            "AND tgt.metric_date = src.metric_date "
            "AND tgt.window_start = src.window_start "
            "AND tgt.device_id = src.device_id"
        )
    else:
        merge_condition = (
            "tgt.metric_date = src.metric_date "
            "AND tgt.window_start = src.window_start "
            "AND tgt.device_id = src.device_id"
        )

    def _merge():
        (
            DeltaTable.forPath(spark, target_path)
            .alias("tgt")
            .merge(
                updates_df.alias("src"),
                merge_condition,
            )
            .whenMatchedUpdate(
                set={
                    "records": "tgt.records + src.records",
                    "sum_temperature": "tgt.sum_temperature + src.sum_temperature",
                    "sum_humidity": "tgt.sum_humidity + src.sum_humidity",
                    "sum_vibration": "tgt.sum_vibration + src.sum_vibration",
                    "avg_temperature": "(tgt.sum_temperature + src.sum_temperature) / (tgt.records + src.records)",
                    "min_temperature": "least(tgt.min_temperature, src.min_temperature)",
                    "max_temperature": "greatest(tgt.max_temperature, src.max_temperature)",
                    "avg_humidity": "(tgt.sum_humidity + src.sum_humidity) / (tgt.records + src.records)",
                    "avg_vibration": "(tgt.sum_vibration + src.sum_vibration) / (tgt.records + src.records)",
                    "max_vibration": "greatest(tgt.max_vibration, src.max_vibration)",
                    "anomaly_count": "tgt.anomaly_count + src.anomaly_count",
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    execute_with_delta_retry("gold_device_metrics_1m", _merge)


def append_pipeline_kpi(spark, target_path, batch_id, batch_start, raw_records_batch, stats):
    """Record one KPI row per micro-batch into gold/pipeline_kpi."""
    recorded_at = datetime.now(timezone.utc)
    batch_duration_sec = max(0.001, round(time.monotonic() - batch_start, 3))

    valid_records = int(stats["valid_records_batch"] or 0)
    quarantine_records = max(0, int(raw_records_batch) - valid_records)
    anomaly_records = int(stats["anomaly_records_batch"] or 0)
    temp_alert_records = int(stats["temperature_alert_records_batch"] or 0)
    vib_alert_records = int(stats["vibration_alert_records_batch"] or 0)
    active_devices = int(stats["active_devices_batch"] or 0)

    max_event_time = stats["max_event_time"]
    if max_event_time is not None:
        if max_event_time.tzinfo is None:
            max_event_time = max_event_time.replace(tzinfo=timezone.utc)
        freshness_lag = max(0.0, round((recorded_at - max_event_time).total_seconds(), 3))
    else:
        freshness_lag = None

    row = (
        int(batch_id),
        recorded_at,
        float(batch_duration_sec),
        int(PROCESS_INTERVAL),
        bool(batch_duration_sec < PROCESS_INTERVAL),
        int(raw_records_batch),
        valid_records,
        quarantine_records,
        anomaly_records,
        temp_alert_records,
        vib_alert_records,
        round(valid_records / batch_duration_sec, 3),
        round(raw_records_batch / batch_duration_sec, 3),
        round((valid_records * 100.0) / raw_records_batch, 3) if raw_records_batch > 0 else 0.0,
        max_event_time,
        freshness_lag,
        active_devices,
        float(TEMPERATURE_ALERT_THRESHOLD),
        float(VIBRATION_ALERT_THRESHOLD),
    )

    kpi_df = spark.createDataFrame([row], schema=PIPELINE_KPI_SCHEMA)
    write_delta_append(kpi_df, target_path, num_files=1)
    return batch_duration_sec, valid_records, quarantine_records, anomaly_records


def process_micro_batch(batch_df, batch_id, spark, paths):
    """Single-pass Medallion processor: Bronze -> Silver -> Gold Delta tables."""
    batch_start = time.monotonic()

    raw_stage_df = (
        batch_df.select(
            F.col("topic").cast("string").alias("kafka_topic"),
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("long").alias("kafka_offset"),
            F.col("timestamp").cast("timestamp").alias("kafka_timestamp"),
            F.to_date(F.col("timestamp")).alias("ingest_date"),
            F.col("value").cast("string").alias("raw_payload"),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    cleaned_df = None

    try:
        raw_records_batch = raw_stage_df.count()
        if raw_records_batch == 0:
            return

        # 1. Silver split & cache before parallel writes so every writer hits warm memory
        cleaned_raw_df, quarantine_df = split_silver_records(raw_stage_df)
        cleaned_df = cleaned_raw_df.persist(StorageLevel.MEMORY_AND_DISK)

        stats = cleaned_df.agg(
            F.count("*").alias("valid_records_batch"),
            F.sum(F.when(F.col("is_anomaly"), 1).otherwise(0)).alias("anomaly_records_batch"),
            F.sum(F.when(F.col("temperature_alert"), 1).otherwise(0)).alias(
                "temperature_alert_records_batch"
            ),
            F.sum(F.when(F.col("vibration_alert"), 1).otherwise(0)).alias(
                "vibration_alert_records_batch"
            ),
            F.countDistinct("device_id").alias("active_devices_batch"),
            F.date_format(F.date_trunc("minute", F.min("event_time")), "yyyy-MM-dd HH:mm:ss").alias(
                "min_win_utc"
            ),
            F.date_format(F.date_trunc("minute", F.max("event_time")), "yyyy-MM-dd HH:mm:ss").alias(
                "max_win_utc"
            ),
            F.max("event_time").alias("max_event_time"),
        ).collect()[0]

        valid_records = int(stats["valid_records_batch"] or 0)
        quarantine_records = max(0, raw_records_batch - valid_records)
        anomaly_records = int(stats["anomaly_records_batch"] or 0)

        # 2. Write Bronze, Silver, and Gold tables concurrently across Fair Scheduler pools
        with ThreadPoolExecutor(max_workers=6) as executor:
            futures = [
                executor.submit(
                    write_delta_append,
                    raw_stage_df,
                    paths["bronze_raw"],
                    "ingest_date",
                    target_write_partitions(raw_records_batch),
                )
            ]

            if valid_records > 0:
                futures.append(
                    executor.submit(
                        write_delta_append,
                        cleaned_df,
                        paths["silver_cleaned"],
                        "event_date",
                        target_write_partitions(valid_records),
                    )
                )
                futures.append(
                    executor.submit(
                        upsert_device_latest_state,
                        spark,
                        cleaned_df,
                        paths["gold_device_latest_state"],
                        valid_records,
                    )
                )
                futures.append(
                    executor.submit(
                        upsert_device_metrics_1m,
                        spark,
                        cleaned_df,
                        paths["gold_device_metrics_1m"],
                        valid_records,
                        stats["min_win_utc"],
                        stats["max_win_utc"],
                    )
                )

            if anomaly_records > 0:
                anomalies_df = cleaned_df.filter(F.col("is_anomaly"))
                futures.append(
                    executor.submit(
                        write_delta_append,
                        anomalies_df,
                        paths["silver_anomalies"],
                        "event_date",
                        target_write_partitions(anomaly_records),
                    )
                )

            if quarantine_records > 0:
                futures.append(
                    executor.submit(
                        write_delta_append,
                        quarantine_df,
                        paths["silver_quarantine"],
                        "ingest_date",
                        target_write_partitions(quarantine_records),
                    )
                )

            for future in futures:
                future.result()

        # 3. Record end-to-end batch KPI after all Medallion writes finish
        duration, valid_cnt, quar_cnt, anom_cnt = append_pipeline_kpi(
            spark,
            paths["gold_pipeline_kpi"],
            batch_id,
            batch_start,
            raw_records_batch,
            stats,
        )

        log(
            f"batch={batch_id} raw={raw_records_batch} valid={valid_cnt} "
            f"quarantine={quar_cnt} anomalies={anom_cnt} duration={duration:.3f}s"
        )
    finally:
        if cleaned_df is not None:
            cleaned_df.unpersist()
        raw_stage_df.unpersist()


def main():
    base_path, checkpoint_base = resolve_lakehouse_paths()
    paths = table_paths(base_path)
    spark = build_spark_session("IoTStreamingLakehouseMedallion", base_path)

    log(
        f"Starting Structured Streaming: kafka={KAFKA_BOOTSTRAP} topic={KAFKA_TOPIC} "
        f"interval={PROCESS_INTERVAL}s maxOffsetsPerTrigger={MAX_OFFSETS_PER_TRIGGER} "
        f"lakehouse={base_path}"
    )

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )

    query = (
        kafka_stream.writeStream.queryName("iot_medallion_pipeline")
        .foreachBatch(lambda df, bid: process_micro_batch(df, bid, spark, paths))
        .option("checkpointLocation", f"{checkpoint_base}/iot_medallion_pipeline")
        .trigger(processingTime=f"{PROCESS_INTERVAL} seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
