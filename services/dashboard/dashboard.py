import json
import logging
import os
import re

import pandas as pd
import plotly.express as px
import streamlit as st
from common import blob_service_client
from streamlit_autorefresh import st_autorefresh

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=__import__("sys").stdout,
    force=True,
)

logger = logging.getLogger(__name__)

st.set_page_config(page_title="IoT Streaming & Data Lake", page_icon="📡", layout="wide")
st.title("🌡️ HỆ THỐNG GIÁM SÁT DỮ LIỆU IOT")
st_autorefresh(interval=5000, key="dashboard_refresh")


def safe_exception_message(exc):
    message = str(exc)
    for name in ("AZURE_STORAGE_ACCOUNT_URL", "AZURE_STORAGE_CONNECTION_STRING"):
        secret = os.getenv(name, "")
        if secret:
            message = message.replace(secret, "[REDACTED]")
    message = re.sub(r"https?://[^\s\"']+", "[REDACTED_URL]", message)
    return re.sub(
        r"(?i)(accountkey|sharedaccesssignature|sig|token|password)=([^&;\s]+)",
        r"\1=[REDACTED]",
        message,
    )


@st.cache_resource
def get_blob_service():
    return blob_service_client()


def read_summary():
    try:
        account_url = os.getenv("AZURE_STORAGE_ACCOUNT_URL", "").strip()
        logger.debug(
            "[dashboard-diagnostic] before get_blob_service "
            "account_url_present=%s account_url_length=%d source=%s",
            bool(account_url),
            len(account_url),
            blob_service_client.__code__.co_filename,
        )
        service = get_blob_service()
        container_name = os.getenv("PROCESSED_CONTAINER", "iot-processed")
        blob = service.get_blob_client(container=container_name, blob="latest/summary.json")
        summary = json.loads(blob.download_blob().readall().decode("utf-8"))

        logger.info(
            "[dashboard-diagnostic] blob_read_success "
            "container=%s blob=%s generated_at=%s device_count=%d "
            "total_valid_records=%s metrics_count=%d",
            container_name,
            "latest/summary.json",
            summary.get("generated_at"),
            len(summary.get("devices", [])),
            summary.get("total_valid_records"),
            len(summary.get("metrics") or {}),
        )

        return summary
    except Exception as exc:
        logger.warning(
            "[dashboard-diagnostic] exception_type=%s exception_message=%s",
            type(exc).__name__,
            safe_exception_message(exc),
        )
        st.warning(
            "Chưa đọc được dữ liệu từ Azure Blob Storage: "
            f"{safe_exception_message(exc)}"
        )
        return None


def metric_value(metrics, key, formatter, waiting="Đang chờ Spark"):
    """Do not display fake zeros when Spark has not published the metric yet."""
    value = metrics.get(key)
    if value is None:
        return waiting
    return formatter(value)


data = read_summary()
if not data:
    st.info("Đang chờ dữ liệu từ hệ thống. Vui lòng kiểm tra các dịch vụ và đợi khoảng 15–30 giây.")
    st.stop()

devices = data.get("devices", [])
metrics = data.get("metrics") or {}
df = pd.DataFrame(devices)
df = df.drop(
    columns=["sum_temperature", "sum_humidity", "sum_vibration"],
    errors="ignore"
)

# --- System telemetry first, matching the teammate's dashboard layout ---
st.subheader("⚡ Hiệu năng Pipeline & Độ trễ (System Telemetry)")
p1, p2, p3, p4 = st.columns(4)

duration = metrics.get("batch_duration_sec")
interval = metrics.get("process_interval_sec", 15)
freshness = metrics.get("data_freshness_lag_sec")

p1.metric(
    "⏱️ Chu kỳ Spark",
    f"{duration:.3f} s" if isinstance(duration, (int, float)) else "Đang chờ Spark",
    delta=f"Mục tiêu < {interval}s" if isinstance(duration, (int, float)) else "Chưa có batch hoàn tất",
    delta_color="normal",
)
p2.metric(
    "🚀 Tốc độ xử lý",
    metric_value(metrics, "throughput_records_per_sec", lambda x: f"{x:,.1f} rec/s"),
)
p3.metric(
    "🛰️ Độ trễ dữ liệu",
    f"{freshness:.2f} s" if isinstance(freshness, (int, float)) else "Đang chờ Spark",
)
quality = metrics.get("data_quality_percent")
p4.metric(
    "🛡️ Chất lượng dữ liệu",
    f"{quality:.1f}% sạch" if isinstance(quality, (int, float)) else "Đang chờ Spark",
    delta=(
        f"{metrics.get('dropped_records', 0):,} lỗi bị lọc"
        if isinstance(quality, (int, float)) else None
    ),
    delta_color="inverse",
)

if isinstance(duration, (int, float)):
    if metrics.get("within_processing_interval", duration < interval):
        st.success(
            f"Batch Spark hoàn thành trong {duration:.3f}s, "
            f"đạt mục tiêu chu kỳ {interval}s."
        )
    else:
        st.warning(
            f"Batch Spark mất {duration:.3f}s, vượt chu kỳ {interval}s. "
            "Cần tối ưu đọc dữ liệu hoặc tăng tài nguyên xử lý."
        )
else:
    st.info(
        "Chưa có metrics từ Spark. Các chỉ số sẽ xuất hiện sau khi Spark hoàn tất "
        "một batch và ghi latest/summary.json lên Azure."
    )



st.divider()

# --- IoT business monitoring ---
st.subheader("📋 Giám sát nghiệp vụ IoT")
a, b, c, d = st.columns(4)
a.metric("Tổng bản ghi hợp lệ", f"{data.get('total_valid_records', 0):,}")
b.metric(
    "Số thiết bị cảm biến đang hoạt động",
    metric_value(metrics, "active_devices", lambda x: f"{x:,}"),
)
c.metric(
    "Số tệp dữ liệu thô",
    f"{metrics.get('raw_objects_read', data.get('raw_objects_read', 0)):,}",
)
d.metric("Dung lượng raw đã đọc", f"{metrics.get('raw_size_kb', 0):,.2f} KB")

if df.empty:
    st.warning("Chưa có bản ghi dữ liệu hợp lệ.")
    st.stop()

st.divider()
st.subheader("📊 Thống kê dữ liệu theo thiết bị")
display_df = df.rename(columns={
    "device_id": "Mã cảm biến",
    "records": "Số bản ghi",
    "avg_temperature": "Nhiệt độ TB (°C)",
    "avg_humidity": "Độ ẩm TB (%)",
    "avg_vibration": "Độ rung TB",
    "min_temperature": "Nhiệt độ thấp nhất (°C)",
    "max_temperature": "Nhiệt độ cao nhất (°C)",
    "min_humidity": "Độ ẩm thấp nhất (%)",
    "max_humidity": "Độ ẩm cao nhất (%)",
    "max_vibration": "Độ rung cao nhất",
    "latest_temperature": "Nhiệt độ lần đo mới nhất (°C)",
    "latest_humidity": "Độ ẩm lần đo mới nhất (%)",
    "latest_vibration": "Độ rung lần đo mới nhất",
    "latest_reading_time": "Thời điểm đo mới nhất",
    "temperature_alert_records": "Số lần cảnh báo nhiệt độ",
    "vibration_alert_records": "Số lần cảnh báo độ rung",
    "temperature_alert": "Cảnh báo nhiệt độ",
    "vibration_alert": "Cảnh báo độ rung",
    "last_seen": "Lần cuối nhận dữ liệu",
})
st.dataframe(display_df, use_container_width=True, hide_index=True)

st.subheader("📈 Biểu đồ phân tích dữ liệu")
left, right = st.columns(2)
with left:
    st.plotly_chart(
        px.bar(
            df, x="device_id", y="avg_temperature",
            labels={"device_id": "Mã cảm biến", "avg_temperature": "Nhiệt độ trung bình (°C)"},
            title="Nhiệt độ trung bình theo sensor",
        ),
        use_container_width=True,
    )
with right:
    st.plotly_chart(
        px.bar(
            df, x="device_id", y="avg_humidity",
            labels={"device_id": "Mã cảm biến", "avg_humidity": "Độ ẩm trung bình (%)"},
            title="Độ ẩm trung bình theo sensor",
        ),
        use_container_width=True,
    )

st.divider()
st.subheader("🚨 Phân tích cảnh báo")
q1, q2, q3 = st.columns(3)
q1.metric("Bản ghi bất thường", f"{metrics.get('anomaly_records', 0):,}")
q2.metric("Thiết bị có cảnh báo", f"{metrics.get('alert_devices', 0):,}")
q3.metric("Tỷ lệ thiết bị có cảnh báo", f"{metrics.get('device_alert_rate_percent', 0):.2f}%")

alerts = df[df["temperature_alert"] | df["vibration_alert"]]
if alerts.empty:
    st.success("Hiện không có cảm biến đang vượt ngưỡng cảnh báo.")
else:
    for _, row in alerts.iterrows():
        reasons = []
        if row.get("temperature_alert"):
            reasons.append(
                f"Nhiệt độ đang cảnh báo: {row.get('latest_temperature')}°C "
                f"(ngưỡng ≥ {metrics.get('temperature_alert_threshold', 40)}°C)"
            )
        if row.get("vibration_alert"):
            reasons.append(
                f"Độ rung đang cảnh báo: {row.get('latest_vibration')} "
                f"(ngưỡng ≥ {metrics.get('vibration_alert_threshold', 1.0)})"
            )
        st.error(
            f"Cảm biến {row.get('device_id')}: "
            + "; ".join(reasons)
            + f". Lần đo mới nhất: {row.get('latest_reading_time', 'N/A')}"
        )

st.caption(
    "Cảnh báo dựa trên lần đo mới nhất của cảm biến còn hoạt động. Ngưỡng: Nhiệt độ ≥ "
    f"{metrics.get('temperature_alert_threshold', 40)}°C | Độ rung ≥ "
    f"{metrics.get('vibration_alert_threshold', 1.0)}. "
    f"Dashboard tự động cập nhật mỗi 5 giây. Lần tổng hợp: {data.get('generated_at', 'N/A')}."
)
