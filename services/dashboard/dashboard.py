import logging
import re
import sys

import pandas as pd
import plotly.express as px
import streamlit as st
from streamlit_autorefresh import st_autorefresh

import common

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
    force=True,
)
logger = logging.getLogger(__name__)

st.set_page_config(page_title="IoT Streaming & Data Lake", page_icon="📡", layout="wide")
st.title("🌡️ HỆ THỐNG GIÁM SÁT DỮ LIỆU IOT")

with st.sidebar:
    st.header("⚙️ Cài đặt")
    auto = st.toggle("Tự động làm mới", value=True)
    refresh_sec = st.slider("Chu kỳ làm mới (giây)", 5, 60, 10, disabled=not auto)
    top_n = st.slider("Top-N thiết bị hiển thị", 10, 50, 30)
    kpi_batches = st.slider("Số batch KPI gần nhất", 30, 720, 180, help="1 batch ≈ 10 giây")
    st.caption("Thời gian hiển thị theo giờ Việt Nam (UTC+7).")
if auto:
    st_autorefresh(interval=refresh_sec * 1000, key="dashboard_refresh")


def safe_msg(exc):
    msg = re.sub(r"https?://[^\s\"']+", "[URL]", str(exc))
    return re.sub(r"(?i)(secret|sig|token|password|key)=([^&;\s]+)", r"\1=[REDACTED]", msg)


@st.cache_data(ttl=5, show_spinner=False)
def cached_latest(version=None):
    return common.load_latest_state(version)


@st.cache_data(ttl=5, show_spinner=False)
def cached_kpi(n):
    return common.load_pipeline_kpi(n)


@st.cache_data(ttl=15, show_spinner=False)
def cached_1m(minutes):
    return common.load_metrics_1m(minutes)


@st.cache_data(ttl=10, show_spinner=False)
def cached_history(name):
    return common.table_history(name)


def fmt(v, f, waiting="Đang chờ Spark"):
    return waiting if v is None or pd.isna(v) else f.format(v)


tab_live, tab_trend, tab_tt = st.tabs(
    ["📡 Giám sát realtime", "📈 Xu hướng theo phút", "⏳ Lakehouse Time Travel"]
)

# =============== TAB 1: REALTIME ===============
with tab_live:
    try:
        kpi = cached_kpi(kpi_batches)
        latest = cached_latest()
    except Exception as exc:
        logger.warning("read_gold_failed %s: %s", type(exc).__name__, safe_msg(exc))
        st.info("Đang chờ bảng Gold từ Spark (hoặc chưa kết nối được Lakehouse).")
        st.caption(f"Chi tiết: {safe_msg(exc)}")
        st.stop()

    if kpi.empty or latest.empty:
        st.info("Bảng Gold đang trống. Vui lòng đợi Spark hoàn tất batch đầu tiên.")
        st.stop()

    last = kpi.iloc[-1]
    interval = last.get("process_interval_sec", 10)
    dur = last.get("batch_duration_sec")

    st.subheader("⚡ Hiệu năng Pipeline & Độ trễ (System Telemetry)")
    p1, p2, p3, p4, p5 = st.columns(5)
    p1.metric("⏱️ Thời gian batch", fmt(dur, "{:.2f} s"), delta=f"Mục tiêu < {interval}s", delta_color="off")
    p2.metric("🚀 Throughput xử lý", fmt(last.get("throughput_records_per_sec"), "{:,.0f} rec/s"))
    p3.metric("📥 Ingest từ Kafka", fmt(last.get("ingest_throughput_msg_per_sec"), "{:,.0f} msg/s"))
    p4.metric("🛰️ Độ trễ dữ liệu", fmt(last.get("data_freshness_lag_sec"), "{:.2f} s"))
    p5.metric(
        "🛡️ Chất lượng dữ liệu",
        fmt(last.get("data_quality_percent"), "{:.2f}% sạch"),
        delta=f"{int(last.get('quarantine_records_batch', 0)):,} lỗi (batch cuối)",
        delta_color="inverse",
    )

    if pd.notna(dur):
        if bool(last.get("within_processing_interval", dur < interval)):
            st.success(f"Batch #{int(last['batch_id'])} xong trong {dur:.2f}s, đạt chu kỳ {interval}s.")
        else:
            st.warning(f"Batch #{int(last['batch_id'])} mất {dur:.2f}s, vượt chu kỳ {interval}s.")

    c1, c2 = st.columns(2)
    with c1:
        tp = kpi.melt(
            id_vars="recorded_at",
            value_vars=["throughput_records_per_sec", "ingest_throughput_msg_per_sec"],
            var_name="Chỉ số", value_name="msg/s",
        ).replace({"throughput_records_per_sec": "Xử lý hợp lệ",
                   "ingest_throughput_msg_per_sec": "Ingest thô"})
        st.plotly_chart(
            px.line(tp, x="recorded_at", y="msg/s", color="Chỉ số",
                    labels={"recorded_at": "Thời gian"}, title="Throughput (msg/s)"),
            use_container_width=True,
        )
    with c2:
        fig = px.line(kpi, x="recorded_at", y="batch_duration_sec",
                      labels={"recorded_at": "Thời gian", "batch_duration_sec": "Giây"},
                      title="Spark Batch Duration (giây)")
        fig.add_hline(y=float(interval), line_dash="dash", line_color="red",
                      annotation_text=f"Chu kỳ {interval}s")
        st.plotly_chart(fig, use_container_width=True)

    st.divider()
    st.subheader("📋 Giám sát nghiệp vụ IoT")
    now_local = pd.Timestamp.now(tz="UTC").tz_convert(common.LOCAL_TZ).tz_localize(None)
    active_cut = now_local - pd.Timedelta(minutes=5)
    active = latest[latest["last_seen"] >= active_cut]
    a, b, c, d = st.columns(4)
    a.metric("Tổng bản ghi hợp lệ", f"{int(latest['total_records'].sum()):,}")
    b.metric("Thiết bị đang hoạt động (5 phút)", f"{len(active):,} / {len(latest):,}")
    c.metric("Bản ghi bất thường (batch cuối)", f"{int(last.get('anomaly_records_batch', 0)):,}")
    d.metric("Bản ghi lỗi → Quarantine (batch cuối)", f"{int(last.get('quarantine_records_batch', 0)):,}")

    st.subheader(f"🔥 Top-{top_n} thiết bị")
    l, r = st.columns(2)
    with l:
        top_t = latest.nlargest(top_n, "latest_temperature")
        st.plotly_chart(
            px.bar(top_t, x="device_id", y="latest_temperature",
                   labels={"device_id": "Cảm biến", "latest_temperature": "Nhiệt độ mới nhất (°C)"},
                   title=f"Top-{top_n} nhiệt độ cao nhất"),
            use_container_width=True,
        )
    with r:
        top_v = latest.nlargest(top_n, "latest_vibration")
        st.plotly_chart(
            px.bar(top_v, x="device_id", y="latest_vibration",
                   labels={"device_id": "Cảm biến", "latest_vibration": "Độ rung mới nhất"},
                   title=f"Top-{top_n} độ rung cao nhất"),
            use_container_width=True,
        )

    st.divider()
    st.subheader("🚨 Phân tích cảnh báo")
    temp_thr = last.get("temperature_alert_threshold", 40.0)
    vib_thr = last.get("vibration_alert_threshold", 1.0)
    alerts = active[active["temperature_alert"] | active["vibration_alert"]]
    q1, q2, q3 = st.columns(3)
    q1.metric("Thiết bị đang cảnh báo", f"{len(alerts):,}")
    q2.metric("Tỷ lệ thiết bị cảnh báo", f"{(len(alerts) / max(len(active), 1) * 100):.2f}%")
    q3.metric("Cảnh báo nhiệt / rung (batch cuối)",
              f"{int(last.get('temperature_alert_records_batch', 0)):,} / "
              f"{int(last.get('vibration_alert_records_batch', 0)):,}")
    if alerts.empty:
        st.success("Hiện không có cảm biến đang vượt ngưỡng cảnh báo.")
    else:
        st.error(f"{len(alerts):,} cảm biến đang vượt ngưỡng (hiển thị tối đa 20 thiết bị đầu).")
        for _, row in alerts.head(20).iterrows():
            why = []
            if row["temperature_alert"]:
                why.append(f"Nhiệt độ {row['latest_temperature']}°C (ngưỡng ≥ {temp_thr})")
            if row["vibration_alert"]:
                why.append(f"Độ rung {row['latest_vibration']} (ngưỡng ≥ {vib_thr})")
            st.warning(f"{row['device_id']}: " + "; ".join(why)
                       + f" — đo lúc {row['latest_reading_time']}")

    st.divider()
    st.subheader("🔎 Tra cứu thiết bị")
    kw = st.text_input("Tìm theo mã cảm biến (vd: sensor_001)", "")
    only_alert = st.checkbox("Chỉ hiện thiết bị đang cảnh báo")
    tbl = latest.copy()
    if kw:
        tbl = tbl[tbl["device_id"].str.contains(kw.strip(), case=False, na=False)]
    if only_alert:
        tbl = tbl[tbl["temperature_alert"] | tbl["vibration_alert"]]
    st.caption(f"{len(tbl):,} thiết bị")
    st.dataframe(
        tbl.rename(columns={
            "device_id": "Mã cảm biến", "total_records": "Số bản ghi",
            "avg_temperature": "Nhiệt độ TB (°C)", "avg_humidity": "Độ ẩm TB (%)",
            "avg_vibration": "Độ rung TB", "min_temperature": "Nhiệt độ min",
            "max_temperature": "Nhiệt độ max", "min_humidity": "Độ ẩm min",
            "max_humidity": "Độ ẩm max", "max_vibration": "Độ rung max",
            "latest_temperature": "Nhiệt độ mới nhất", "latest_humidity": "Độ ẩm mới nhất",
            "latest_vibration": "Độ rung mới nhất", "latest_reading_time": "Đo lúc",
            "temperature_alert_records": "Số lần cảnh báo nhiệt",
            "vibration_alert_records": "Số lần cảnh báo rung",
            "temperature_alert": "Cảnh báo nhiệt", "vibration_alert": "Cảnh báo rung",
            "last_seen": "Lần cuối nhận", "updated_at": "Cập nhật",
        }),
        use_container_width=True, hide_index=True, height=420,
    )
    st.caption(
        f"Cảnh báo: Nhiệt độ ≥ {temp_thr}°C | Độ rung ≥ {vib_thr}. "
        f"Batch cuối ghi lúc {last['recorded_at']} (giờ VN)."
    )

# =============== TAB 2: XU HƯỚNG 1 PHÚT ===============
with tab_trend:
    st.subheader("📈 Chỉ số theo cửa sổ 1 phút (gold/device_metrics_1m)")
    minutes = st.select_slider("Khoảng thời gian", options=[15, 30, 60, 120, 240], value=60,
                               format_func=lambda m: f"{m} phút gần nhất")
    try:
        m1 = cached_1m(minutes)
    except Exception as exc:
        st.info("Chưa đọc được device_metrics_1m.")
        st.caption(f"Chi tiết: {safe_msg(exc)}")
        m1 = pd.DataFrame()

    if m1.empty:
        st.info("Chưa có dữ liệu cửa sổ 1 phút trong khoảng đã chọn.")
    else:
        agg = m1.groupby("window_start").agg(
            records=("records", "sum"),
            avg_temperature=("avg_temperature", "mean"),
            avg_vibration=("avg_vibration", "mean"),
            anomalies=("anomaly_count", "sum"),
        ).reset_index()
        t1, t2 = st.columns(2)
        t1.plotly_chart(px.line(agg, x="window_start", y="records",
                                labels={"window_start": "Phút", "records": "Bản ghi"},
                                title="Tổng bản ghi mỗi phút"), use_container_width=True)
        t2.plotly_chart(px.line(agg, x="window_start", y="anomalies",
                                labels={"window_start": "Phút", "anomalies": "Bất thường"},
                                title="Số bản ghi bất thường mỗi phút"), use_container_width=True)
        t3, t4 = st.columns(2)
        t3.plotly_chart(px.line(agg, x="window_start", y="avg_temperature",
                                labels={"window_start": "Phút", "avg_temperature": "°C"},
                                title="Nhiệt độ trung bình toàn hệ thống"), use_container_width=True)
        t4.plotly_chart(px.line(agg, x="window_start", y="avg_vibration",
                                labels={"window_start": "Phút", "avg_vibration": "Độ rung"},
                                title="Độ rung trung bình toàn hệ thống"), use_container_width=True)

        st.markdown("**Xem chi tiết 1 cảm biến**")
        dev = st.selectbox("Mã cảm biến", sorted(m1["device_id"].unique()))
        one = m1[m1["device_id"] == dev].sort_values("window_start")
        st.plotly_chart(
            px.line(one, x="window_start", y=["avg_temperature", "min_temperature", "max_temperature"],
                    labels={"window_start": "Phút", "value": "°C", "variable": ""},
                    title=f"Nhiệt độ {dev} theo phút"),
            use_container_width=True,
        )

# =============== TAB 3: TIME TRAVEL ===============
with tab_tt:
    st.subheader("⏳ Lakehouse Time Travel (Delta Lake)")
    st.caption("Mỗi batch MERGE tạo 1 version mới. Chọn version để xem lại dữ liệu quá khứ.")
    name = st.selectbox("Bảng Gold", ["device_latest_state", "device_metrics_1m", "pipeline_kpi"])
    try:
        hist, cur = cached_history(name)
    except Exception as exc:
        st.info("Chưa đọc được lịch sử bảng (có thể bảng chưa được tạo).")
        st.caption(f"Chi tiết: {safe_msg(exc)}")
        st.stop()

    st.write(f"Version hiện tại: **{cur}** — hiển thị {len(hist)} version gần nhất")
    st.dataframe(hist, use_container_width=True, hide_index=True, height=220)
    versions = [int(v) for v in hist["version"].tolist()]
    ver = st.selectbox("Chọn Version", versions, index=0)

    try:
        dt = common.open_table(name, version=ver)
        cols = common._existing(dt, {
            "device_latest_state": common.LATEST_STATE_COLS,
            "device_metrics_1m": common.METRICS_1M_COLS,
            "pipeline_kpi": common.KPI_COLS,
        }[name])
        if name == "device_metrics_1m":
            st.caption("Bảng này lớn nên chỉ hiển thị 2.000 dòng đầu của version đã chọn.")
        snap = dt.to_pyarrow_table(columns=cols).to_pandas()
        total_rows = len(snap)
        snap = snap.head(2000)
    except Exception as exc:
        st.error(f"Không đọc được version {ver}: {safe_msg(exc)}")
        st.stop()

    k1, k2 = st.columns(2)
    k1.metric("Số dòng trong version", f"{total_rows:,}")
    if name == "device_latest_state" and total_rows:
        k2.metric("Tổng bản ghi tích lũy", f"{int(snap['total_records'].sum()):,}")
        cur_total = int(cached_latest()["total_records"].sum())
        st.caption(f"So với hiện tại: {cur_total:,} bản ghi (chênh {cur_total - int(snap['total_records'].sum()):+,}).")
    st.dataframe(snap, use_container_width=True, hide_index=True, height=380)