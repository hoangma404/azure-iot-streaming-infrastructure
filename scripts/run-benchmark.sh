#!/usr/bin/env bash
set -euo pipefail

# Stepped IoT Streaming Benchmark Runner (50 -> 5k -> 15k -> 25k -> 40k msg/s)
# Designed to run directly on vm-loadgen (Ubuntu) or locally on macOS/Linux.
#
# Examples:
#   # Run all 5 tiers against K3s cluster from vm-loadgen:
#   bash scripts/run-benchmark.sh \
#     --mqtt-host 10.10.1.4 --mqtt-port 1883 \
#     --kafka-bootstrap 10.10.1.4:30094 --duration 60
#
#   # Run only the 15k msg/s tier (e.g. for vm-kafka-2 failover test):
#   bash scripts/run-benchmark.sh --tier 15k --duration 180 \
#     --mqtt-host 10.10.1.4 --mqtt-port 1883

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
GENERATOR_PY="${REPO_ROOT}/services/generator/data_generator.py"

MQTT_HOST="${MQTT_HOST:-localhost}"
MQTT_PORT="${MQTT_PORT:-1883}"
MQTT_TOPIC="${MQTT_TOPIC:-iot/sensors/data}"
MQTT_QOS="${MQTT_QOS:-0}"
MQTT_USERNAME="${MQTT_USERNAME:-}"
MQTT_PASSWORD="${MQTT_PASSWORD:-}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-iot-sensor-data}"

DURATION="${DURATION:-60}"
COOLDOWN="${COOLDOWN:-15}"
TIER="${TIER:-all}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
OUT_DIR="${OUT_DIR:-${REPO_ROOT}/benchmark-results/$(date -u +%Y%m%dT%H%M%SZ)}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mqtt-host)       MQTT_HOST="$2"; shift 2 ;;
    --mqtt-port)       MQTT_PORT="$2"; shift 2 ;;
    --mqtt-topic)      MQTT_TOPIC="$2"; shift 2 ;;
    --mqtt-qos)        MQTT_QOS="$2"; shift 2 ;;
    --kafka-bootstrap) KAFKA_BOOTSTRAP="$2"; shift 2 ;;
    --kafka-topic)     KAFKA_TOPIC="$2"; shift 2 ;;
    --duration)        DURATION="$2"; shift 2 ;;
    --cooldown)        COOLDOWN="$2"; shift 2 ;;
    --tier)            TIER="$2"; shift 2 ;;
    --python)          PYTHON_BIN="$2"; shift 2 ;;
    --out-dir)         OUT_DIR="$2"; shift 2 ;;
    -h|--help)
      sed -n '3,16p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

if [[ ! -f "${GENERATOR_PY}" ]]; then
  echo "Error: Generator script not found at ${GENERATOR_PY}" >&2
  exit 1
fi

mkdir -p "${OUT_DIR}"
CSV_FILE="${OUT_DIR}/summary.csv"
MD_FILE="${OUT_DIR}/summary.md"

echo "tier,mode,target_rate,workers,sensors,duration_sec,avg_rate,total_sent,anomalies,corrupt,errors" > "${CSV_FILE}"
{
  echo "# IoT Streaming Benchmark Results"
  echo ""
  echo "- Run UTC: \`$(date -u +%Y-%m-%dT%H:%M:%SZ)\`"
  echo "- MQTT Target: \`${MQTT_HOST}:${MQTT_PORT}\` (topic \`${MQTT_TOPIC}\`, qos=${MQTT_QOS})"
  echo "- Kafka Direct Target: \`${KAFKA_BOOTSTRAP}\` (topic \`${KAFKA_TOPIC}\`)"
  echo "- Duration per tier: \`${DURATION}s\`, Cooldown: \`${COOLDOWN}s\`"
  echo ""
  echo "| Tier | Mode | Target (msg/s) | Workers | Sensors | Avg Rate (msg/s) | Total Sent | Anomalies | Corrupt | Errors |"
  echo "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"
} > "${MD_FILE}"

# Format: "tier_name|mode|rate|workers|sensors"
ALL_TIERS=(
  "50|mqtt|50|1|100"
  "5k|mqtt|5000|2|1000"
  "15k|mqtt|15000|4|1000"
  "25k|mqtt|25000|4|1000"
  "40k|kafka|40000|4|1000"
)

SELECTED=()
for entry in "${ALL_TIERS[@]}"; do
  name="${entry%%|*}"
  if [[ "${TIER}" == "all" || "${TIER}" == "${name}" ]]; then
    SELECTED+=("${entry}")
  fi
done

if [[ ${#SELECTED[@]} -eq 0 ]]; then
  echo "Error: Unknown --tier '${TIER}'. Expected: all, 50, 5k, 15k, 25k, 40k" >&2
  exit 1
fi

export MQTT_HOST MQTT_PORT MQTT_TOPIC MQTT_QOS MQTT_USERNAME MQTT_PASSWORD
export KAFKA_BOOTSTRAP KAFKA_TOPIC

echo "=== Starting IoT Stepped Benchmark (${#SELECTED[@]} tier(s)) ==="
echo "Output directory: ${OUT_DIR}"

count=0
for entry in "${SELECTED[@]}"; do
  IFS='|' read -r name mode rate workers sensors <<< "${entry}"
  count=$((count + 1))
  log_file="${OUT_DIR}/tier_${name}_${mode}.log"

  echo ""
  echo ">>> [${count}/${#SELECTED[@]}] Tier '${name}' | mode=${mode} | target=${rate} msg/s | workers=${workers} | sensors=${sensors} | duration=${DURATION}s"

  "${PYTHON_BIN}" -u "${GENERATOR_PY}" \
    --mode "${mode}" \
    --rate "${rate}" \
    --workers "${workers}" \
    --sensors "${sensors}" \
    --duration "${DURATION}" \
    2>&1 | tee "${log_file}"

  finish_line="$(grep '\[GEN\] Finished' "${log_file}" | tail -n 1 || true)"
  avg_rate="$(echo "${finish_line}" | sed -nE 's/.*avg_rate=([0-9,\.]+).*/\1/p' | tr -d ',')"
  total_sent="$(echo "${finish_line}" | sed -nE 's/.*total=([0-9,]+).*/\1/p' | tr -d ',')"
  anomalies="$(echo "${finish_line}" | sed -nE 's/.*anomalies=([0-9,]+).*/\1/p' | tr -d ',')"
  corrupt="$(echo "${finish_line}" | sed -nE 's/.*corrupt=([0-9,]+).*/\1/p' | tr -d ',')"
  errors="$(echo "${finish_line}" | sed -nE 's/.*errors=([0-9,]+).*/\1/p' | tr -d ',')"

  avg_rate="${avg_rate:-0}"
  total_sent="${total_sent:-0}"
  anomalies="${anomalies:-0}"
  corrupt="${corrupt:-0}"
  errors="${errors:-0}"

  echo "${name},${mode},${rate},${workers},${sensors},${DURATION},${avg_rate},${total_sent},${anomalies},${corrupt},${errors}" >> "${CSV_FILE}"
  echo "| ${name} | ${mode} | ${rate} | ${workers} | ${sensors} | ${avg_rate} | ${total_sent} | ${anomalies} | ${corrupt} | ${errors} |" >> "${MD_FILE}"

  if [[ ${count} -lt ${#SELECTED[@]} && ${COOLDOWN} -gt 0 ]]; then
    echo "--- Cooldown ${COOLDOWN}s before next tier ---"
    sleep "${COOLDOWN}"
  fi
done

echo ""
echo "=== Benchmark Complete ==="
cat "${MD_FILE}"
echo ""
echo "Saved CSV: ${CSV_FILE}"
echo "Saved MD : ${MD_FILE}"
