#!/usr/bin/env bash
set -euo pipefail

# Join a K3s Agent node (vm-kafka-1..3 or vm-spark-1..3) to vm-edge
# Usage:
#   sudo bash install-agent.sh --role kafka|spark --server-ip <EDGE_IP> --token <K3S_TOKEN> [--node-ip <THIS_VM_IP>]

ROLE=""
SERVER_IP=""
TOKEN=""
NODE_IP=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --role)      ROLE="$2"; shift 2 ;;
    --server-ip) SERVER_IP="$2"; shift 2 ;;
    --token)     TOKEN="$2"; shift 2 ;;
    --node-ip)   NODE_IP="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [[ "$ROLE" != "kafka" && "$ROLE" != "spark" ]]; then
  echo "Error: --role must be 'kafka' or 'spark'" >&2
  exit 1
fi
if [[ -z "$SERVER_IP" || -z "$TOKEN" ]]; then
  echo "Error: --server-ip and --token are required" >&2
  exit 1
fi
if [[ -z "$NODE_IP" ]]; then
  NODE_IP="$(hostname -I | awk '{print $1}')"
fi

apt-get update -y
apt-get install -y curl ca-certificates

# Format and mount 64GB Azure Data Disk (LUN 0) for Kafka brokers
if [[ "$ROLE" == "kafka" ]]; then
  apt-get install -y xfsprogs
  DATA_DEV="/dev/disk/azure/scsi1/lun0"
  MOUNT_DIR="/mnt/kafka-data"

  if [[ ! -b "$DATA_DEV" ]]; then
    echo "Error: Expected Azure Data Disk at ${DATA_DEV} not found." >&2
    exit 1
  fi

  mkdir -p "$MOUNT_DIR"
  if ! blkid "$DATA_DEV" >/dev/null 2>&1; then
    echo "[k3s-agent] Formatting ${DATA_DEV} with XFS..."
    mkfs.xfs -f "$DATA_DEV"
  fi

  UUID="$(blkid -s UUID -o value "$DATA_DEV")"
  if ! grep -q "$UUID" /etc/fstab; then
    echo "UUID=${UUID} ${MOUNT_DIR} xfs defaults,noatime,nodiratime,nofail 0 2" >> /etc/fstab
  fi

  mount -a
  chmod 0777 "$MOUNT_DIR"
  echo "[k3s-agent] Mounted ${DATA_DEV} at ${MOUNT_DIR}"
  df -h "$MOUNT_DIR"
fi

echo "[k3s-agent] Joining K3s cluster at https://${SERVER_IP}:6443 as role=${ROLE}, node-ip=${NODE_IP}"

curl -sfL https://get.k3s.io | \
  K3S_URL="https://${SERVER_IP}:6443" \
  K3S_TOKEN="${TOKEN}" \
  INSTALL_K3S_EXEC="agent --node-ip=${NODE_IP} --node-label=workload=${ROLE} --node-taint=workload=${ROLE}:NoSchedule" \
  sh -

echo "[k3s-agent] K3s agent installed and joined successfully."
