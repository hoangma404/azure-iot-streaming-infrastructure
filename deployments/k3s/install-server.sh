#!/usr/bin/env bash
set -euo pipefail

# Install K3s Server on vm-edge (Sub 1)
# Usage:
#   sudo bash install-server.sh [--node-ip 10.10.1.4] [--tls-san <EDGE_PUBLIC_IP>]

NODE_IP=""
TLS_SAN=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --node-ip) NODE_IP="$2"; shift 2 ;;
    --tls-san) TLS_SAN="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "$NODE_IP" ]]; then
  NODE_IP="$(hostname -I | awk '{print $1}')"
fi

echo "[k3s-server] Installing K3s Server on NODE_IP=${NODE_IP}"

apt-get update -y
apt-get install -y curl ca-certificates jq

EXTRA_ARGS=(
  "--disable=traefik"
  "--disable=servicelb"
  "--cluster-cidr=10.244.0.0/16"
  "--service-cidr=10.245.0.0/16"
  "--flannel-backend=vxlan"
  "--node-ip=${NODE_IP}"
  "--advertise-address=${NODE_IP}"
  "--node-label=workload=edge"
  "--write-kubeconfig-mode=644"
)

if [[ -n "$TLS_SAN" ]]; then
  EXTRA_ARGS+=("--tls-san=${TLS_SAN}")
fi

curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server ${EXTRA_ARGS[*]}" sh -

echo "[k3s-server] Waiting for K3s node to become Ready..."
for _ in $(seq 1 30); do
  if kubectl get nodes 2>/dev/null | grep -q " Ready "; then
    break
  fi
  sleep 2
done

kubectl get nodes --show-labels

TOKEN="$(cat /var/lib/rancher/k3s/server/node-token)"
echo ""
echo "============================================================"
echo "K3s Server is ready!"
echo "SERVER_IP : ${NODE_IP}"
echo "NODE_TOKEN: ${TOKEN}"
echo ""
echo "Join a Kafka node (vm-kafka-1..3):"
echo "  sudo bash install-agent.sh --role kafka --server-ip ${NODE_IP} --token '${TOKEN}'"
echo ""
echo "Join a Spark node (vm-spark-1..3):"
echo "  sudo bash install-agent.sh --role spark --server-ip ${NODE_IP} --token '${TOKEN}'"
echo "============================================================"
