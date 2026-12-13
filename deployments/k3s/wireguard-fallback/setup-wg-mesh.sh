#!/usr/bin/env bash
set -euo pipefail

# Fallback WireGuard installer if Entra ID blocks cross-tenant VNet Peering.
# Run on each VM to install WireGuard and generate a keypair.
# After collecting public keys from all VMs, place /etc/wireguard/wg0.conf
# (based on wg0.conf.example) and run: sudo systemctl enable --now wg-quick@wg0

apt-get update -y
apt-get install -y wireguard wireguard-tools

mkdir -p /etc/wireguard
chmod 700 /etc/wireguard

if [[ ! -f /etc/wireguard/private.key ]]; then
  wg genkey | tee /etc/wireguard/private.key | wg pubkey > /etc/wireguard/public.key
  chmod 600 /etc/wireguard/private.key
fi

echo "============================================================"
echo "Host       : $(hostname)"
echo "Public Key : $(cat /etc/wireguard/public.key)"
echo "Next step  : Create /etc/wireguard/wg0.conf and run:"
echo "             sudo systemctl enable --now wg-quick@wg0"
echo "============================================================"
