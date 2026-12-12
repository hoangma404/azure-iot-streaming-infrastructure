variable "subscription_id" {
  description = "Azure Subscription ID for Sub 1 (Lân)"
  type        = string
}

variable "location" {
  description = "Common Azure region across all 4 subscriptions (prefer malaysiawest, fallback eastasia)"
  type        = string
  default     = "malaysiawest"
}

variable "resource_group_name" {
  type    = string
  default = "rg-iot-sub1-edge"
}

variable "edge_vm_size" {
  type    = string
  default = "Standard_D2as_v5"
}

variable "loadgen_vm_size" {
  type    = string
  default = "Standard_B2as_v2"
}

variable "ssh_public_key_path" {
  description = "Path to SSH public key file"
  type        = string
  default     = "../../legacy/vm-admin.pub"
}

variable "allowed_client_cidrs" {
  description = "List of team public IPv4 CIDRs (/32) allowed to reach vm-edge"
  type        = list(string)
}

variable "storage_account_name" {
  description = "Globally unique ADLS Gen2 storage account name (3-24 lowercase alphanumeric)"
  type        = string
}

variable "enable_wireguard_port" {
  description = "Set true if using WireGuard mesh fallback instead of VNet Peering"
  type        = bool
  default     = false
}
