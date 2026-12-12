variable "subscription_id" {
  description = "Azure Subscription ID for Sub 4 (Tuyền)"
  type        = string
}

variable "location" {
  description = "Common Azure region across all 4 subscriptions"
  type        = string
  default     = "malaysiawest"
}

variable "resource_group_name" {
  type    = string
  default = "rg-iot-sub4-spark"
}

variable "vm_size" {
  type    = string
  default = "Standard_D2as_v5"
}

variable "ssh_public_key_path" {
  type    = string
  default = "../../legacy/vm-admin.pub"
}

variable "enable_wireguard_port" {
  type    = bool
  default = false
}
