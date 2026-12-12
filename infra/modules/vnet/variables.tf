variable "resource_group_name" {
  description = "Resource group name"
  type        = string
}

variable "location" {
  description = "Azure region"
  type        = string
}

variable "vnet_name" {
  description = "Virtual network name"
  type        = string
}

variable "address_space" {
  description = "CIDR address space for the VNet (e.g., 10.10.0.0/16)"
  type        = string
}

variable "subnet_name" {
  description = "Primary subnet name"
  type        = string
  default     = "snet-nodes"
}

variable "subnet_prefix" {
  description = "CIDR prefix for the primary subnet (e.g., 10.10.1.0/24)"
  type        = string
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default     = {}
}
