variable "resource_group_name" {
  description = "Resource group name"
  type        = string
}

variable "location" {
  description = "Azure region"
  type        = string
}

variable "vm_name" {
  description = "Virtual machine name"
  type        = string
}

variable "vm_size" {
  description = "Azure VM SKU"
  type        = string
  default     = "Standard_D2as_v5"
}

variable "subnet_id" {
  description = "Subnet ID for the VM NIC"
  type        = string
}

variable "admin_username" {
  description = "Linux admin username"
  type        = string
  default     = "azureuser"
}

variable "ssh_public_key" {
  description = "SSH public key string for VM login"
  type        = string
}

variable "create_public_ip" {
  description = "Attach a Static Standard Public IP (keep true only for vm-edge)"
  type        = bool
  default     = false
}

variable "os_disk_size_gb" {
  description = "OS disk size in GB"
  type        = number
  default     = 32
}

variable "enable_data_disk" {
  description = "Attach an extra Managed Data Disk (for Kafka brokers)"
  type        = bool
  default     = false
}

variable "data_disk_size_gb" {
  description = "Data disk size in GB (64 = E6 Standard SSD)"
  type        = number
  default     = 64
}

variable "data_disk_type" {
  description = "Data disk storage account type"
  type        = string
  default     = "StandardSSD_LRS"
}

variable "inter_sub_cidrs" {
  description = "All 4 subscription VNet CIDRs allowed for internal cluster traffic"
  type        = list(string)
  default     = ["10.10.0.0/16", "10.20.0.0/16", "10.30.0.0/16", "10.40.0.0/16"]
}

variable "allowed_client_cidrs" {
  description = "Team public IPv4 CIDRs (/32) allowed to reach public_tcp_ports"
  type        = list(string)
  default     = []
}

variable "public_tcp_ports" {
  description = "Inbound TCP ports opened for allowed_client_cidrs (e.g., 22, 31884, 32006)"
  type        = list(string)
  default     = []
}

variable "enable_wireguard_port" {
  description = "Open UDP 51820 for WireGuard mesh fallback if VNet peering is blocked"
  type        = bool
  default     = false
}

variable "enable_auto_shutdown" {
  description = "Enable Azure DevTestLab auto-shutdown schedule (set false in regions without DevTestLab like malaysiawest)"
  type        = bool
  default     = true
}

variable "auto_shutdown_time" {
  description = "Daily auto-shutdown time in HHMM format (24-hour)"
  type        = string
  default     = "2300"
}

variable "auto_shutdown_timezone" {
  description = "Windows timezone ID for auto-shutdown"
  type        = string
  default     = "SE Asia Standard Time"
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default     = {}
}
