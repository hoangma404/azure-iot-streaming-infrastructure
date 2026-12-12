variable "resource_group_name" {
  description = "Resource group name"
  type        = string
}

variable "location" {
  description = "Azure region"
  type        = string
}

variable "storage_account_name" {
  description = "Globally unique lowercase alphanumeric storage account name (3-24 chars)"
  type        = string
}

variable "filesystem_name" {
  description = "ADLS Gen2 filesystem (container) name for the Medallion Lakehouse"
  type        = string
  default     = "lakehouse"
}

variable "retention_days" {
  description = "Lifecycle policy auto-delete threshold in days"
  type        = number
  default     = 7
}

variable "shared_access_key_enabled" {
  description = "Keep true if SAS token fallback may be needed; set false for strict Entra ID OAuth only"
  type        = bool
  default     = true
}

variable "tags" {
  description = "Common resource tags"
  type        = map(string)
  default     = {}
}
