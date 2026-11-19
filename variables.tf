
variable "allowed_client_ip" {
  description = "Public IPv4 address allowed to access SSH and MQTT TLS"
  type        = string

  validation {
    condition     = can(cidrhost(var.allowed_client_ip, 0)) && can(regex("/32$", var.allowed_client_ip))
    error_message = "allowed_client_ip must be a valid IPv4 CIDR with /32 prefix."
  }
}
