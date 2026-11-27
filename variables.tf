
variable "allowed_client_ip" {
  description = "Public IPv4 address allowed to access infrastructure services"
  type        = string

  validation {
    condition = can(cidrhost(var.allowed_client_ip, 0)) && (
      length(split("/", var.allowed_client_ip)) == 2 &&
      split("/", var.allowed_client_ip)[1] == "32" &&
      can(regex(
        "^([0-9]{1,3}\\.){3}[0-9]{1,3}/32$",
        var.allowed_client_ip
      )) &&
      alltrue([
        for octet in split(".", split("/", var.allowed_client_ip)[0]) :
        tonumber(octet) >= 0 && tonumber(octet) <= 255
      ])
    )

    error_message = "allowed_client_ip must be a valid IPv4 CIDR with /32 prefix."
  }
}
