variable "sub1" {
  description = "VNet coordinates for Subscription 1 (Edge)"
  type = object({
    subscription_id     = string
    tenant_id           = optional(string)
    resource_group_name = string
    vnet_name           = string
    vnet_id             = string
  })
}

variable "sub2" {
  description = "VNet coordinates for Subscription 2 (Kafka A/B)"
  type = object({
    subscription_id     = string
    tenant_id           = optional(string)
    resource_group_name = string
    vnet_name           = string
    vnet_id             = string
  })
}

variable "sub3" {
  description = "VNet coordinates for Subscription 3 (Kafka C + Spark 1)"
  type = object({
    subscription_id     = string
    tenant_id           = optional(string)
    resource_group_name = string
    vnet_name           = string
    vnet_id             = string
  })
}

variable "sub4" {
  description = "VNet coordinates for Subscription 4 (Spark 2/3)"
  type = object({
    subscription_id     = string
    tenant_id           = optional(string)
    resource_group_name = string
    vnet_name           = string
    vnet_id             = string
  })
}
