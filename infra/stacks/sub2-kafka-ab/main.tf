locals {
  ssh_public_key = trimspace(file(var.ssh_public_key_path))
  common_tags = {
    project = "iot-streaming-lakehouse"
    stack   = "sub2-kafka-ab"
  }
}

resource "azurerm_resource_group" "this" {
  name     = var.resource_group_name
  location = var.location
  tags     = local.common_tags
}

module "vnet" {
  source = "../../modules/vnet"

  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  vnet_name           = "vnet-iot-sub2"
  address_space       = "10.20.0.0/16"
  subnet_name         = "snet-kafka"
  subnet_prefix       = "10.20.1.0/24"
  tags                = local.common_tags
}

module "vm_kafka_1" {
  source = "../../modules/vm-node"

  resource_group_name   = azurerm_resource_group.this.name
  location              = azurerm_resource_group.this.location
  vm_name               = "vm-kafka-1"
  vm_size               = var.vm_size
  subnet_id             = module.vnet.subnet_id
  ssh_public_key        = local.ssh_public_key
  create_public_ip      = false
  enable_data_disk      = true
  data_disk_size_gb     = 64
  enable_wireguard_port = var.enable_wireguard_port
  tags                  = merge(local.common_tags, { role = "kafka" })
}

module "vm_kafka_2" {
  source = "../../modules/vm-node"

  resource_group_name   = azurerm_resource_group.this.name
  location              = azurerm_resource_group.this.location
  vm_name               = "vm-kafka-2"
  vm_size               = var.vm_size
  subnet_id             = module.vnet.subnet_id
  ssh_public_key        = local.ssh_public_key
  create_public_ip      = false
  enable_data_disk      = true
  data_disk_size_gb     = 64
  enable_wireguard_port = var.enable_wireguard_port
  tags                  = merge(local.common_tags, { role = "kafka" })
}
