locals {
  ssh_public_key = trimspace(file(var.ssh_public_key_path))
  common_tags = {
    project = "iot-streaming-lakehouse"
    stack   = "sub4-spark-23"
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
  vnet_name           = "vnet-iot-sub4"
  address_space       = "10.40.0.0/16"
  subnet_name         = "snet-spark"
  subnet_prefix       = "10.40.1.0/24"
  tags                = local.common_tags
}

module "vm_spark_2" {
  source = "../../modules/vm-node"

  resource_group_name   = azurerm_resource_group.this.name
  location              = azurerm_resource_group.this.location
  vm_name               = "vm-spark-2"
  vm_size               = var.vm_size
  subnet_id             = module.vnet.subnet_id
  ssh_public_key        = local.ssh_public_key
  create_public_ip      = false
  enable_data_disk      = false
  enable_wireguard_port = var.enable_wireguard_port
  tags                  = merge(local.common_tags, { role = "spark" })
}

module "vm_spark_3" {
  source = "../../modules/vm-node"

  resource_group_name   = azurerm_resource_group.this.name
  location              = azurerm_resource_group.this.location
  vm_name               = "vm-spark-3"
  vm_size               = var.vm_size
  subnet_id             = module.vnet.subnet_id
  ssh_public_key        = local.ssh_public_key
  create_public_ip      = false
  enable_data_disk      = false
  enable_wireguard_port = var.enable_wireguard_port
  tags                  = merge(local.common_tags, { role = "spark" })
}
