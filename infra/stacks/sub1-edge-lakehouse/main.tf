locals {
  ssh_public_key = trimspace(file(var.ssh_public_key_path))
  common_tags = {
    project = "iot-streaming-lakehouse"
    stack   = "sub1-edge-lakehouse"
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
  vnet_name           = "vnet-iot-sub1"
  address_space       = "10.10.0.0/16"
  subnet_name         = "snet-edge"
  subnet_prefix       = "10.10.1.0/24"
  tags                = local.common_tags
}

module "vm_edge" {
  source = "../../modules/vm-node"

  resource_group_name   = azurerm_resource_group.this.name
  location              = azurerm_resource_group.this.location
  vm_name               = "vm-edge"
  vm_size               = var.edge_vm_size
  subnet_id             = module.vnet.subnet_id
  ssh_public_key        = local.ssh_public_key
  create_public_ip      = true
  enable_data_disk      = false
  allowed_client_cidrs  = var.allowed_client_cidrs
  public_tcp_ports      = ["22", "31884", "32006"]
  enable_wireguard_port = var.enable_wireguard_port
  enable_auto_shutdown  = var.enable_auto_shutdown
  tags                  = merge(local.common_tags, { role = "edge-k3s-server" })
}

module "vm_loadgen" {
  source = "../../modules/vm-node"

  resource_group_name   = azurerm_resource_group.this.name
  location              = azurerm_resource_group.this.location
  vm_name               = "vm-loadgen"
  vm_size               = var.loadgen_vm_size
  subnet_id             = module.vnet.subnet_id
  ssh_public_key        = local.ssh_public_key
  create_public_ip      = false
  enable_data_disk      = false
  enable_wireguard_port = var.enable_wireguard_port
  enable_auto_shutdown  = var.enable_auto_shutdown
  tags                  = merge(local.common_tags, { role = "load-generator" })
}

module "adls_lakehouse" {
  source = "../../modules/adls-lakehouse"

  resource_group_name  = azurerm_resource_group.this.name
  location             = azurerm_resource_group.this.location
  storage_account_name = var.storage_account_name
  filesystem_name      = "lakehouse"
  retention_days       = 7
  tags                 = local.common_tags
}
