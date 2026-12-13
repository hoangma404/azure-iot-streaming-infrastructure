output "resource_group_name" {
  value = azurerm_resource_group.this.name
}

output "vnet_id" {
  value = module.vnet.vnet_id
}

output "vnet_name" {
  value = module.vnet.vnet_name
}

output "vm_edge_public_ip" {
  value = module.vm_edge.public_ip
}

output "vm_edge_private_ip" {
  value = module.vm_edge.private_ip
}

output "vm_edge_nsg_name" {
  value = module.vm_edge.nsg_name
}

output "vm_loadgen_private_ip" {
  value = module.vm_loadgen.private_ip
}

output "adls_storage_account_name" {
  value = module.adls_lakehouse.storage_account_name
}

output "adls_dfs_endpoint" {
  value = module.adls_lakehouse.primary_dfs_endpoint
}

output "adls_filesystem_name" {
  value = module.adls_lakehouse.filesystem_name
}
