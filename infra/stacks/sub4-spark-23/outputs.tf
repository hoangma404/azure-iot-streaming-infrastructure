output "resource_group_name" {
  value = azurerm_resource_group.this.name
}

output "vnet_id" {
  value = module.vnet.vnet_id
}

output "vnet_name" {
  value = module.vnet.vnet_name
}

output "vm_spark_2_private_ip" {
  value = module.vm_spark_2.private_ip
}

output "vm_spark_3_private_ip" {
  value = module.vm_spark_3.private_ip
}
