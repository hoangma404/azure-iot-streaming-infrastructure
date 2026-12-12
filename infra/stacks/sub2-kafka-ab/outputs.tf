output "resource_group_name" {
  value = azurerm_resource_group.this.name
}

output "vnet_id" {
  value = module.vnet.vnet_id
}

output "vnet_name" {
  value = module.vnet.vnet_name
}

output "vm_kafka_1_private_ip" {
  value = module.vm_kafka_1.private_ip
}

output "vm_kafka_2_private_ip" {
  value = module.vm_kafka_2.private_ip
}
