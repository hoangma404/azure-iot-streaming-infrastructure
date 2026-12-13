output "vm_id" {
  value = azurerm_linux_virtual_machine.this.id
}

output "vm_name" {
  value = azurerm_linux_virtual_machine.this.name
}

output "private_ip" {
  value = azurerm_network_interface.this.private_ip_address
}

output "public_ip" {
  value = var.create_public_ip ? azurerm_public_ip.this[0].ip_address : null
}

output "nsg_name" {
  value = azurerm_network_security_group.this.name
}

output "principal_id" {
  value = azurerm_linux_virtual_machine.this.identity[0].principal_id
}
