
resource "azurerm_linux_virtual_machine" "main" {
  name                = "vm-iot-streaming"
  resource_group_name = azurerm_resource_group.main.name
  location            = "eastasia"
  size                = "Standard_B2as_v2"

  admin_username                  = "azureuser"
  disable_password_authentication = true

  network_interface_ids = [
    azurerm_network_interface.main.id
  ]

  admin_ssh_key {
    username   = "azureuser"
    public_key = file("${path.module}/vm-admin.pub")
  }

  os_disk {
    name                 = "vm-iot-streaming_OsDisk_1_28882929e89245eca12fd7e144b92b14"
    caching              = "ReadWrite"
    storage_account_type = "StandardSSD_LRS"
    disk_size_gb         = 30
  }

  source_image_reference {
    publisher = "Canonical"
    offer     = "0001-com-ubuntu-server-jammy"
    sku       = "22_04-lts-gen2"
    version   = "latest"
  }

  computer_name      = "vm-iot-streaming"
  provision_vm_agent = true
  tags               = {}
}
