resource "azurerm_resource_group" "main" {
  name     = "rg-iot-streaming"
  location = "southeastasia"
}

resource "azurerm_virtual_network" "main" {
  name                = "vm-iot-streamingVNET"
  location            = "eastasia"
  resource_group_name = azurerm_resource_group.main.name
  address_space       = ["10.0.0.0/16"]
}

resource "azurerm_subnet" "main" {
  name                 = "vm-iot-streamingSubnet"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = ["10.0.0.0/24"]

  private_endpoint_network_policies = "Disabled"

  private_link_service_network_policies_enabled = true
}


resource "azurerm_network_security_group" "main" {
  name                = "vm-iot-streamingNSG"
  location            = "eastasia"
  resource_group_name = azurerm_resource_group.main.name
}


resource "azurerm_network_security_rule" "mqtt_tls" {
  name                        = "Allow-MQTT-TLS-IP-A"
  description                 = "Allow MQTT TLS from Windows IP"
  priority                    = 310
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_port_range           = "*"
  destination_port_range      = "8883"
  source_address_prefix       = "113.185.78.77/32"
  destination_address_prefix  = "*"
  resource_group_name         = azurerm_resource_group.main.name
  network_security_group_name = azurerm_network_security_group.main.name
}

resource "azurerm_network_security_rule" "ssh" {
  name                        = "default-allow-ssh"
  priority                    = 1000
  direction                   = "Inbound"
  access                      = "Allow"
  protocol                    = "Tcp"
  source_port_range           = "*"
  destination_port_range      = "22"
  source_address_prefix       = "*"
  destination_address_prefix  = "*"
  resource_group_name         = azurerm_resource_group.main.name
  network_security_group_name = azurerm_network_security_group.main.name
}


resource "azurerm_public_ip" "main" {
  name                = "vm-iot-streamingPublicIP"
  location            = "eastasia"
  resource_group_name = azurerm_resource_group.main.name

  allocation_method = "Static"
  sku               = "Standard"
  ip_version        = "IPv4"
}



resource "azurerm_network_interface" "main" {
  name                = "vm-iot-streamingVMNic"
  location            = "eastasia"
  resource_group_name = azurerm_resource_group.main.name

  ip_forwarding_enabled          = false
  accelerated_networking_enabled = false

  ip_configuration {
    name                          = "ipconfigvm-iot-streaming"
    subnet_id                     = azurerm_subnet.main.id
    private_ip_address_allocation = "Dynamic"
    public_ip_address_id          = azurerm_public_ip.main.id
  }
}

resource "azurerm_network_interface_security_group_association" "main" {
  network_interface_id      = azurerm_network_interface.main.id
  network_security_group_id = azurerm_network_security_group.main.id
}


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

  computer_name = "vm-iot-streaming"

  provision_vm_agent = true

  tags = {}
}



resource "azurerm_storage_account" "main" {
  name                = "stiotstreaming2026"
  resource_group_name = azurerm_resource_group.main.name
  location            = "eastasia"

  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = "LRS"
  access_tier              = "Cool"

  https_traffic_only_enabled      = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false

  shared_access_key_enabled        = true
  cross_tenant_replication_enabled = false
  default_to_oauth_authentication  = false

  tags = {}
}




resource "azurerm_storage_container" "iot_raw" {
  name                  = "iot-raw"
  storage_account_name  = azurerm_storage_account.main.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "iot_processed" {
  name                  = "iot-processed"
  storage_account_name  = azurerm_storage_account.main.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "iot_anomalies" {
  name                  = "iot-anomalies"
  storage_account_name  = azurerm_storage_account.main.name
  container_access_type = "private"
}
