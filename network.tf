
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
  source_address_prefix       = var.allowed_client_ip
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
  source_address_prefix       = var.allowed_client_ip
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
