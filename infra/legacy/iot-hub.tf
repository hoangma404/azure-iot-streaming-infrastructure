resource "azurerm_iothub" "main" {
  name                = "iot-hub-streaming-v21"
  resource_group_name = azurerm_resource_group.main.name
  location            = "eastasia"

  min_tls_version               = "1.2"
  event_hub_partition_count     = 2
  local_authentication_enabled  = true
  public_network_access_enabled = true

  sku {
    name     = "F1"
    capacity = 1
  }

  tags = {
    project     = "azure-iot-streaming"
    environment = "development"
    version     = "v2.1"
    managed_by  = "terraform"
  }
}
