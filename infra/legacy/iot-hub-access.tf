resource "azurerm_iothub_shared_access_policy" "gateway_device" {
  name                = "gateway-device-connect"
  resource_group_name = azurerm_resource_group.main.name
  iothub_name         = azurerm_iothub.main.name

  device_connect  = true
  registry_read   = false
  registry_write  = false
  service_connect = false
}