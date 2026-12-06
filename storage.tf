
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

  shared_access_key_enabled        = false
  cross_tenant_replication_enabled = false
  default_to_oauth_authentication  = false

  blob_properties {
    versioning_enabled = true

    delete_retention_policy {
      days                     = 7
      permanent_delete_enabled = false
    }

    container_delete_retention_policy {
      days = 7
    }
  }

  tags = {}

}

resource "azurerm_storage_container" "iot_raw" {
  name                  = "iot-raw"
  storage_account_id    = azurerm_storage_account.main.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "iot_processed" {
  name                  = "iot-processed"
  storage_account_id    = azurerm_storage_account.main.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "iot_anomalies" {
  name                  = "iot-anomalies"
  storage_account_id    = azurerm_storage_account.main.id
  container_access_type = "private"
}
