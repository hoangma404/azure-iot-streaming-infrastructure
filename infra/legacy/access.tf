
# ============================================================
# Main VM: Blob Storage permissions
# ============================================================

resource "azurerm_role_assignment" "main_blob_contributor" {
  scope                = azurerm_storage_account.main.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_linux_virtual_machine.main.identity[0].principal_id
}

resource "azurerm_role_assignment" "main_blob_reader" {
  scope                = azurerm_storage_account.main.id
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = azurerm_linux_virtual_machine.main.identity[0].principal_id
}

# ============================================================
# Spark VM: Blob Storage permissions
# ============================================================

resource "azurerm_role_assignment" "spark_blob_contributor" {
  scope                = azurerm_storage_account.main.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_linux_virtual_machine.spark.identity[0].principal_id
}
