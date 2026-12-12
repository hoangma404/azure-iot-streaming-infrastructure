terraform {
  backend "azurerm" {
    resource_group_name  = "rg-iot-streaming"
    storage_account_name = "stiotstreaming2026"
    container_name       = "terraform-state"
    key                  = "iot-streaming-v1.tfstate"

    use_azuread_auth = true
    use_cli          = true
  }
}
