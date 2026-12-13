terraform {
  required_version = ">= 1.5.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  alias = "sub1"
  features {}
  subscription_id = var.sub1.subscription_id
}

provider "azurerm" {
  alias = "sub2"
  features {}
  subscription_id = var.sub2.subscription_id
}

provider "azurerm" {
  alias = "sub3"
  features {}
  subscription_id = var.sub3.subscription_id
}

provider "azurerm" {
  alias = "sub4"
  features {}
  subscription_id = var.sub4.subscription_id
}
