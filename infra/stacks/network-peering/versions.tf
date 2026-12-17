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
  subscription_id                 = var.sub1.subscription_id
  tenant_id                       = var.sub1.tenant_id
  auxiliary_tenant_ids            = distinct([for t in [var.sub2.tenant_id, var.sub3.tenant_id, var.sub4.tenant_id] : t if t != null && t != "" && t != var.sub1.tenant_id])
  resource_provider_registrations = "none"
}

provider "azurerm" {
  alias = "sub2"
  features {}
  subscription_id                 = var.sub2.subscription_id
  tenant_id                       = var.sub2.tenant_id
  auxiliary_tenant_ids            = distinct([for t in [var.sub1.tenant_id, var.sub3.tenant_id, var.sub4.tenant_id] : t if t != null && t != "" && t != var.sub2.tenant_id])
  resource_provider_registrations = "none"
}

provider "azurerm" {
  alias = "sub3"
  features {}
  subscription_id                 = var.sub3.subscription_id
  tenant_id                       = var.sub3.tenant_id
  auxiliary_tenant_ids            = distinct([for t in [var.sub1.tenant_id, var.sub2.tenant_id, var.sub4.tenant_id] : t if t != null && t != "" && t != var.sub3.tenant_id])
  resource_provider_registrations = "none"
}

provider "azurerm" {
  alias = "sub4"
  features {}
  subscription_id                 = var.sub4.subscription_id
  tenant_id                       = var.sub4.tenant_id
  auxiliary_tenant_ids            = distinct([for t in [var.sub1.tenant_id, var.sub2.tenant_id, var.sub3.tenant_id] : t if t != null && t != "" && t != var.sub4.tenant_id])
  resource_provider_registrations = "none"
}
