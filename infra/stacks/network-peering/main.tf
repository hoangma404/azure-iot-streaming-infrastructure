# Full-mesh VNet peering across 4 subscriptions (6 bidirectional pairs = 12 resources)

# --- Pair 1: Sub1 <-> Sub2 ---
resource "azurerm_virtual_network_peering" "sub1_to_sub2" {
  provider                     = azurerm.sub1
  name                         = "peer-sub1-to-sub2"
  resource_group_name          = var.sub1.resource_group_name
  virtual_network_name         = var.sub1.vnet_name
  remote_virtual_network_id    = var.sub2.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

resource "azurerm_virtual_network_peering" "sub2_to_sub1" {
  provider                     = azurerm.sub2
  name                         = "peer-sub2-to-sub1"
  resource_group_name          = var.sub2.resource_group_name
  virtual_network_name         = var.sub2.vnet_name
  remote_virtual_network_id    = var.sub1.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

# --- Pair 2: Sub1 <-> Sub3 ---
resource "azurerm_virtual_network_peering" "sub1_to_sub3" {
  provider                     = azurerm.sub1
  name                         = "peer-sub1-to-sub3"
  resource_group_name          = var.sub1.resource_group_name
  virtual_network_name         = var.sub1.vnet_name
  remote_virtual_network_id    = var.sub3.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

resource "azurerm_virtual_network_peering" "sub3_to_sub1" {
  provider                     = azurerm.sub3
  name                         = "peer-sub3-to-sub1"
  resource_group_name          = var.sub3.resource_group_name
  virtual_network_name         = var.sub3.vnet_name
  remote_virtual_network_id    = var.sub1.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

# --- Pair 3: Sub1 <-> Sub4 ---
resource "azurerm_virtual_network_peering" "sub1_to_sub4" {
  provider                     = azurerm.sub1
  name                         = "peer-sub1-to-sub4"
  resource_group_name          = var.sub1.resource_group_name
  virtual_network_name         = var.sub1.vnet_name
  remote_virtual_network_id    = var.sub4.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

resource "azurerm_virtual_network_peering" "sub4_to_sub1" {
  provider                     = azurerm.sub4
  name                         = "peer-sub4-to-sub1"
  resource_group_name          = var.sub4.resource_group_name
  virtual_network_name         = var.sub4.vnet_name
  remote_virtual_network_id    = var.sub1.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

# --- Pair 4: Sub2 <-> Sub3 ---
resource "azurerm_virtual_network_peering" "sub2_to_sub3" {
  provider                     = azurerm.sub2
  name                         = "peer-sub2-to-sub3"
  resource_group_name          = var.sub2.resource_group_name
  virtual_network_name         = var.sub2.vnet_name
  remote_virtual_network_id    = var.sub3.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

resource "azurerm_virtual_network_peering" "sub3_to_sub2" {
  provider                     = azurerm.sub3
  name                         = "peer-sub3-to-sub2"
  resource_group_name          = var.sub3.resource_group_name
  virtual_network_name         = var.sub3.vnet_name
  remote_virtual_network_id    = var.sub2.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

# --- Pair 5: Sub2 <-> Sub4 ---
resource "azurerm_virtual_network_peering" "sub2_to_sub4" {
  provider                     = azurerm.sub2
  name                         = "peer-sub2-to-sub4"
  resource_group_name          = var.sub2.resource_group_name
  virtual_network_name         = var.sub2.vnet_name
  remote_virtual_network_id    = var.sub4.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

resource "azurerm_virtual_network_peering" "sub4_to_sub2" {
  provider                     = azurerm.sub4
  name                         = "peer-sub4-to-sub2"
  resource_group_name          = var.sub4.resource_group_name
  virtual_network_name         = var.sub4.vnet_name
  remote_virtual_network_id    = var.sub2.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

# --- Pair 6: Sub3 <-> Sub4 ---
resource "azurerm_virtual_network_peering" "sub3_to_sub4" {
  provider                     = azurerm.sub3
  name                         = "peer-sub3-to-sub4"
  resource_group_name          = var.sub3.resource_group_name
  virtual_network_name         = var.sub3.vnet_name
  remote_virtual_network_id    = var.sub4.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}

resource "azurerm_virtual_network_peering" "sub4_to_sub3" {
  provider                     = azurerm.sub4
  name                         = "peer-sub4-to-sub3"
  resource_group_name          = var.sub4.resource_group_name
  virtual_network_name         = var.sub4.vnet_name
  remote_virtual_network_id    = var.sub3.vnet_id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = true
}
