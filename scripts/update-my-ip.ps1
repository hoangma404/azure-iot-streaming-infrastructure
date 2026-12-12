<#
.SYNOPSIS
    Update the allowed team IP rule on vm-edge-nsg (Sub 1) with your current public IPv4.
.EXAMPLE
    .\scripts\update-my-ip.ps1 -SubscriptionId "<SUB1_ID>"
    .\scripts\update-my-ip.ps1 -SubscriptionId "<SUB1_ID>" -ExtraCidrs @("1.2.3.4/32", "5.6.7.8/32")
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$SubscriptionId,

    [string]$ResourceGroup = "rg-iot-sub1-edge",
    [string]$NsgName = "vm-edge-nsg",
    [string]$RuleName = "Allow-Team-Public-TCP",
    [string[]]$ExtraCidrs = @()
)

$ErrorActionPreference = "Stop"

Write-Host "=== Update Allowed IP on $NsgName ===" -ForegroundColor Cyan

$publicIp = (Invoke-RestMethod -Uri "https://api.ipify.org" -TimeoutSec 10).Trim()
$parsedIp = [System.Net.IPAddress]::Parse($publicIp)
if ($parsedIp.AddressFamily -ne [System.Net.Sockets.AddressFamily]::InterNetwork) {
    throw "Public IP '$publicIp' is not IPv4."
}

$myCidr = "$publicIp/32"
$allCidrs = @($myCidr) + $ExtraCidrs | Select-Object -Unique

Write-Host "Current IP : $myCidr" -ForegroundColor Green
Write-Host "All CIDRs  : $($allCidrs -join ', ')" -ForegroundColor Yellow

az network nsg rule update `
    --subscription $SubscriptionId `
    --resource-group $ResourceGroup `
    --nsg-name $NsgName `
    --name $RuleName `
    --source-address-prefixes $allCidrs `
    --output table

if ($LASTEXITCODE -ne 0) {
    throw "Failed to update NSG rule $RuleName."
}

Write-Host "Updated $RuleName successfully." -ForegroundColor Green
