<#
.SYNOPSIS
    Pre-flight check for an Azure for Students subscription before deploying the 4-sub cluster.
.DESCRIPTION
    Prints Subscription ID, Tenant ID, Allowed Regions policy, VM SKU availability
    (Standard_D2as_v5, Standard_B2as_v2), and vCPU quota for candidate regions.
.EXAMPLE
    az login
    .\scripts\check-student-subs.ps1
#>

[CmdletBinding()]
param(
    [string[]]$CandidateRegions = @("malaysiawest", "indonesiacentral", "eastasia"),
    [string[]]$TargetSkus = @("Standard_D2as_v5", "Standard_B2as_v2")
)

$ErrorActionPreference = "Stop"

Write-Host "=== Azure for Students Pre-Flight Check ===" -ForegroundColor Cyan

$accountRaw = az account show --output json 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "Azure CLI is not logged in. Run 'az login' first."
}
$account = $accountRaw | ConvertFrom-Json

Write-Host "`n[1/3] Account Identity" -ForegroundColor Yellow
[PSCustomObject]@{
    SubscriptionName = $account.name
    SubscriptionId   = $account.id
    TenantId         = $account.tenantId
    User             = $account.user.name
    State            = $account.state
} | Format-List

Write-Host "[2/3] Allowed Deployment Regions (from Azure Policy)" -ForegroundColor Yellow
$policyRaw = az policy assignment list --output json 2>$null
if ($LASTEXITCODE -eq 0 -and $policyRaw) {
    $policies = $policyRaw | ConvertFrom-Json
    $regionPolicy = $policies | Where-Object {
        $_.name -like "*region*" -or $_.displayName -like "*Allowed*location*" -or $_.displayName -like "*region*"
    }
    if ($regionPolicy) {
        foreach ($p in $regionPolicy) {
            $locs = $p.parameters.listOfAllowedLocations.value
            if ($locs) {
                Write-Host "Policy '$($p.displayName)': $($locs -join ', ')" -ForegroundColor Green
            }
        }
    }
    else {
        Write-Host "No region restriction policy found (or hidden at management group scope)." -ForegroundColor Gray
    }
}

Write-Host "`n[3/3] SKU Availability & vCPU Quota in Candidate Regions" -ForegroundColor Yellow
$results = @()

foreach ($region in $CandidateRegions) {
    Write-Host "Checking region: $region ..." -ForegroundColor Cyan

    $usageRaw = az vm list-usage --location $region --output json 2>$null
    $totalCores = "N/A"
    $dasv5Cores = "N/A"
    $basv2Cores = "N/A"

    if ($LASTEXITCODE -eq 0 -and $usageRaw) {
        $usages = $usageRaw | ConvertFrom-Json
        $uTotal = $usages | Where-Object { $_.name.value -eq "cores" } | Select-Object -First 1
        $uDasv5 = $usages | Where-Object { $_.name.value -eq "standardDASv5Family" } | Select-Object -First 1
        $uBasv2 = $usages | Where-Object { $_.name.value -eq "standardBSFamily" -or $_.name.value -eq "standardBASv2Family" } | Select-Object -First 1

        if ($uTotal) { $totalCores = "$($uTotal.currentValue)/$($uTotal.limit)" }
        if ($uDasv5) { $dasv5Cores = "$($uDasv5.currentValue)/$($uDasv5.limit)" }
        if ($uBasv2) { $basv2Cores = "$($uBasv2.currentValue)/$($uBasv2.limit)" }
    }

    $skuStatus = @{}
    foreach ($sku in $TargetSkus) {
        $skuRaw = az vm list-skus --location $region --size $sku --output json 2>$null
        if ($LASTEXITCODE -eq 0 -and $skuRaw) {
            $skuItems = $skuRaw | ConvertFrom-Json
            $match = $skuItems | Where-Object { $_.name -eq $sku } | Select-Object -First 1
            if ($match) {
                $restricted = ($match.restrictions | Where-Object { $_.type -eq "Location" }).Count -gt 0
                $skuStatus[$sku] = if ($restricted) { "RESTRICTED" } else { "AVAILABLE" }
            }
            else {
                $skuStatus[$sku] = "NOT_FOUND"
            }
        }
        else {
            $skuStatus[$sku] = "ERROR"
        }
    }

    $results += [PSCustomObject]@{
        Region          = $region
        TotalCores      = $totalCores
        DASv5Quota      = $dasv5Cores
        BASv2Quota      = $basv2Cores
        Standard_D2asv5 = $skuStatus["Standard_D2as_v5"]
        Standard_B2asv2 = $skuStatus["Standard_B2as_v2"]
    }
}

$results | Format-Table -AutoSize
Write-Host "Send the output above (SubscriptionId, TenantId, and Region table) to the team channel." -ForegroundColor Green
