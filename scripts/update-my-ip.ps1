
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

$ExpectedSubscription = "ce3393e8-e7d6-4603-88e9-aebc0f7f58a1"
$TerraformDir = $PSScriptRoot
$TfvarsPath = Join-Path $TerraformDir "terraform.tfvars"
$PlanPath = Join-Path $TerraformDir "tfplan"

try {
    Write-Host "=== Azure IoT Infrastructure ===" -ForegroundColor Cyan

    # 1. Get current public IPv4
    Write-Host "`n[1/4] Getting current public IP..."

    $PublicIP = (Invoke-RestMethod `
        -Uri "https://api.ipify.org" `
        -TimeoutSec 10).Trim()

    $ParsedIP = [System.Net.IPAddress]::Parse($PublicIP)

    if ($ParsedIP.AddressFamily -ne
        [System.Net.Sockets.AddressFamily]::InterNetwork) {
        throw "The public IP is not IPv4."
    }

    $NewCIDR = "$PublicIP/32"

    Write-Host "Current public IP: $NewCIDR" -ForegroundColor Green

    # 2. Verify Azure subscription
    Write-Host "`n[2/4] Checking Azure subscription..."

    $AccountJson = az account show --output json

    if ($LASTEXITCODE -ne 0) {
        throw "Azure CLI is not logged in."
    }

    $Account = $AccountJson | ConvertFrom-Json

    if ($Account.id -ne $ExpectedSubscription) {
        throw "Wrong Azure subscription."
    }

    Write-Host "Subscription verified: $($Account.name)" `
        -ForegroundColor Green

    # 3. Update terraform.tfvars
    Write-Host "`n[3/4] Updating terraform.tfvars..."

    $NewContent = "allowed_client_ip = `"$NewCIDR`""

    $OldContent = if (Test-Path $TfvarsPath) {
        (Get-Content $TfvarsPath -Raw).Trim()
    } else {
        ""
    }

    if ($OldContent -ne $NewContent) {
        Set-Content -Path $TfvarsPath `
            -Value $NewContent `
            -Encoding utf8

        Write-Host "terraform.tfvars updated." -ForegroundColor Green
    }
    else {
        Write-Host "IP is already up to date." -ForegroundColor Green
    }

    # 4. Generate saved Terraform plan
    Write-Host "`n[4/4] Generating Terraform plan..."

    Push-Location $TerraformDir

    try {
        terraform plan -out=tfplan

        if ($LASTEXITCODE -ne 0) {
            throw "Terraform plan failed."
        }
    }
    finally {
        Pop-Location
    }

    
Write-Host "`nPlan saved to: $PlanPath" -ForegroundColor Green

# Inspect plan actions using Terraform JSON output
Write-Host "`nInspecting planned resource actions..." `
    -ForegroundColor Cyan

$PlanJson = terraform show -json tfplan

if ($LASTEXITCODE -ne 0) {
    throw "Unable to inspect Terraform plan."
}

$PlanData = $PlanJson | ConvertFrom-Json

$CreateCount  = 0
$UpdateCount  = 0
$DeleteCount  = 0
$ReplaceCount = 0
$NoOpCount    = 0

foreach ($Resource in $PlanData.resource_changes) {
    $Actions = $Resource.change.actions

    if ($Actions -contains "create" -and
        $Actions -contains "delete") {
        $ReplaceCount++
    }
    elseif ($Actions -contains "delete") {
        $DeleteCount++
    }
    elseif ($Actions -contains "create") {
        $CreateCount++
    }
    elseif ($Actions -contains "update") {
        $UpdateCount++
    }
    elseif ($Actions -contains "no-op") {
        $NoOpCount++
    }
}

Write-Host "`n========== PLAN SUMMARY ==========" `
    -ForegroundColor Cyan

Write-Host "Create:  $CreateCount"
Write-Host "Update:  $UpdateCount"
Write-Host "Delete:  $DeleteCount"
Write-Host "Replace: $ReplaceCount"
Write-Host "No-op:   $NoOpCount"

if ($DeleteCount -gt 0 -or $ReplaceCount -gt 0) {
    Write-Host "`nWARNING: Destructive changes detected!" `
        -ForegroundColor Red

    Write-Host "Do not apply this plan until it has been reviewed." `
        -ForegroundColor Red
}
else {
    Write-Host "`nNo delete or replace actions detected." `
        -ForegroundColor Green
}

Write-Host "`nReview the plan before applying." `
    -ForegroundColor Yellow

Write-Host "The script will NEVER run terraform apply automatically." `
    -ForegroundColor Cyan

Write-Host "To apply manually after review:" `
    -ForegroundColor Cyan

Write-Host "terraform apply tfplan"

}
catch {
    Write-Host "`nERROR: $($_.Exception.Message)" `
        -ForegroundColor Red

    exit 1
}
