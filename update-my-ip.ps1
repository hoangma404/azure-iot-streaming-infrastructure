
[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

try {
    # Get current public IPv4
    Write-Host "Getting current public IP..."

    $PublicIP = (Invoke-RestMethod `
        -Uri "https://api.ipify.org" `
        -TimeoutSec 10).Trim()

    $ParsedIP = [System.Net.IPAddress]::Parse($PublicIP)

    if ($ParsedIP.AddressFamily -ne
        [System.Net.Sockets.AddressFamily]::InterNetwork) {
        throw "The public IP is not IPv4."
    }

    $NewCIDR = "$PublicIP/32"

    Write-Host "Current public IP: $NewCIDR" -ForegroundColor Cyan

    # Check Azure subscription
    $Account = az account show --output json | ConvertFrom-Json

    if ($LASTEXITCODE -ne 0) {
        throw "Azure CLI is not logged in."
    }

    if ($Account.id -ne
        "ce3393e8-e7d6-4603-88e9-aebc0f7f58a1") {
        throw "Wrong Azure subscription."
    }

    # Update terraform.tfvars only
    $TfvarsPath = Join-Path $PSScriptRoot "terraform.tfvars"
    $NewContent = "allowed_client_ip = `"$NewCIDR`""

    $OldContent = if (Test-Path $TfvarsPath) {
        Get-Content $TfvarsPath -Raw
    } else {
        ""
    }

    if ($OldContent.Trim() -eq $NewContent) {
        Write-Host "terraform.tfvars is already up to date." `
            -ForegroundColor Green
    }
    else {
        Set-Content -Path $TfvarsPath -Value $NewContent -Encoding utf8
        Write-Host "terraform.tfvars updated." -ForegroundColor Green
    }

    Write-Host ""
    Write-Host "Running Terraform plan..." -ForegroundColor Cyan

    Push-Location $PSScriptRoot
    try {
        terraform plan

        if ($LASTEXITCODE -ne 0) {
            throw "Terraform plan failed."
        }
    }
    finally {
        Pop-Location
    }

    Write-Host ""
    Write-Host "Review the plan before running terraform apply." `
        -ForegroundColor Yellow
}
catch {
    Write-Host "ERROR: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
