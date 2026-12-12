<#
.SYNOPSIS
    Start, deallocate (stop billing), or check status of all VMs across the 4 subscriptions.
.DESCRIPTION
    Always use '-Action stop' (az vm deallocate) when finished working so Azure stops compute billing.
    Copy scripts/cluster-nodes.example.json to scripts/cluster-nodes.json and fill real Subscription IDs.
.EXAMPLE
    .\scripts\cluster-power.ps1 -Action status
    .\scripts\cluster-power.ps1 -Action start
    .\scripts\cluster-power.ps1 -Action stop
    .\scripts\cluster-power.ps1 -Action start -IncludeLoadGen:$false
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("start", "stop", "status")]
    [string]$Action,

    [string]$ConfigPath = (Join-Path $PSScriptRoot "cluster-nodes.json"),

    [bool]$IncludeLoadGen = $true
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $ConfigPath)) {
    throw "Config file not found: $ConfigPath. Copy scripts/cluster-nodes.example.json to scripts/cluster-nodes.json first."
}

$config = Get-Content -Path $ConfigPath -Raw | ConvertFrom-Json
$statusRows = @()

foreach ($sub in $config.subscriptions) {
    $subId = $sub.subscriptionId
    $rg = $sub.resourceGroup
    $vms = @($sub.vms)

    if (-not $IncludeLoadGen) {
        $vms = $vms | Where-Object { $_ -ne "vm-loadgen" }
    }
    if ($vms.Count -eq 0) { continue }

    Write-Host "`n[$($sub.name)] Subscription: $subId | RG: $rg" -ForegroundColor Cyan

    foreach ($vm in $vms) {
        if ($Action -eq "start") {
            Write-Host "  -> Starting $vm (async)..." -ForegroundColor Green
            az vm start --subscription $subId --resource-group $rg --name $vm --no-wait
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Failed to start $vm (check az login / permissions for $subId)"
            }
        }
        elseif ($Action -eq "stop") {
            Write-Host "  -> Deallocating $vm (async, stops compute billing)..." -ForegroundColor Yellow
            az vm deallocate --subscription $subId --resource-group $rg --name $vm --no-wait
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Failed to deallocate $vm (check az login / permissions for $subId)"
            }
        }
        elseif ($Action -eq "status") {
            $state = az vm get-instance-view --subscription $subId --resource-group $rg --name $vm `
                --query "instanceView.statuses[?starts_with(code, 'PowerState/')].displayStatus | [0]" -o tsv 2>$null
            if ($LASTEXITCODE -ne 0 -or -not $state) { $state = "UNKNOWN / NO_ACCESS" }
            $statusRows += [PSCustomObject]@{
                Stack = $sub.name
                VM    = $vm
                State = $state
            }
        }
    }
}

if ($Action -eq "status") {
    Write-Host "`n=== Cluster Power Status ===" -ForegroundColor Cyan
    $statusRows | Format-Table -AutoSize
}
else {
    Write-Host "`nAll '$Action' requests submitted asynchronously. Run '.\scripts\cluster-power.ps1 -Action status' in 1-2 minutes to verify." -ForegroundColor Green
}
