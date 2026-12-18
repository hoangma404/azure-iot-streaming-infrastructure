<#
.SYNOPSIS
    Stepped IoT Streaming Benchmark Runner (50 -> 5k -> 15k -> 25k -> 40k msg/s).
.DESCRIPTION
    Runs services/generator/data_generator.py across 5 stepped tiers (Mode A MQTT and Mode B Kafka Direct),
    recording per-tier logs plus summary.csv and summary.md for docs/benchmark-report.md.
.EXAMPLE
    .\scripts\run-benchmark.ps1 -MqttHost 10.10.1.4 -KafkaBootstrap 10.10.1.4:30094 -DurationSeconds 60
.EXAMPLE
    .\scripts\run-benchmark.ps1 -Tier 15k -DurationSeconds 180 -MqttHost 10.10.1.4
#>

[CmdletBinding()]
param(
    [string]$MqttHost = "localhost",
    [int]$MqttPort = 1883,
    [string]$MqttTopic = "iot/sensors/data",
    [int]$MqttQos = 0,
    [string]$MqttUsername = "",
    [string]$MqttPassword = "",
    [string]$KafkaBootstrap = "localhost:9092",
    [string]$KafkaTopic = "iot-sensor-data",
    [int]$DurationSeconds = 60,
    [int]$CooldownSeconds = 15,
    [ValidateSet("all", "50", "5k", "15k", "25k", "40k")]
    [string]$Tier = "all",
    [string]$PythonBin = "python",
    [string]$OutDir = ""
)

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$GeneratorPy = Join-Path $RepoRoot "services/generator/data_generator.py"

if (-not (Test-Path $GeneratorPy)) {
    throw "Generator script not found at $GeneratorPy"
}

if (-not $OutDir) {
    $Stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
    $OutDir = Join-Path $RepoRoot "benchmark-results/$Stamp"
}
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

$AllTiers = @(
    @{ Name = "50";  Mode = "mqtt";  Rate = 50;    Workers = 1; Sensors = 100  }
    @{ Name = "5k";  Mode = "mqtt";  Rate = 5000;  Workers = 2; Sensors = 1000 }
    @{ Name = "15k"; Mode = "mqtt";  Rate = 15000; Workers = 4; Sensors = 1000 }
    @{ Name = "25k"; Mode = "mqtt";  Rate = 25000; Workers = 4; Sensors = 1000 }
    @{ Name = "40k"; Mode = "kafka"; Rate = 40000; Workers = 4; Sensors = 1000 }
)

$Selected = if ($Tier -eq "all") { $AllTiers } else { $AllTiers | Where-Object { $_.Name -eq $Tier } }

$env:MQTT_HOST = $MqttHost
$env:MQTT_PORT = "$MqttPort"
$env:MQTT_TOPIC = $MqttTopic
$env:MQTT_QOS = "$MqttQos"
$env:MQTT_USERNAME = $MqttUsername
$env:MQTT_PASSWORD = $MqttPassword
$env:KAFKA_BOOTSTRAP = $KafkaBootstrap
$env:KAFKA_TOPIC = $KafkaTopic

$Results = @()
Write-Host "=== Starting IoT Stepped Benchmark ($($Selected.Count) tier(s)) ===" -ForegroundColor Cyan
Write-Host "Output directory: $OutDir"

for ($i = 0; $i -lt $Selected.Count; $i++) {
    $t = $Selected[$i]
    $logFile = Join-Path $OutDir "tier_$($t.Name)_$($t.Mode).log"

    Write-Host "`n>>> [$($i + 1)/$($Selected.Count)] Tier '$($t.Name)' | mode=$($t.Mode) | target=$($t.Rate) msg/s | workers=$($t.Workers) | sensors=$($t.Sensors) | duration=${DurationSeconds}s" -ForegroundColor Yellow

    $output = & $PythonBin -u $GeneratorPy `
        --mode $t.Mode `
        --rate $t.Rate `
        --workers $t.Workers `
        --sensors $t.Sensors `
        --duration $DurationSeconds 2>&1

    $output | Tee-Object -FilePath $logFile | Out-Host

    $finishLine = ($output | Select-String -Pattern "\[GEN\] Finished" | Select-Object -Last 1).Line
    $avgRate   = if ($finishLine -match "avg_rate=([0-9,\.]+)")  { $Matches[1].Replace(",", "") } else { "0" }
    $totalSent = if ($finishLine -match "total=([0-9,]+)")       { $Matches[1].Replace(",", "") } else { "0" }
    $anomalies = if ($finishLine -match "anomalies=([0-9,]+)")   { $Matches[1].Replace(",", "") } else { "0" }
    $corrupt   = if ($finishLine -match "corrupt=([0-9,]+)")     { $Matches[1].Replace(",", "") } else { "0" }
    $errors    = if ($finishLine -match "errors=([0-9,]+)")      { $Matches[1].Replace(",", "") } else { "0" }

    $Results += [PSCustomObject]@{
        Tier       = $t.Name
        Mode       = $t.Mode
        TargetRate = $t.Rate
        Workers    = $t.Workers
        Sensors    = $t.Sensors
        Duration   = $DurationSeconds
        AvgRate    = $avgRate
        TotalSent  = $totalSent
        Anomalies  = $anomalies
        Corrupt    = $corrupt
        Errors     = $errors
    }

    if ($i -lt ($Selected.Count - 1) -and $CooldownSeconds -gt 0) {
        Write-Host "--- Cooldown ${CooldownSeconds}s before next tier ---" -ForegroundColor Gray
        Start-Sleep -Seconds $CooldownSeconds
    }
}

$CsvFile = Join-Path $OutDir "summary.csv"
$MdFile  = Join-Path $OutDir "summary.md"

$Results | Export-Csv -Path $CsvFile -NoTypeInformation

$mdLines = @(
    "# IoT Streaming Benchmark Results"
    ""
    "- Run UTC: ``$((Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))``"
    "- MQTT Target: ``${MqttHost}:${MqttPort}`` (topic ``${MqttTopic}``, qos=${MqttQos})"
    "- Kafka Direct Target: ``${KafkaBootstrap}`` (topic ``${KafkaTopic}``)"
    "- Duration per tier: ``${DurationSeconds}s``, Cooldown: ``${CooldownSeconds}s``"
    ""
    "| Tier | Mode | Target (msg/s) | Workers | Sensors | Avg Rate (msg/s) | Total Sent | Anomalies | Corrupt | Errors |"
    "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"
)
foreach ($r in $Results) {
    $mdLines += "| $($r.Tier) | $($r.Mode) | $($r.TargetRate) | $($r.Workers) | $($r.Sensors) | $($r.AvgRate) | $($r.TotalSent) | $($r.Anomalies) | $($r.Corrupt) | $($r.Errors) |"
}
$mdLines | Set-Content -Path $MdFile

Write-Host "`n=== Benchmark Complete ===" -ForegroundColor Green
$Results | Format-Table -AutoSize
Write-Host "Saved CSV: $CsvFile"
Write-Host "Saved MD : $MdFile"
