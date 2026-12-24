<#
.SYNOPSIS
  Tear down and re-create a clean, empty infrastructure for the adaptive-provenance experiments.

.DESCRIPTION
  DESTRUCTIVE. Runs `docker compose down -v`: this removes every container AND the named
  volumes (`opensearch-data`, `flink-checkpoints`), deleting all Kafka data, all OpenSearch
  indices, and all Flink checkpoints. It then brings the stack back up and provisions a fresh,
  known-good baseline:

    1. docker compose down -v --remove-orphans   (delete containers + data volumes)
    2. docker compose up -d                       (fresh containers)
    3. wait for Kafka / OpenSearch / Flink JM / OpenSearch Dashboards to be reachable
    4. create Kafka topics (input.raw-sensor-reading, output.sensor-anomaly-alert)
    5. apply OpenSearch index templates (deploy/opensearch/index-template.*.json) and
       create the two indices so their mappings are fixed before the first document
    6. create OpenSearch Dashboards index patterns (with the epoch-millis time field)

  Idempotent: safe to re-run. After it finishes the cluster is empty and ready for a job
  submission (see README / src/experiments/adapt-prov/Run-Experiment.ps1) - it does NOT build or submit
  the Flink job.

.PARAMETER Force
  Skip the "this deletes all data" confirmation prompt.

.PARAMETER Partitions
  Partition count for the Kafka topics (default 8, matching pipeline parallelism).

.PARAMETER SkipDashboards
  Do not wait for / create OpenSearch Dashboards index patterns (Dashboards is the slowest
  service to boot; skip it for a faster reset when you only need Kafka + OpenSearch + Flink).

.EXAMPLE
  ./deploy/Reset-Infra.ps1
.EXAMPLE
  ./deploy/Reset-Infra.ps1 -Force -Partitions 8
#>
[CmdletBinding()]
param(
    [switch]$Force,
    [int]$Partitions = 8,
    [switch]$SkipDashboards
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

# deploy/ -> repo root is one level up. All docker compose calls run from the repo root.
$RepoRoot = Split-Path $PSScriptRoot -Parent
Set-Location $RepoRoot

$Flink       = 'http://localhost:8081'
$OpenSearch  = 'http://localhost:9200'
$Dashboards  = 'http://localhost:5601'
$InputTopic  = 'input.raw-sensor-reading'
$OutputTopic = 'output.sensor-anomaly-alert'

# index -> Dashboards time field (epoch-millis date field defined in the index templates)
$IndexPatterns = [ordered]@{
    'sensor-readings.aggregated'         = 'maxTimestamp'
    'sensor-readings.anomaly.provenance' = 'timestamp'
}

function Write-Step([string]$msg) { Write-Host "`n=== $msg ===" -ForegroundColor Cyan }

# Run a scriptblock (a native docker call) with $ErrorActionPreference relaxed, so a native
# command writing progress to stderr can't surface as a terminating NativeCommandError (PS 5.1
# does that if the caller redirects streams). The docker command is written literally inside the
# block (NOT splatted through a parameter), so dash-args like `--create` / `--bootstrap-server`
# reach docker verbatim instead of being (mis)parsed as this function's own parameters.
# Callers check $LASTEXITCODE (a global, so it survives the block) for real failures.
function Invoke-Tolerant([scriptblock]$Block) {
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & $Block } finally { $ErrorActionPreference = $prev }
}

function Wait-Until([string]$label, [scriptblock]$check, [int]$timeoutSec = 180, [int]$everySec = 3) {
    Write-Host -NoNewline "  waiting for $label "
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        $ok = $false
        try { $ok = [bool](& $check) } catch { $ok = $false }
        if ($ok) { Write-Host " ready" -ForegroundColor Green; return }
        Write-Host -NoNewline '.'
        Start-Sleep -Seconds $everySec
    }
    throw "$label did not become ready within ${timeoutSec}s"
}

# --- 1. Destroy -----------------------------------------------------------------------------------
if (-not $Force) {
    Write-Host "This will DELETE all containers and data volumes (Kafka, OpenSearch, Flink checkpoints)." -ForegroundColor Yellow
    $answer = Read-Host "Type 'yes' to continue"
    if ($answer -ne 'yes') { Write-Host "Aborted."; exit 1 }
}

Write-Step "Tearing down stack + volumes (docker compose down -v)"
Invoke-Tolerant { & docker compose down -v --remove-orphans }
if ($LASTEXITCODE -ne 0) { throw "docker compose down failed ($LASTEXITCODE)" }

# --- 2. Bring up ----------------------------------------------------------------------------------
Write-Step "Starting fresh stack (docker compose up -d)"
Invoke-Tolerant { & docker compose up -d }
if ($LASTEXITCODE -ne 0) { throw "docker compose up failed ($LASTEXITCODE)" }

# --- 3. Readiness ---------------------------------------------------------------------------------
Write-Step "Waiting for services"
Wait-Until 'Kafka broker' {
    & docker exec level-control-kafka-broker kafka-topics --bootstrap-server localhost:9092 --list *> $null
    $LASTEXITCODE -eq 0
}
Wait-Until 'OpenSearch' {
    $h = Invoke-RestMethod -Uri "$OpenSearch/_cluster/health" -TimeoutSec 5
    $h.status -in @('green', 'yellow')
}
Wait-Until 'Flink JobManager' {
    (Invoke-WebRequest -Uri "$Flink/overview" -UseBasicParsing -TimeoutSec 5).StatusCode -eq 200
}
if (-not $SkipDashboards) {
    Wait-Until 'OpenSearch Dashboards' {
        (Invoke-WebRequest -Uri "$Dashboards/api/status" -UseBasicParsing -TimeoutSec 5).StatusCode -eq 200
    } 300 5
}

# --- 4. Kafka topics ------------------------------------------------------------------------------
Write-Step "Creating Kafka topics ($Partitions partitions)"
foreach ($t in @($InputTopic, $OutputTopic)) {
    Invoke-Tolerant {
        & docker exec level-control-kafka-broker kafka-topics --bootstrap-server localhost:9092 `
            --create --if-not-exists --topic $t --partitions $Partitions --replication-factor 1
    }
    if ($LASTEXITCODE -ne 0) { throw "creating topic '$t' failed ($LASTEXITCODE)" }
}
# Verify the topics actually exist (a silent no-op would otherwise slip through).
$existing = Invoke-Tolerant { & docker exec level-control-kafka-broker kafka-topics --bootstrap-server localhost:9092 --list }
foreach ($t in @($InputTopic, $OutputTopic)) {
    if ($existing -contains $t) { Write-Host "  topic: $t  ok" }
    else { throw "topic '$t' was not created (broker not ready?)" }
}

# --- 5. OpenSearch index templates + indices ------------------------------------------------------
Write-Step "Applying OpenSearch index templates + creating indices"
$templateFiles = Get-ChildItem -Path (Join-Path $PSScriptRoot 'opensearch') -Filter 'index-template.*.json'
foreach ($f in $templateFiles) {
    $body      = Get-Content -LiteralPath $f.FullName -Raw
    $obj       = $body | ConvertFrom-Json
    $indexName = $obj.index_patterns[0]
    Invoke-RestMethod -Method Put -Uri "$OpenSearch/_index_template/$indexName" `
        -ContentType 'application/json' -Body $body | Out-Null
    Write-Host "  template: $indexName  (from $($f.Name))"

    # Create the (empty) index now so its mapping is fixed before the first document lands.
    try {
        Invoke-RestMethod -Method Put -Uri "$OpenSearch/$indexName" -TimeoutSec 15 | Out-Null
        Write-Host "  index:    $indexName  created"
    } catch {
        # 400 resource_already_exists_exception is fine on a re-run; anything else is a real failure.
        $errorBody = $null
        if ($_.ErrorDetails) { $errorBody = $_.ErrorDetails.Message }
        if ($errorBody -match 'resource_already_exists_exception') {
            Write-Host "  index:    $indexName  (already exists)" -ForegroundColor DarkGray
        } else {
            throw "creating index '$indexName' failed: $($_.Exception.Message)"
        }
    }
}

# --- 6. OpenSearch Dashboards index patterns ------------------------------------------------------
if (-not $SkipDashboards) {
    Write-Step "Creating OpenSearch Dashboards index patterns"
    foreach ($idx in $IndexPatterns.Keys) {
        $timeField = $IndexPatterns[$idx]
        $payload   = @{ attributes = @{ title = $idx; timeFieldName = $timeField } } | ConvertTo-Json -Compress
        try {
            Invoke-RestMethod -Method Post -Uri "$Dashboards/api/saved_objects/index-pattern/$idx`?overwrite=true" `
                -Headers @{ 'osd-xsrf' = 'true' } -ContentType 'application/json' -Body $payload | Out-Null
            Write-Host "  index-pattern: $idx  (time field: $timeField)"
        } catch {
            Write-Warning "  index-pattern $idx failed: $($_.Exception.Message)"
        }
    }
}

# --- Done -----------------------------------------------------------------------------------------
Write-Step "Fresh infrastructure ready"
Write-Host @"
  Kafka broker      localhost:9092   (internal: kafka-broker:29092)
  Kafka UI          http://localhost:8080
  OpenSearch        $OpenSearch
  OS Dashboards     $Dashboards
  Flink JobManager  $Flink
  Prometheus        http://localhost:9090
  Grafana           http://localhost:3000  (admin/admin)

  Topics:  $InputTopic, $OutputTopic
  Indices: $($IndexPatterns.Keys -join ', ')

  Next: build + submit a job (see README) or run src/experiments/adapt-prov/Run-Experiment.ps1.
"@ -ForegroundColor Green
