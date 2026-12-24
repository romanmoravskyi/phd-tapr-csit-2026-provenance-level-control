<#
.SYNOPSIS
  Calibrate the Toxiproxy latency toxic: find the delay at which the sink actually becomes the bottleneck.

.DESCRIPTION
  The stall may be too weak or too strong. An initial guess of 200-500 ms was measured on the cluster
  (2026-07-15) and is FAR too weak: at parallelism 8 each subtask emits only ~800 docs per 60 s window
  => ~9 bulk requests of 100, so a 400 ms delay blocks the sink for ~3.6 s per 60 s window - about 6%
  backpressure, i.e. none. Backpressure only binds when per-window sink blocking approaches the window
  period itself.

  This script runs ONE job under ONE continuous load and steps the latency through a ladder, sampling the
  backpressure/CPU response at each step. That is far cheaper than one A/B/C run per candidate value, and
  it produces the latency-vs-saturation curve the threshold sensitivity analysis wants anyway.

  Uses full-provenance on purpose: the level is pinned at DETAILED, so no controller reacts and the
  measured saturation is a pure function of the throttle.

.EXAMPLE
  ./Calibrate-SinkThrottle.ps1 -LatencyLadder 0,1000,3000,6000,10000 -StepMinutes 3
#>
[CmdletBinding()]
param(
    [ValidateSet('adaptive-provenance','backpressure-provenance','full-provenance','no-provenance')]
    [string]$JobType = 'full-provenance',
    [int[]]$LatencyLadder = @(0, 1000, 3000, 6000, 10000),
    [int]$StepMinutes = 3,

    [int]$Sensors = 5000,
    [int]$Rps = 15000,
    [int]$AnomalyOffsetMin = 1,
    [double]$AnomalyShare = 0.3,
    [int]$Parallelism = 8,

    [string]$FlinkRest  = 'http://localhost:8081',
    [string]$Prometheus = 'http://localhost:9090',
    [string]$OpenSearch = 'http://localhost:9200',
    [string]$KafkaBootstrapHost = 'localhost:9092',
    [string]$KafkaContainer = 'level-control-kafka-broker',

    [string]$Jar = 'src/jobs/sensor-reading-anomaly-detection-job/target/sensor-reading-anomaly-detection-job-csit-2026.jar',
    [string]$EntryClass = 'org.romanmoravskyi.phd.JobRunner',
    [string]$OutDir = '',
    # Campaign folder under the study, e.g. 2026-07-15-sinkthrottle. Artefacts land in
    # <results>/ctrl-signal/<Campaign>/ instead of loose in the study folder. Empty writes into the study
    # folder itself; -OutDir overrides both.
    [string]$Campaign = '',
    [int]$SettleSeconds = 20
)

$ErrorActionPreference = 'Stop'
$RepoRoot = Split-Path (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent) -Parent

# Artefacts are sorted by study (see shared/OutputPaths.ps1); -OutDir still wins if given.
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/OutputPaths.ps1')
$OutDir = Resolve-ExperimentOutDir -Study 'ctrl-signal' -Campaign $Campaign -Explicit $OutDir
Set-Location $RepoRoot
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/ExperimentCommon.ps1')

$ThrottleScript = Join-Path $RepoRoot 'deploy/Set-SinkThrottle.ps1'
# Each step skips its first minute before measuring (so the previous setting's window burst does not bleed
# in), so a 1-minute step leaves an empty scrape window. Require >= 2.
if ($StepMinutes -lt 2) { throw "StepMinutes must be >= 2 (the first minute of each step is discarded)." }
$TotalMinutes = $LatencyLadder.Count * $StepMinutes

$stamp   = (Get-Date -Format 'yyyyMMddTHHmmssZ')
$runId   = "$stamp-cal"
$jobName = "URD-$JobType-$runId"
$promJob = ConvertTo-PromLabel $jobName

Write-Host "=== latency calibration sweep ==="
Write-Host "  job    : $JobType   ladder: $($LatencyLadder -join ', ') ms   step: ${StepMinutes}m   total: ${TotalMinutes}m"

& dotnet build -c Release (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/load-driver') --nologo -v q | Out-Null
if ($LASTEXITCODE -ne 0) { throw "load driver build failed" }

& $ThrottleScript -Register | Out-Null
& $ThrottleScript -Off | Out-Null

$jarId = Upload-Jar $Jar
$programArgs = Get-ProgramArgs $JobType $runId @{
    'sink.opensearch.hostname'   = 'toxiproxy'
    'sink.opensearch.port'       = '9201'
    'sink.opensearch.batch.size' = '100'
}
Reset-KafkaOffsets 'sensor-reading-processor' 'input.raw-sensor-reading'
$jobId = Submit-Job $jarId $programArgs
Write-Host "  submitted jobId=$jobId"

$rows = @()
try {
    Wait-JobRunning $jobId | Out-Null
    Start-Sleep -Seconds $SettleSeconds

    $outDirFull = (Resolve-Path $OutDir).Path
    $driverProject = '"{0}"' -f (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/load-driver')   # quoted: the path may have spaces
    $driver = Start-Process -FilePath 'dotnet' -NoNewWindow -PassThru `
        -RedirectStandardOutput (Join-Path $outDirFull "calib-$stamp.driver.out") `
        -RedirectStandardError  (Join-Path $outDirFull "calib-$stamp.driver.err") `
        -ArgumentList @('run','-c','Release','--project',$driverProject,'--no-build','--',
            '--scenario','steady','--sensors',$Sensors,'--rps',$Rps,'--minutes',$TotalMinutes,
            '--anomaly-offset-min',$AnomalyOffsetMin,'--anomaly-share',$AnomalyShare,'--bootstrap',$KafkaBootstrapHost)
    $null = $driver.Handle   # PowerShell 5.1 returns an empty ExitCode later unless the handle was read once

    foreach ($latency in $LatencyLadder) {
        if ($latency -le 0) { & $ThrottleScript -Off | Out-Null } else { & $ThrottleScript -On -LatencyMs $latency | Out-Null }
        $stepStart = Get-Date
        Write-Host ("  [{0}] latency={1,6} ms  ({2} min)" -f (Get-Date -Format 'HH:mm:ss'), $latency, $StepMinutes)
        Start-Sleep -Seconds ($StepMinutes * 60)
        $stepEnd = Get-Date

        # skip the first minute of each step so the previous setting's window burst does not bleed in
        $measureFrom = $stepStart.AddSeconds(60)
        $q = @{
            bp_max_ms      = "max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name=`"$promJob`",task_name!~`".*[Ww]indow.*|.*control.source.*`"})"
            bp_window_ms   = "max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name=`"$promJob`",task_name=~`".*[Ww]indow.*`"})"
            busy_window_ms = "avg(flink_taskmanager_job_task_busyTimeMsPerSecond{job_name=`"$promJob`",task_name=~`".*[Ww]indow.*`"})"
            cpu_tm_pct     = 'avg(flink_taskmanager_Status_JVM_CPU_Load) * 100'
            throughput_rps = "sum(flink_taskmanager_job_task_numRecordsInPerSecond{job_name=`"$promJob`",task_name=~`".*[Ww]indow.*`"})"
        }
        $row = [ordered]@{ latency_ms = $latency }
        foreach ($k in @('bp_max_ms','bp_window_ms','busy_window_ms','cpu_tm_pct','throughput_rps')) {
            $row[$k] = [math]::Round((Get-Mean (Get-SeriesValues (Invoke-PromRange $q[$k] $measureFrom $stepEnd))), 1)
        }
        # saturation is what the controller actually thresholds on (bp ratio in [0,1])
        $row['saturation'] = [math]::Round($row['bp_max_ms'] / 1000.0, 3)
        $rows += [pscustomobject]$row
        $row.GetEnumerator() | ForEach-Object { "      {0,-15} {1}" -f $_.Key, $_.Value } | Write-Host
    }

    $driver.WaitForExit()
    if ($driver.ExitCode -ne 0) { Write-Warning "load driver exited $($driver.ExitCode)" }
}
finally {
    try { & $ThrottleScript -Off | Out-Null } catch {}
    Cancel-Job $jobId
    Wait-JobTerminal $jobId
}

$csv = Join-Path $OutDir "calibration-latency-$stamp.csv"
$rows | Export-Csv -Path $csv -NoTypeInformation -Encoding utf8
Write-Host "`n=== latency -> saturation curve ==="
$rows | Format-Table -AutoSize | Out-String | Write-Host
Write-Host "thresholds: toSummary=0.30  toNone=0.50"
Write-Host "Wrote $csv"
