<#
.SYNOPSIS
  Sanity-check the Prometheus metric names / labels the runner depends on. Run this once, with the
  Docker stack up and a job RUNNING, before trusting Run-Experiment.ps1's scraped numbers.

.EXAMPLE
  ./Test-Metrics.ps1
#>
[CmdletBinding()]
param([string]$Prometheus = 'http://localhost:9090')
$ErrorActionPreference = 'Stop'

function PromInstant([string]$q) {
    $url = "$Prometheus/api/v1/query?query=$([uri]::EscapeDataString($q))"
    (Invoke-RestMethod -Uri $url).data.result
}

$expected = @(
    'flink_taskmanager_Status_JVM_CPU_Load',
    'flink_jobmanager_Status_JVM_CPU_Load',
    'flink_taskmanager_job_task_backPressuredTimeMsPerSecond',
    'flink_taskmanager_job_task_busyTimeMsPerSecond',
    'flink_taskmanager_job_task_idleTimeMsPerSecond',
    'flink_taskmanager_job_task_numRecordsInPerSecond'
)

Write-Host "== metric presence =="
foreach ($m in $expected) {
    $n = @(PromInstant $m).Count   # @(): one series alone has no .Count in PowerShell 5.1
    "{0,-60} {1}" -f $m, ($(if ($n) { "OK ($n series)" } else { "MISSING" }))
}

Write-Host "`n== provenanceLevelScore (name may be scope-prefixed) =="
$lvl = @(PromInstant 'group by (__name__) ({__name__=~".+provenanceLevelScore"})')
if ($lvl.Count) { $lvl | ForEach-Object { "  " + $_.metric.__name__ } } else { "  none found (is a controller job running?)" }

Write-Host "`n== task_name label values (check the window / provenance-process regexes) =="
$tn = @(PromInstant 'group by (task_name) (flink_taskmanager_job_task_busyTimeMsPerSecond)')
if ($tn.Count) { $tn | ForEach-Object { "  " + $_.metric.task_name } } else { "  no task metrics (is a job running?)" }

Write-Host "`n== job_name label values (used to isolate a run) =="
$jn = @(PromInstant 'group by (job_name) (flink_taskmanager_job_task_busyTimeMsPerSecond)')
if ($jn.Count) { $jn | ForEach-Object { "  " + $_.metric.job_name } } else { "  none" }
