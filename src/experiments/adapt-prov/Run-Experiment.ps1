<#
.SYNOPSIS
  Automated experiment runner for the adaptive-provenance experiments. Submits a Flink job, drives the
  load generator, cancels the job, and scrapes Prometheus for the run window into a CSV row.

.DESCRIPTION
  One invocation = one (job type x duration) cell, repeated -Reps times. Each rep:
    1. (once) upload the shaded jar to the Flink JobManager REST API.
    2. submit the job with a known --run.id  => Flink job name "URD-<jobType>-<runId>", which becomes
       the Prometheus  job_name  label, so every metric can be filtered to exactly this run.
    3. wait until the job is RUNNING.
    4. run the headless load driver (blocks for the run duration).
    5. cancel the job.
    6. query Prometheus  query_range  over [start,end] and write one CSV row (+ raw JSON of the series).

  Steady workload, sequential runs.

.EXAMPLE
  ./Run-Experiment.ps1 -JobType backpressure-provenance -Minutes 3 -Reps 1

.NOTES
  Requires: the Docker stack up (Flink 8081, Prometheus 9090, Kafka 9092), the shaded jar built,
  and the .NET SDK (for the load driver). PromQL metric names are in $Queries below - verify them
  against the live Prometheus the first time (see ../shared/Test-Metrics.ps1).
#>
[CmdletBinding()]
param(
    [ValidateSet('adaptive-provenance','backpressure-provenance','full-provenance','no-provenance')]
    [string]$JobType = 'backpressure-provenance',
    [int]$Minutes = 3,
    [int]$Reps = 1,
    [int]$Sensors = 5000,
    [int]$Rps = 15000,
    [int]$AnomalyOffsetMin = 1,
    [double]$AnomalyShare = 0.3,
    [int]$Parallelism = 8,

    [string]$FlinkRest  = 'http://localhost:8081',
    [string]$Prometheus = 'http://localhost:9090',
    [string]$KafkaBootstrapHost = 'localhost:9092',   # the load driver runs on the host
    [string]$KafkaContainer = 'level-control-kafka-broker',

    [string]$Jar = 'src/jobs/sensor-reading-anomaly-detection-job/target/sensor-reading-anomaly-detection-job-csit-2026.jar',
    [string]$EntryClass = 'org.romanmoravskyi.phd.JobRunner',
    [string]$OutDir = '',
    # Campaign folder under the study, e.g. 2026-06-01-fourway. Artefacts land in
    # <results>/adapt-prov/<Campaign>/ instead of loose in the study folder. Empty writes into the study
    # folder itself; -OutDir overrides both.
    [string]$Campaign = '',

    [int]$SettleSeconds = 20,   # let metrics flush after the job goes RUNNING before the load starts
    [switch]$KeepJobOnError
)

$ErrorActionPreference = 'Stop'
# src/experiments/adapt-prov -> repo root is three levels up
$RepoRoot = Split-Path (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent) -Parent

# Artefacts are sorted by study (see shared/OutputPaths.ps1); -OutDir still wins if given.
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/OutputPaths.ps1')
$OutDir = Resolve-ExperimentOutDir -Study 'adapt-prov' -Campaign $Campaign -Explicit $OutDir
Set-Location $RepoRoot

# --- Prometheus queries (VERIFY names against live Prometheus on first run) -----------------------
# {JOB} is replaced with the Flink job name so task-scoped series isolate to this run. JVM CPU is
# taskmanager-scoped (no job_name), so it relies on the time window - fine for sequential runs.
#
# Flink's Prometheus reporter SANITIZES label values ('-' -> '_'), so job_name is "URD_<type>_<runId>"
# and task_name is "sensor_reading_provenance_process_function". Hyphenated selectors match nothing and
# scrape NaN silently, which is why {JOB} goes through ConvertTo-PromLabel and the task_name regexes are
# written with '_'. (The label values were checked against live Prometheus.)
#
$Queries = [ordered]@{
    cpu_tm_pct       = 'avg(flink_taskmanager_Status_JVM_CPU_Load) * 100'
    cpu_jm_pct       = 'avg(flink_jobmanager_Status_JVM_CPU_Load) * 100'
    heap_tm_pct      = 'avg(flink_taskmanager_Status_JVM_Memory_Heap_Used / flink_taskmanager_Status_JVM_Memory_Heap_Max) * 100'
    backpressure_ms  = 'avg(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name="{JOB}",task_name=~".*provenance_process.*"})'
    busy_ms          = 'avg(flink_taskmanager_job_task_busyTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    idle_ms          = 'avg(flink_taskmanager_job_task_idleTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    throughput_rps   = 'sum(flink_taskmanager_job_task_numRecordsInPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
}
# The provenance-level gauge (DETAILED=2/SUMMARY=1/NONE=0) - fetched raw so we can also count switches.
$LevelQuery = 'max({__name__=~".+provenanceLevelScore",job_name="{JOB}"})'

# Shared machinery (jar upload, submit/wait/cancel, load driver, Prometheus scraping, program args).
# Lives in one file so Run-SinkThrottle.ps1 drives jobs through exactly this code path rather than a fork.
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/ExperimentCommon.ps1')

function Get-LevelStats([string]$jobName, [datetime]$start, [datetime]$end) {
    $q = $LevelQuery.Replace('{JOB}', (ConvertTo-PromLabel $jobName))
    $res = Invoke-PromRange $q $start $end
    # single series expected (control source is parallelism 1)
    $seq = @()
    foreach ($series in $res) { foreach ($pt in $series.values) { $seq += [double]$pt[1] } }
    if ($seq.Count -eq 0) { return @{ mean = [double]::NaN; switches = [double]::NaN; pctDetailed = [double]::NaN; pctSummary = [double]::NaN; pctNone = [double]::NaN } }
    $switches = 0
    for ($i = 1; $i -lt $seq.Count; $i++) { if ($seq[$i] -ne $seq[$i-1]) { $switches++ } }
    $n = $seq.Count
    return @{
        mean        = ($seq | Measure-Object -Average).Average
        switches    = $switches
        pctDetailed = 100.0 * (($seq | Where-Object { $_ -eq 2 }).Count) / $n
        pctSummary  = 100.0 * (($seq | Where-Object { $_ -eq 1 }).Count) / $n
        pctNone     = 100.0 * (($seq | Where-Object { $_ -eq 0 }).Count) / $n
    }
}

# --- main -----------------------------------------------------------------------------------------
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$stamp   = (Get-Date -Format 'yyyyMMddTHHmmssZ')
$csvPath = Join-Path $OutDir "results-$JobType-$stamp.csv"

$jarId = Upload-Jar $Jar
$rows  = @()

for ($rep = 1; $rep -le $Reps; $rep++) {
    $runId   = "$stamp-r$rep"
    $jobName = "URD-$JobType-$runId"
    Write-Host "`n=== rep $rep/$Reps  jobName=$jobName ==="

    Reset-KafkaOffsets 'sensor-reading-processor' 'input.raw-sensor-reading'
    $programArgs = Get-ProgramArgs $JobType $runId
    $jobId = Submit-Job $jarId $programArgs
    Write-Host "  submitted jobId=$jobId"

    try {
        Wait-JobRunning $jobId
        Write-Host "  RUNNING; settling ${SettleSeconds}s"
        Start-Sleep -Seconds $SettleSeconds

        $start = Get-Date
        $dropped = Invoke-LoadDriver $Minutes
        $end = Get-Date
    }
    finally {
        if (-not $KeepJobOnError) { Cancel-Job $jobId; Wait-JobTerminal $jobId }
    }

    # pad the scrape window's tail so the final 5s-step sample is included (metrics lag the run slightly)
    $scrapeEnd = $end.AddSeconds(5)
    Write-Host "  scraping Prometheus [$($start.ToString('o')) .. $($scrapeEnd.ToString('o'))]"
    $row = [ordered]@{
        job_type = $JobType; rep = $rep; run_id = $runId; job_name = $jobName; job_id = $jobId
        minutes = $Minutes; rps = $Rps; sensors = $Sensors
        start_utc = $start.ToUniversalTime().ToString('o'); end_utc = $end.ToUniversalTime().ToString('o')
    }
    $promJob = ConvertTo-PromLabel $jobName
    foreach ($name in $Queries.Keys) {
        $q = $Queries[$name].Replace('{JOB}', $promJob)
        $samples = @(Get-SeriesValues (Invoke-PromRange $q $start $scrapeEnd))
        $row[$name] = [math]::Round((Get-Mean $samples), 3)
        # The 'AVG' panels of the Grafana dashboard show the last sample of the time range, not the mean.
        # Keep both for CPU and heap, so that the two can be compared.
        if ($name -in @('cpu_tm_pct', 'heap_tm_pct')) {
            $last = if ($samples.Count -gt 0) { $samples[$samples.Count - 1] } else { [double]::NaN }
            $row[($name -replace '_pct$', '_last_pct')] = [math]::Round($last, 3)
        }
    }
    $lvl = Get-LevelStats $jobName $start $scrapeEnd
    $row['prov_level_mean']   = [math]::Round($lvl.mean, 3)
    $row['prov_switches']     = $lvl.switches
    $row['pct_detailed']      = [math]::Round($lvl.pctDetailed, 1)
    $row['pct_summary']       = [math]::Round($lvl.pctSummary, 1)
    $row['pct_none']          = [math]::Round($lvl.pctNone, 1)
    # record the driver's drop count so a stalled run is distinguishable in the CSV, not just by a low rate
    $row['dropped']  = $dropped
    $row['degraded'] = [bool]($dropped -gt 0)
    if ($dropped -gt 0) { Write-Warning "rep $rep produced a DEGRADED run: $dropped record(s) dropped (Local_QueueFull) - throughput is not representative" }

    $rows += [pscustomobject]$row
    $row.GetEnumerator() | ForEach-Object { "    {0,-16} {1}" -f $_.Key, $_.Value } | Write-Host
}

$rows | Export-Csv -Path $csvPath -NoTypeInformation -Encoding utf8
Write-Host "`nWrote $($rows.Count) row(s) -> $csvPath"
