<#
.SYNOPSIS
  Four-way comparison with repetitions: no-provenance / full-provenance / adaptive (CPU+heap) /
  backpressure, on the IDENTICAL steady workload, with mean +/- SD.

.DESCRIPTION
  Reports the mean and the standard deviation over the repetitions of each job type. It compares whole
  controllers: the two adaptive variants differ in the signal, the poll period and the thresholds.

  On this steady workload the pipeline keeps up, so there is no backpressure. The backpressure controller
  therefore holds DETAILED and costs about as much as full provenance. The CPU and heap controller lowers
  the level on short CPU spikes and costs less.

  Uses ExperimentCommon.ps1 (the same code path as Run-Experiment.ps1 / Run-SinkThrottle.ps1), with a Kafka
  consumer-group reset to the log tip before every run, so a rep that ends with lag cannot replay into the
  next. Reps are INTERLEAVED (rep1: all 4 types,
  rep2: all 4 types, ...) so any slow machine drift is spread across types rather than aliased into one.

.EXAMPLE
  ./src/experiments/ctrl-signal/Run-FourWay.ps1 -Minutes 30 -Reps 3
#>
[CmdletBinding()]
param(
    [int]$Minutes = 30,
    [int]$Reps = 3,
    [string[]]$JobTypes = @('no-provenance','full-provenance','adaptive-provenance','backpressure-provenance'),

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
    [string]$AlertTopic = 'output.sensor-anomaly-alert',
    [string]$SourceTopic = 'input.raw-sensor-reading',
    [string]$SourceGroup = 'sensor-reading-processor',

    [string]$Jar = 'src/jobs/sensor-reading-anomaly-detection-job/target/sensor-reading-anomaly-detection-job-csit-2026.jar',
    [string]$EntryClass = 'org.romanmoravskyi.phd.JobRunner',
    [string]$OutDir = '',
    # Campaign folder under the study, e.g. 2026-07-16-fourway-30m. Artefacts land in
    # <results>/ctrl-signal/<Campaign>/ instead of loose in the study folder. Empty writes into the study
    # folder itself; -OutDir overrides both.
    [string]$Campaign = '',

    [int]$SettleSeconds = 20,
    [switch]$KeepJobOnError
)

$ErrorActionPreference = 'Stop'
$RepoRoot = Split-Path (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent) -Parent

# Artefacts are sorted by study (see shared/OutputPaths.ps1); -OutDir still wins if given.
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/OutputPaths.ps1')
$OutDir = Resolve-ExperimentOutDir -Study 'ctrl-signal' -Campaign $Campaign -Explicit $OutDir
Set-Location $RepoRoot
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/ExperimentCommon.ps1')

# --- Kafka and OpenSearch counters ------------------------------------------------------------------
function Get-ConsumerLag([string]$group) {
    $raw = Invoke-Native { docker exec $KafkaContainer kafka-consumer-groups --bootstrap-server kafka-broker:29092 `
        --group $group --describe }
    $lag = 0L
    foreach ($line in $raw) {
        $cols = ("$line" -split '\s+') | Where-Object { $_ -ne '' }
        if ($cols.Count -ge 6 -and $cols[0] -eq $group) {
            $v = 0L; if ([int64]::TryParse($cols[5], [ref]$v)) { $lag += $v }
        }
    }
    return $lag
}
function Get-KafkaEndOffsetSum([string]$topic) {
    $raw = Invoke-Native { docker exec $KafkaContainer kafka-run-class kafka.tools.GetOffsetShell `
        --broker-list kafka-broker:29092 --topic $topic --time -1 }
    $sum = 0L
    foreach ($line in $raw) {
        $parts = "$line".Split(':'); $v = 0L
        if ($parts.Count -ge 3 -and [int64]::TryParse($parts[2].Trim(), [ref]$v)) { $sum += $v }
    }
    return $sum
}
function Get-OsCount([string]$index) {
    try { return [int64](Invoke-RestMethod "$OpenSearch/$index/_count").count } catch { return -1 }
}

# PS 5.1's Export-Csv derives its column set from the FIRST object only. A FAILED rep row carries a subset
# of the columns, so if it lands first it would truncate every later ok row's metrics on disk. Export via
# the UNION of all rows' property names so every row keeps every column regardless of ordering.
function Export-RowsCsv($rows, [string]$path) {
    $cols = @($rows | ForEach-Object { $_.PSObject.Properties.Name } | Select-Object -Unique)
    $rows | Select-Object $cols | Export-Csv -Path $path -NoTypeInformation -Encoding utf8
}

# --- metrics (hyphen-safe selectors). NOTE: column semantics are NOT identical to Run-Experiment.ps1 -
# bp_max_ms is the worst NON-TERMINAL vertex (Run-SinkThrottle's bp_max_ms), not Run-Experiment's
# provenance-process avg, and heap_used_mb is carried instead of idle_ms. Do not cross-aggregate the
# `backpressure_ms` column of old results-*.csv with this file's bp_max_ms. ---------------------------
$Queries = [ordered]@{
    cpu_tm_pct       = 'avg(flink_taskmanager_Status_JVM_CPU_Load) * 100'
    cpu_jm_pct       = 'avg(flink_jobmanager_Status_JVM_CPU_Load) * 100'
    heap_used_mb     = 'avg(flink_taskmanager_Status_JVM_Memory_Heap_Used) / 1024 / 1024'
    bp_max_ms        = 'max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name="{JOB}",task_name!~".*[Ww]indow.*|.*control.source.*"})'
    busy_ms          = 'avg(flink_taskmanager_job_task_busyTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    throughput_rps   = 'sum(flink_taskmanager_job_task_numRecordsInPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
}
$LevelQuery = 'max({__name__=~".+provenanceLevelScore",job_name="{JOB}"})'

function Get-LevelStats([string]$jobName, [datetime]$start, [datetime]$end) {
    $q = $LevelQuery.Replace('{JOB}', (ConvertTo-PromLabel $jobName))
    $res = Invoke-PromRange $q $start $end
    $seq = @()
    foreach ($series in $res) { foreach ($pt in $series.values) { $d = 0.0; if ([double]::TryParse([string]$pt[1], [ref]$d) -and -not [double]::IsNaN($d)) { $seq += $d } } }
    if ($seq.Count -eq 0) { return @{ mean=[double]::NaN; switches=[double]::NaN; pctDetailed=[double]::NaN; pctSummary=[double]::NaN; pctNone=[double]::NaN } }
    $switches = 0; for ($i=1; $i -lt $seq.Count; $i++) { if ($seq[$i] -ne $seq[$i-1]) { $switches++ } }
    $n = $seq.Count
    return @{
        mean=($seq | Measure-Object -Average).Average; switches=$switches
        pctDetailed=100.0*(($seq | Where-Object { $_ -eq 2 }).Count)/$n
        pctSummary =100.0*(($seq | Where-Object { $_ -eq 1 }).Count)/$n
        pctNone    =100.0*(($seq | Where-Object { $_ -eq 0 }).Count)/$n
    }
}

# --- main -------------------------------------------------------------------------------------------
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$stamp   = (Get-Date -Format 'yyyyMMddTHHmmssZ')
$csvPath = Join-Path $OutDir "fourway-$Minutes`m-$stamp.csv"
$aggPath = Join-Path $OutDir "fourway-$Minutes`m-$stamp.agg.csv"

Write-Host "=== four-way comparison ==="
Write-Host "  job types : $($JobTypes -join ', ')"
Write-Host "  matrix    : $($JobTypes.Count) types x $Reps reps x ${Minutes}m  (interleaved)"
Write-Host "  workload  : steady ${Rps} rps, ${Sensors} sensors, anomalyShare=$AnomalyShare offset=$AnomalyOffsetMin"
Write-Host "  per-rep CSV: $csvPath`n"

$jarId = Upload-Jar $Jar

# Pre-build the load driver so the first rep's `dotnet run` (via Invoke-LoadDriver) does not fold build/
# restore time into the measured scrape window as tens of seconds of zero-load samples.
Write-Host "-- building load driver"
& dotnet build -c Release (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/load-driver') --nologo -v q | Out-Null
if ($LASTEXITCODE -ne 0) { throw "load driver build failed" }

$rows = @()
$total = $JobTypes.Count * $Reps
$k = 0

foreach ($rep in 1..$Reps) {
    foreach ($JobType in $JobTypes) {
        $k++
        $runId   = "$stamp-$JobType-r$rep"
        $jobName = "URD-$JobType-$runId"
        Write-Host ("`n=== [{0}/{1}] {2}  rep {3}/{4}  jobName={5} ===" -f $k, $total, $JobType, $rep, $Reps, $jobName)

        Reset-KafkaOffsets $SourceGroup $SourceTopic
        $kafkaBefore = Get-KafkaEndOffsetSum $AlertTopic
        $osProvBefore = Get-OsCount 'sensor-readings.anomaly.provenance'
        $osAggBefore  = Get-OsCount 'sensor-readings.aggregated'

        $programArgs = Get-ProgramArgs $JobType $runId
        $jobId = Submit-Job $jarId $programArgs
        Write-Host "  submitted jobId=$jobId"

        $runFailed = $false; $dropped = 0; $start = $null; $end = $null
        try {
            Wait-JobRunning $jobId | Out-Null
            Write-Host "  RUNNING; settling ${SettleSeconds}s"
            Start-Sleep -Seconds $SettleSeconds
            $start = Get-Date
            $dropped = Invoke-LoadDriver $Minutes
            $end = Get-Date
        }
        catch { $runFailed = $true; Write-Warning "run FAILED: $_" }
        finally {
            if (-not ($KeepJobOnError -and $runFailed)) {
                Cancel-Job $jobId
                Wait-JobTerminal $jobId   # free the 8 slots + stop offset commits before the next rep
            }
        }

        if ($runFailed -or $null -eq $start) {
            $rows += [pscustomobject]@{ job_type=$JobType; rep=$rep; run_id=$runId; status='FAILED' }
            Export-RowsCsv $rows $csvPath
            continue
        }

        Start-Sleep -Seconds 8   # let the last scrape land + sinks flush
        $endLag = Get-ConsumerLag $SourceGroup
        $kafkaAfter = Get-KafkaEndOffsetSum $AlertTopic
        $osProvAfter = Get-OsCount 'sensor-readings.anomaly.provenance'
        $osAggAfter  = Get-OsCount 'sensor-readings.aggregated'

        $scrapeEnd = $end.AddSeconds(5)
        Write-Host "  scraping Prometheus [$($start.ToString('o')) .. $($scrapeEnd.ToString('o'))]"
        $promJob = ConvertTo-PromLabel $jobName
        $row = [ordered]@{
            job_type=$JobType; rep=$rep; run_id=$runId; job_name=$jobName; job_id=$jobId; status='ok'
            minutes=$Minutes; rps=$Rps; sensors=$Sensors; anomaly_share=$AnomalyShare
            start_utc=$start.ToUniversalTime().ToString('o'); end_utc=$end.ToUniversalTime().ToString('o')
        }
        foreach ($name in $Queries.Keys) {
            $q = $Queries[$name].Replace('{JOB}', $promJob)
            $row[$name] = [math]::Round((Get-Mean (Get-SeriesValues (Invoke-PromRange $q $start $scrapeEnd))), 3)
        }
        $lvl = Get-LevelStats $jobName $start $scrapeEnd
        $row['prov_level_mean'] = [math]::Round($lvl.mean, 3)
        $row['prov_switches']   = $lvl.switches
        $row['pct_detailed']    = [math]::Round($lvl.pctDetailed, 1)
        $row['pct_summary']     = [math]::Round($lvl.pctSummary, 1)
        $row['pct_none']        = [math]::Round($lvl.pctNone, 1)
        $row['kafka_alerts']    = ($kafkaAfter - $kafkaBefore)
        $row['os_prov_docs']    = $(if ($osProvBefore -lt 0 -or $osProvAfter -lt 0) { -1 } else { $osProvAfter - $osProvBefore })
        $row['os_agg_docs']     = $(if ($osAggBefore -lt 0 -or $osAggAfter -lt 0) { -1 } else { $osAggAfter - $osAggBefore })
        $row['end_consumer_lag']= $endLag
        $row['dropped']         = $dropped
        $row['degraded']        = [bool]($dropped -gt 0)
        if ($dropped -gt 0) { Write-Warning "DEGRADED rep: $dropped record(s) dropped (Local_QueueFull) - throughput not representative" }

        $rows += [pscustomobject]$row
        Export-RowsCsv $rows $csvPath   # persist after every rep (union schema: FAILED rows never truncate)
        $row.GetEnumerator() | ForEach-Object { "    {0,-18} {1}" -f $_.Key, $_.Value } | Write-Host
    }
}

# --- aggregate: mean +/- SD per job type ------------------------------------------------------------
function MeanSd($vals) {
    $v = @($vals | Where-Object { $_ -ne $null -and -not [double]::IsNaN([double]$_) } | ForEach-Object { [double]$_ })
    if ($v.Count -eq 0) { return @{ mean=[double]::NaN; sd=[double]::NaN; n=0 } }
    $m = ($v | Measure-Object -Average).Average
    $sd = if ($v.Count -gt 1) { [math]::Sqrt((($v | ForEach-Object { ($_-$m)*($_-$m) }) | Measure-Object -Sum).Sum / ($v.Count-1)) } else { 0.0 }
    return @{ mean=$m; sd=$sd; n=$v.Count }
}
$aggCols = @('cpu_tm_pct','cpu_jm_pct','heap_used_mb','throughput_rps','bp_max_ms','busy_ms','prov_level_mean','pct_none','end_consumer_lag','kafka_alerts')
$agg = @()
foreach ($JobType in $JobTypes) {
    $ok = $rows | Where-Object { $_.job_type -eq $JobType -and $_.status -eq 'ok' }
    $a = [ordered]@{ job_type=$JobType; reps_ok=@($ok).Count }
    foreach ($c in $aggCols) {
        $s = MeanSd ($ok | ForEach-Object { $_.$c })
        $a["${c}_mean"] = [math]::Round($s.mean, 3)
        $a["${c}_sd"]   = [math]::Round($s.sd, 3)
    }
    $agg += [pscustomobject]$a
}
$agg | Export-Csv -Path $aggPath -NoTypeInformation -Encoding utf8

Write-Host "`n=== four-way: mean +/- SD (CPU %, throughput, level) ==="
$agg | Format-Table job_type, reps_ok, cpu_tm_pct_mean, cpu_tm_pct_sd, throughput_rps_mean, throughput_rps_sd, prov_level_mean_mean, pct_none_mean -AutoSize | Out-String | Write-Host
Write-Host "Wrote:`n  $csvPath`n  $aggPath"
