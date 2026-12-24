<#
.SYNOPSIS
  Sink-throttle experiment: one baseline / stall / recovery run for one job type.

.DESCRIPTION
  Question: how do the controllers react when the store becomes slow WITHOUT more work for the CPU? The
  backpressure controller lowers the level and raises it again when the stall clears. The CPU and heap
  controller does not react to the stall: its CPU signal falls. It still switches on the CPU spikes that
  appear when the windows fire.

  One run, three phases, one timeline:

      A  baseline   toxic off   -> expect DETAILED, saturation low
      B  stall      toxic ON    -> expect the backpressure variant to demote; the CPU signal falls
      C  recovery   toxic off   -> expect the backpressure variant to promote back

  The job reaches the throttled sink through EXISTING CLI args only
  (--sink.opensearch.hostname toxiproxy --sink.opensearch.port 9201), so no job's Java code is touched
  and all job types are throttled in the same way.

  Uses the same machinery as Run-Experiment.ps1, via the shared ExperimentCommon.ps1 (jar upload, submit with
  --run.id => job name URD-<jobType>-<runId> => Prometheus job_name label, load driver, cancel,
  query_range scrape). The load driver is started ASYNC here because the toxic has to be toggled at the
  phase boundaries WHILE the load runs.

.PARAMETER ThrottleMode
  latency  (default) - Toxiproxy upstream latency toxic. The delay happens in the NETWORK, so the Flink
                       process does no extra work: this is the throttle the experiment needs.
  batch1   - an earlier way to slow the sink (--sink.opensearch.batch.size 1). It slows the sink by making the
             Flink side do MORE work per record (one HTTP request per record), which can raise
             the CPU load, so it does not separate the two signals. Cannot be toggled mid-run either
             (it is a submit-time job arg), so the whole run is throttled and A/B/C collapse to one
             phase. Kept only as a control measurement.
  none     - no throttle. The phase-A control run.

.PARAMETER Direct
  Bypass Toxiproxy entirely and sink straight to opensearch-node:9200. Used with -ThrottleMode none to
  check: does an idle Toxiproxy contaminate the baseline? Compare against a -ThrottleMode none run
  that goes THROUGH the proxy.

.EXAMPLE
  # Control measurement: how does the batch1 throttle change the CPU load? (fixed DETAILED, no controller)
  ./Run-SinkThrottle.ps1 -JobType full-provenance -ThrottleMode none   -BaselineMinutes 0 -StallMinutes 4 -RecoveryMinutes 0
  ./Run-SinkThrottle.ps1 -JobType full-provenance -ThrottleMode batch1 -BaselineMinutes 0 -StallMinutes 4 -RecoveryMinutes 0

.EXAMPLE
  # The published setting is the default (6000 ms, phases of 4, 8 and 5 min), one variant at a time
  ./Run-SinkThrottle.ps1 -JobType backpressure-provenance
  ./Run-SinkThrottle.ps1 -JobType adaptive-provenance
#>
[CmdletBinding()]
param(
    [ValidateSet('adaptive-provenance','backpressure-provenance','full-provenance','no-provenance')]
    [string]$JobType = 'backpressure-provenance',

    [ValidateSet('latency','batch1','none')]
    [string]$ThrottleMode = 'latency',
    [int]$LatencyMs = 6000,
    [int]$JitterMs = 0,
    [switch]$Direct,

    [int]$BaselineMinutes = 4,
    [int]$StallMinutes = 8,
    [int]$RecoveryMinutes = 5,

    [int]$Sensors = 5000,
    [int]$Rps = 15000,
    # The published workload, unchanged: both articles use it, so the four-way comparison stays directly
    # comparable.
    #
    # Do NOT "strengthen" this to --anomaly-share 1.0 --anomaly-offset-min 0. Anomaly detection is
    # |value - runningAverage| > 5.0 (SensorReadingAnomalyAccumulator), so a sensor whose readings are ALL
    # int.MaxValue from tick 0 has average == value, deviates by 0, and is NEVER flagged anomalous. An
    # all-anomaly load therefore produces ZERO provenance documents - it empties the very sink channel this
    # experiment throttles. Measured 2026-07-15: 20000 aggregated docs, 0 provenance docs, 0 alerts.
    # The onset offset is what creates the deviation: normal readings first, then the spike.
    [int]$AnomalyOffsetMin = 1,
    [double]$AnomalyShare = 0.3,
    [int]$Parallelism = 8,

    # non-terminal (default) closes the single-vertex probe's blind spot: backpressure at V only sees a
    # bottleneck DOWNSTREAM of V, so a vertex that is itself the bottleneck reads 0.
    [ValidateSet('non-terminal','single')]
    [string]$ProbeScope = 'non-terminal',

    # 'busy' is the third variant of the experiment. It shares policy, thresholds and poll period with
    # variant 1 (backpressure) and differs from it in the signal and in the set of nodes: it watches one fixed
    # node, so run it with -ProbeScope single. The control run uses backpressure on the same single node. The
    # variant is expected to miss the slow sink (busy time is a residual, so a backpressured vertex reads cool).
    [ValidateSet('backpressure','busy')]
    [string]$ControlSignal = 'backpressure',

    # --- threshold-sensitivity sweep ---------------------------------------------------------------------
    # Optional overrides for the hot/cool policy, applied ONLY to the backpressure-provenance controller.
    # A sentinel of -1 means "leave the Get-ProgramArgs default" so a plain sink-throttle run is unchanged.
    # The near-bimodal saturation signal (=0 until the bottleneck binds, then steep) is what the sweep
    # demonstrates makes a fixed threshold robust: any toSummary in the wide gap between baseline (~0) and
    # stall (~0.7-1.0) saturation gives the same demote+recover outcome. See Sweep-Thresholds.ps1.
    [double]$ToSummary = -1,        # control.backpressure.toSummary  (SUMMARY when saturation >= this)
    [double]$ToNone = -1,           # control.backpressure.toNone     (NONE    when saturation >= this)
    [int]$EscalatePolls = -1,       # control.escalate.polls          (consecutive hot polls to demote)
    [int]$CooldownPolls = -1,       # control.cooldown.polls          (consecutive cool polls to promote)

    [string]$FlinkRest  = 'http://localhost:8081',
    [string]$Prometheus = 'http://localhost:9090',
    [string]$OpenSearch = 'http://localhost:9200',
    [string]$KafkaBootstrapHost = 'localhost:9092',   # the load driver runs on the host
    [string]$KafkaContainer = 'level-control-kafka-broker',
    [string]$AlertTopic = 'output.sensor-anomaly-alert',

    [string]$Jar = 'src/jobs/sensor-reading-anomaly-detection-job/target/sensor-reading-anomaly-detection-job-csit-2026.jar',
    [string]$EntryClass = 'org.romanmoravskyi.phd.JobRunner',
    [string]$OutDir = '',
    # Campaign folder under the study, e.g. 2026-07-15-sinkthrottle. Artefacts land in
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

# Shared machinery - the same code path Run-Experiment.ps1 uses (not a fork).
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/ExperimentCommon.ps1')

$ThrottleScript = Join-Path $RepoRoot 'deploy/Set-SinkThrottle.ps1'
$TotalMinutes = $BaselineMinutes + $StallMinutes + $RecoveryMinutes
if ($TotalMinutes -lt 1) { throw "total run length must be >= 1 minute" }

# --- what the job is told about its sink ----------------------------------------------------------
$sinkHost = if ($Direct) { 'opensearch-node' } else { 'toxiproxy' }
$sinkPort = if ($Direct) { '9200' } else { '9201' }
$batchSize = if ($ThrottleMode -eq 'batch1') { '1' } else { '100' }

$overrides = @{
    'sink.opensearch.hostname'   = $sinkHost
    'sink.opensearch.port'       = $sinkPort
    'sink.opensearch.batch.size' = $batchSize
}
if ($JobType -eq 'backpressure-provenance') {
    $overrides['control.probe.scope'] = $ProbeScope
    $overrides['control.signal'] = $ControlSignal
    # Threshold-sensitivity sweep overrides (sentinel -1 => keep the Get-ProgramArgs default).
    if ($ToSummary    -ge 0) { $overrides['control.backpressure.toSummary'] = $ToSummary }
    if ($ToNone       -ge 0) { $overrides['control.backpressure.toNone']    = $ToNone }
    if ($EscalatePolls -ge 1) { $overrides['control.escalate.polls']        = $EscalatePolls }
    if ($CooldownPolls -ge 1) { $overrides['control.cooldown.polls']        = $CooldownPolls }
}
elseif ($ToSummary -ge 0 -or $ToNone -ge 0 -or $EscalatePolls -ge 1 -or $CooldownPolls -ge 1) {
    throw "-ToSummary/-ToNone/-EscalatePolls/-CooldownPolls only apply to the backpressure-provenance job."
}
elseif ($ControlSignal -ne 'backpressure') {
    throw "-ControlSignal only applies to the backpressure-provenance job (it selects that controller's signal)."
}

if ($ThrottleMode -eq 'batch1') {
    Write-Warning "ThrottleMode=batch1 is a submit-time job arg: it CANNOT be toggled mid-run, so the whole run is throttled and phases A/B/C are not separable. This mode is a control measurement only - it slows the sink by giving the Flink process MORE work, so it does not separate the two signals."
}
if ($Direct -and $ThrottleMode -eq 'latency') {
    throw "-Direct bypasses Toxiproxy, so -ThrottleMode latency cannot be applied. Use -ThrottleMode none."
}

# --- Prometheus queries -----------------------------------------------------------------------------
# The CPU and heap controller signal is TaskManager-scoped and carries no job_name label, so it relies on the
# time window - fine here: one job at a time.
#
# NOTE the label values are SANITIZED by Flink's Prometheus reporter: '-' and ':' become '_'. Every
# selector below must therefore be written with '_' (or a '.' wildcard), never with a hyphen, and {JOB}
# is substituted with ConvertTo-PromLabel $jobName. A hyphenated selector matches nothing and returns
# NaN silently.
$Queries = [ordered]@{
    cpu_tm_pct        = 'avg(flink_taskmanager_Status_JVM_CPU_Load) * 100'
    heap_used_mb      = 'avg(flink_taskmanager_Status_JVM_Memory_Heap_Used) / 1024 / 1024'
    # the backpressure signal, at the single vertex that the single-scope probe watches...
    bp_prov_ms        = 'avg(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name="{JOB}",task_name=~".*provenance_process.*"})'
    # ...and what the non-terminal probe actually reads: the worst NON-TERMINAL vertex (source chain +
    # broadcast-process). Excludes the terminal window+sinks vertex (no output buffers) AND the
    # parallelism-1 control source - matching the Java probe's DEFAULT_PROBE_EXCLUDE, so with the
    # non-terminal probe this is the signal the backpressure controller thresholds on.
    bp_max_ms         = 'max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name="{JOB}",task_name!~".*[Ww]indow.*|.*control.source.*"})'
    bp_source_ms      = 'max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ss]ource.*",task_name!~".*control.source.*"})'
    # expected to read exactly 0 at every sample - scraped to keep proving it
    bp_window_ms      = 'max(flink_taskmanager_job_task_backPressuredTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    busy_window_ms    = 'avg(flink_taskmanager_job_task_busyTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    idle_window_ms    = 'avg(flink_taskmanager_job_task_idleTimeMsPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    throughput_rps    = 'sum(flink_taskmanager_job_task_numRecordsInPerSecond{job_name="{JOB}",task_name=~".*[Ww]indow.*"})'
    prov_level        = 'max({__name__=~".+provenanceLevelScore",job_name="{JOB}"})'
    restarts          = 'max(flink_jobmanager_job_numRestarts{job_name="{JOB}"})'
}

function Get-PhaseMeans([string]$jobName, [datetime]$start, [datetime]$end) {
    $promJob = ConvertTo-PromLabel $jobName
    $out = [ordered]@{}
    foreach ($name in $Queries.Keys) {
        $q = $Queries[$name].Replace('{JOB}', $promJob)
        $mean = Get-Mean (Get-SeriesValues (Invoke-PromRange $q $start $end))
        $out[$name] = [math]::Round($mean, 3)
    }
    return $out
}

# --- business-output invariance probes ---------------------------------------------------------------
function Get-KafkaEndOffsetSum([string]$topic) {
    # sum of per-partition end offsets == records ever produced to the topic
    $raw = Invoke-Native { docker exec $KafkaContainer kafka-run-class kafka.tools.GetOffsetShell `
        --broker-list kafka-broker:29092 --topic $topic --time -1 }
    $sum = 0L
    foreach ($line in $raw) {
        # Invoke-Native folds stderr in (2>&1), and Kafka log lines have colons too, so parse defensively:
        # only accept lines whose 3rd colon-field is a clean integer (topic:partition:offset). A bare
        # [int64] cast on a log line ("...45,678] WARN") would throw a terminating error under Stop.
        $parts = "$line".Split(':')
        $v = 0L
        if ($parts.Count -ge 3 -and [int64]::TryParse($parts[2].Trim(), [ref]$v)) { $sum += $v }
    }
    return $sum
}

function Get-OsCount([string]$index) {
    try { return [int64](Invoke-RestMethod "$OpenSearch/$index/_count").count }
    catch { return -1 }
}

function Get-ConsumerLag([string]$group) {
    $raw = Invoke-Native { docker exec $KafkaContainer kafka-consumer-groups --bootstrap-server kafka-broker:29092 `
        --group $group --describe }
    $lag = 0L
    foreach ($line in $raw) {
        $cols = ("$line" -split '\s+') | Where-Object { $_ -ne '' }
        if ($cols.Count -ge 6 -and $cols[0] -eq $group) {
            $v = 0L
            if ([int64]::TryParse($cols[5], [ref]$v)) { $lag += $v }
        }
    }
    return $lag
}

# --- async load driver (the toxic must be toggled WHILE the load runs) --------------------------------
function Start-LoadDriverAsync([int]$minutes, [string]$stdoutPath, [string]$stderrPath) {
    $proj = Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/load-driver'
    $argList = @(
        'run','-c','Release','--project',"`"$proj`"",'--no-build','--',   # quoted: the path may have spaces
        '--scenario','steady','--sensors',$Sensors,'--rps',$Rps,'--minutes',$minutes,
        '--anomaly-offset-min',$AnomalyOffsetMin,'--anomaly-share',$AnomalyShare,'--bootstrap',$KafkaBootstrapHost
    )
    Write-Host "  driving load (async): steady ${minutes}m @ ${Rps} rps, ${Sensors} sensors, anomalyShare=$AnomalyShare"
    $p = Start-Process -FilePath 'dotnet' -ArgumentList $argList -NoNewWindow -PassThru `
        -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
    $null = $p.Handle   # PowerShell 5.1 returns an empty ExitCode later unless the handle was read once
    return $p
}

function Wait-Phase([string]$label, [int]$minutes) {
    if ($minutes -le 0) { return (Get-Date) }
    Write-Host ("  [{0}] phase {1}: {2} min" -f (Get-Date -Format 'HH:mm:ss'), $label, $minutes)
    Start-Sleep -Seconds ($minutes * 60)
    return (Get-Date)
}

# --- main ---------------------------------------------------------------------------------------------
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$stamp   = (Get-Date -Format 'yyyyMMddTHHmmssZ')
$runId   = "$stamp-thr"
$jobName = "URD-$JobType-$runId"
$arm     = if ($JobType -eq 'backpressure-provenance' -and $ControlSignal -eq 'busy') { 'busy-ablation' } else { $JobType }
$tag     = "sinkthrottle-$arm-$ThrottleMode-$stamp"

Write-Host "=== sink-throttle run ==="
Write-Host "  job          : $JobType   (probe scope: $ProbeScope)"
Write-Host "  throttle     : $ThrottleMode  (latency=${LatencyMs}ms jitter=${JitterMs}ms)"
Write-Host "  sink         : $sinkHost`:$sinkPort  batch.size=$batchSize"
Write-Host "  phases       : A=${BaselineMinutes}m  B=${StallMinutes}m  C=${RecoveryMinutes}m  (total ${TotalMinutes}m)"
Write-Host "  job name     : $jobName"

# pre-build the driver so the build does not eat into phase A
Write-Host "`n-- building load driver"
& dotnet build -c Release (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/load-driver') --nologo -v q | Out-Null
if ($LASTEXITCODE -ne 0) { throw "load driver build failed" }

if (-not $Direct) {
    Write-Host "`n-- preparing throttle"
    & $ThrottleScript -Register | Write-Host
    & $ThrottleScript -Off | Write-Host      # always start clean: phase A must be unthrottled
}

$jarId = Upload-Jar $Jar
$programArgs = Get-ProgramArgs $JobType $runId $overrides
Write-Host "`n-- program args:`n   $programArgs"

Reset-KafkaOffsets 'sensor-reading-processor' 'input.raw-sensor-reading'

$kafkaBefore = Get-KafkaEndOffsetSum $AlertTopic
$osProvBefore = Get-OsCount 'sensor-readings.anomaly.provenance'
$osAggBefore  = Get-OsCount 'sensor-readings.aggregated'

$jobId = Submit-Job $jarId $programArgs
Write-Host "  submitted jobId=$jobId"

$bounds = [ordered]@{}
# Absolute: Start-Process resolves relative redirect paths against the .NET process CWD, which
# Set-Location does NOT update.
$outDirFull = (Resolve-Path $OutDir).Path
$stdoutPath = Join-Path $outDirFull "$tag.driver.out"
$stderrPath = Join-Path $outDirFull "$tag.driver.err"

$runFailed = $false
try {
    Wait-JobRunning $jobId | Out-Null
    Write-Host "  RUNNING; settling ${SettleSeconds}s"
    Start-Sleep -Seconds $SettleSeconds

    $runStart = Get-Date
    $driver = Start-LoadDriverAsync $TotalMinutes $stdoutPath $stderrPath

    # --- phase A: baseline, unthrottled
    $bounds['a_start'] = Get-Date
    $bounds['a_end']   = Wait-Phase 'A (baseline, no throttle)' $BaselineMinutes

    # --- phase B: the stall
    $bounds['b_start'] = Get-Date
    if ($ThrottleMode -eq 'latency') {
        Write-Host "  >>> THROTTLE ON  (latency ${LatencyMs}ms, jitter ${JitterMs}ms)"
        & $ThrottleScript -On -LatencyMs $LatencyMs -JitterMs $JitterMs | Write-Host
    }
    $bounds['b_end'] = Wait-Phase 'B (stall)' $StallMinutes

    # --- phase C: recovery
    $bounds['c_start'] = Get-Date
    if ($ThrottleMode -eq 'latency') {
        Write-Host "  >>> THROTTLE OFF"
        & $ThrottleScript -Off | Write-Host
    }
    $bounds['c_end'] = Wait-Phase 'C (recovery)' $RecoveryMinutes

    Write-Host "  waiting for the load driver to finish"
    $driver.WaitForExit()
    $runEnd = Get-Date
    if ($driver.ExitCode -ne 0) {
        Write-Warning "load driver exited $($driver.ExitCode) - see $stderrPath"
    }
}
catch {
    $runFailed = $true
    throw
}
finally {
    if ($ThrottleMode -eq 'latency' -and -not $Direct) {
        try { & $ThrottleScript -Off | Out-Null } catch { Write-Warning "could not clear the toxic: $_" }
    }
    # -KeepJobOnError keeps the job ONLY when the run threw, for post-mortem; a clean run is always cancelled.
    if (-not ($KeepJobOnError -and $runFailed)) { Cancel-Job $jobId; Wait-JobTerminal $jobId }
}

$driverOut = if (Test-Path $stdoutPath) { Get-Content $stdoutPath } else { @() }
$m = $driverOut | Select-String -Pattern '^\s*LOADDRIVER_DROPPED\s+(\d+)' | Select-Object -First 1
$dropped = [int]($(if ($m) { $m.Matches[0].Groups[1].Value } else { 0 }))

Start-Sleep -Seconds 10   # let the last scrape land + the sinks flush
# Consumer lag after the job is cancelled: end offset minus the last COMMITTED offset. Offsets are committed
# with checkpoints, so the value includes the records read since the last checkpoint and is large even after
# a run without any stall.
$endLag = Get-ConsumerLag 'sensor-reading-processor'
$kafkaAfter = Get-KafkaEndOffsetSum $AlertTopic
$osProvAfter = Get-OsCount 'sensor-readings.anomaly.provenance'
$osAggAfter  = Get-OsCount 'sensor-readings.aggregated'

# --- scrape: per-phase means + the raw series for the figure -------------------------------------------
$scrapeEnd = $runEnd.AddSeconds(5)
Write-Host "`n-- scraping Prometheus [$($runStart.ToString('o')) .. $($scrapeEnd.ToString('o'))]"

$phases = @()
$phaseDefs = @(
    @{ name = 'A-baseline'; start = $bounds['a_start']; end = $bounds['a_end']; minutes = $BaselineMinutes },
    @{ name = 'B-stall';    start = $bounds['b_start']; end = $bounds['b_end']; minutes = $StallMinutes },
    @{ name = 'C-recovery'; start = $bounds['c_start']; end = $bounds['c_end']; minutes = $RecoveryMinutes }
)
foreach ($p in $phaseDefs) {
    if ($p.minutes -le 0) { continue }
    $row = [ordered]@{
        run_id = $runId; job_type = $JobType; arm = $arm; signal = $ControlSignal; job_name = $jobName
        throttle = $ThrottleMode; latency_ms = $(if ($ThrottleMode -eq 'latency') { $LatencyMs } else { 0 })
        probe_scope = $ProbeScope; sink = "$sinkHost`:$sinkPort"; batch_size = $batchSize
        to_summary = $(if ($ToSummary -ge 0) { $ToSummary } else { 0.30 })
        to_none    = $(if ($ToNone -ge 0) { $ToNone } else { 0.50 })
        escalate_polls = $(if ($EscalatePolls -ge 1) { $EscalatePolls } else { 2 })
        cooldown_polls = $(if ($CooldownPolls -ge 1) { $CooldownPolls } else { 3 })
        phase = $p.name; minutes = $p.minutes
        start_utc = $p.start.ToUniversalTime().ToString('o'); end_utc = $p.end.ToUniversalTime().ToString('o')
    }
    (Get-PhaseMeans $jobName $p.start $p.end).GetEnumerator() | ForEach-Object { $row[$_.Key] = $_.Value }
    $row['dropped'] = $dropped
    $phases += [pscustomobject]$row
}

# raw series over the whole run, for the two-panel figure
$promJob = ConvertTo-PromLabel $jobName
$raw = [ordered]@{}
foreach ($name in $Queries.Keys) {
    $q = $Queries[$name].Replace('{JOB}', $promJob)
    $raw[$name] = Invoke-PromRange $q $runStart $scrapeEnd 5
}

$csvPath  = Join-Path $OutDir "$tag.csv"
$jsonPath = Join-Path $OutDir "$tag.series.json"
$metaPath = Join-Path $OutDir "$tag.meta.json"

$phases | Export-Csv -Path $csvPath -NoTypeInformation -Encoding utf8
# [IO.File]::WriteAllText writes UTF-8 WITHOUT a BOM. PS 5.1's `Out-File -Encoding utf8` always emits one,
# and a BOM makes json.load() / pandas.read_json() fail on the first character - the figure scripts read these.
[IO.File]::WriteAllText((Join-Path $outDirFull "$tag.series.json"), ($raw | ConvertTo-Json -Depth 8 -Compress))

$meta = [ordered]@{
    run_id = $runId; job_type = $JobType; arm = $arm; control_signal = $ControlSignal
    job_name = $jobName; job_id = $jobId
    throttle_mode = $ThrottleMode; latency_ms = $LatencyMs; jitter_ms = $JitterMs
    direct = [bool]$Direct; probe_scope = $ProbeScope; sink = "$sinkHost`:$sinkPort"; batch_size = $batchSize
    # Effective hot/cool policy (resolves the -1 sentinels to the Get-ProgramArgs backpressure defaults) so
    # every sweep run's CSV/meta is self-describing without cross-referencing the launch command.
    control_to_summary = $(if ($ToSummary -ge 0) { $ToSummary } else { 0.30 })
    control_to_none    = $(if ($ToNone -ge 0) { $ToNone } else { 0.50 })
    control_escalate_polls = $(if ($EscalatePolls -ge 1) { $EscalatePolls } else { 2 })
    control_cooldown_polls = $(if ($CooldownPolls -ge 1) { $CooldownPolls } else { 3 })
    sensors = $Sensors; rps = $Rps; anomaly_share = $AnomalyShare; anomaly_offset_min = $AnomalyOffsetMin
    parallelism = $Parallelism
    phases_min = @{ a = $BaselineMinutes; b = $StallMinutes; c = $RecoveryMinutes }
    run_start_utc = $runStart.ToUniversalTime().ToString('o'); run_end_utc = $runEnd.ToUniversalTime().ToString('o')
    program_args = $programArgs
    dropped = $dropped
    end_consumer_lag = $endLag
    # The alerts go to Kafka; provenance and aggregated readings go to OpenSearch. A slow OpenSearch must not
    # change the number of alerts.
    kafka_alerts_produced = ($kafkaAfter - $kafkaBefore)
    # Get-OsCount returns -1 on a probe failure; guard so a failed probe reads as "unknown" (-1) rather
    # than silently cancelling to 0 (which could spuriously trip the INVALID-RUN warning below).
    os_provenance_docs_added = $(if ($osProvBefore -lt 0 -or $osProvAfter -lt 0) { -1 } else { $osProvAfter - $osProvBefore })
    os_aggregated_docs_added = $(if ($osAggBefore -lt 0 -or $osAggAfter -lt 0) { -1 } else { $osAggAfter - $osAggBefore })
}
[IO.File]::WriteAllText((Join-Path $outDirFull "$tag.meta.json"), ($meta | ConvertTo-Json -Depth 6))

Write-Host "`n=== per-phase means ==="
$phases | Format-Table phase, cpu_tm_pct, heap_used_mb, bp_max_ms, bp_prov_ms, bp_window_ms, busy_window_ms, throughput_rps, prov_level -AutoSize | Out-String | Write-Host
Write-Host "kafka alerts produced   : $($meta.kafka_alerts_produced)"
Write-Host "end consumer lag        : $endLag"
Write-Host "OS provenance docs added: $($meta.os_provenance_docs_added)"
Write-Host "OS aggregated docs added: $($meta.os_aggregated_docs_added)"
if ($dropped -gt 0) { Write-Warning "DEGRADED run: $dropped record(s) dropped by the driver (Local_QueueFull)" }
# Without anomalies no provenance is written, and the run says nothing about the provenance level.
if ($meta.os_provenance_docs_added -eq 0 -and $JobType -ne 'no-provenance') {
    Write-Warning "INVALID RUN: 0 provenance documents were written, so the run says nothing about the provenance level. Anomaly detection is |value - runningAverage| > 5, so an all-anomaly load (share 1.0 / offset 0) detects NOTHING. Use the published workload: -AnomalyShare 0.3 -AnomalyOffsetMin 1."
}
elseif ($meta.os_provenance_docs_added -lt 0) {
    Write-Warning "Could not read the OpenSearch provenance doc count (probe failed); invariance check skipped for this run."
}
Write-Host "`nWrote:`n  $csvPath`n  $jsonPath`n  $metaPath"
