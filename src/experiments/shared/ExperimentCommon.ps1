<#
.SYNOPSIS
  Shared experiment machinery: jar upload, job submit/wait/cancel, load driver, Prometheus scraping.

.DESCRIPTION
  Used by the runner scripts, so that all of them drive jobs through the same code path. Dot-source it from
  a runner in a sibling folder:

      . (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/ExperimentCommon.ps1')

  These functions read the runner's script-scope variables by name - $FlinkRest, $Prometheus, $EntryClass,
  $Parallelism, $Rps, $Sensors, $AnomalyOffsetMin, $AnomalyShare, $KafkaBootstrapHost, $KafkaContainer. A runner that
  dot-sources this file must therefore declare those parameters (see either runner for the canonical set).
#>

# Prometheus writes numbers with a decimal point. Under a Windows number format with a decimal comma,
# TryParse would reject or misread them and Export-Csv would write commas, so fix the format here.
[System.Threading.Thread]::CurrentThread.CurrentCulture = [System.Globalization.CultureInfo]::InvariantCulture

# --- per-job-type program arguments (in-network hostnames: the job runs inside the cluster) -------
# $Overrides (optional) replaces the value of an existing key or appends a new one, so a scenario runner
# can retarget the sink or change the probe scope without duplicating the base argument list.
function Get-ProgramArgs([string]$jobType, [string]$runId, [hashtable]$Overrides = $null) {
    $a = [ordered]@{
        'source.bootstrap.servers'                        = 'kafka-broker:29092'
        'source.topic'                                    = 'input.raw-sensor-reading'
        'source.group'                                    = 'sensor-reading-processor'
        'processing.windows.size.seconds'                 = '60'
        'sink.bootstrap.servers'                          = 'kafka-broker:29092'
        'sink.topic'                                      = 'output.sensor-anomaly-alert'
        'sink.opensearch.hostname'                        = 'opensearch-node'
        'sink.opensearch.port'                            = '9200'
        'sink.opensearch.batch.size'                      = '100'
        'sink.opensearch.batch.interval.milliseconds'     = '1000'
        'sink.opensearch.aggregated-readings.index'       = 'sensor-readings.aggregated'
        'sink.opensearch.anomaly-provenance.index'        = 'sensor-readings.anomaly.provenance'
        'run.id'                                          = $runId
        'job.type'                                        = $jobType
    }
    switch ($jobType) {
        'adaptive-provenance' {
            $a['control.poll.ms'] = '10000'; $a['control.escalate.polls'] = '2'; $a['control.cooldown.polls'] = '3'
            $a['control.cpu.toNone'] = '0.4'; $a['control.cpu.toSummary'] = '0.3'
            $a['control.heap.toNone'] = '0.7'; $a['control.heap.toSummary'] = '0.6'
        }
        'backpressure-provenance' {
            $a['control.poll.ms'] = '5000'; $a['control.escalate.polls'] = '2'; $a['control.cooldown.polls'] = '3'
            $a['control.backpressure.toSummary'] = '0.30'; $a['control.backpressure.toNone'] = '0.50'
            $a['control.target.operator.name'] = 'sensor-reading-provenance-process-function'
            $a['flink.rest.address'] = 'flink-jobmanager'; $a['flink.rest.port'] = '8081'
        }
        default { }   # full-provenance / no-provenance take no control args
    }
    if ($Overrides) {
        foreach ($k in $Overrides.Keys) { $a[$k] = [string]$Overrides[$k] }
    }
    return (($a.GetEnumerator() | ForEach-Object { "--$($_.Key) $($_.Value)" }) -join ' ')
}

# --- Flink REST helpers ---------------------------------------------------------------------------
function Upload-Jar([string]$jarPath) {
    $full = Resolve-Path $jarPath
    Write-Host "Uploading jar: $full"
    # curl handles the multipart upload in the same way in PowerShell 5.1 and 7. In 5.1 the plain name is an
    # alias of Invoke-WebRequest, hence curl.exe on Windows.
    $curl = if ($env:OS -eq 'Windows_NT') { 'curl.exe' } else { 'curl' }
    $resp = & $curl -s -F "jarfile=@$full;type=application/x-java-archive" "$FlinkRest/jars/upload" | ConvertFrom-Json
    if ($resp.status -ne 'success') { throw "jar upload failed: $($resp | ConvertTo-Json -Compress)" }
    $jarId = ($resp.filename -split '[\\/]')[-1]
    Write-Host "  jar id: $jarId"
    return $jarId
}

function Submit-Job([string]$jarId, [string]$programArgs) {
    $body = @{ entryClass = $EntryClass; parallelism = $Parallelism; programArgs = $programArgs } | ConvertTo-Json
    $resp = Invoke-RestMethod -Method Post -Uri "$FlinkRest/jars/$jarId/run" -ContentType 'application/json' -Body $body
    return $resp.jobid
}

function Wait-JobRunning([string]$jobId, [int]$timeoutSec = 90) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        $j = Invoke-RestMethod -Uri "$FlinkRest/jobs/$jobId"
        if ($j.state -eq 'RUNNING') { return $true }
        if ($j.state -in @('FAILED','CANCELED','FINISHED')) { throw "job entered $($j.state) before running" }
        Start-Sleep -Seconds 2
    }
    throw "job $jobId did not reach RUNNING within ${timeoutSec}s"
}

function Cancel-Job([string]$jobId) {
    try { Invoke-RestMethod -Method Patch -Uri "$FlinkRest/jobs/$jobId`?mode=cancel" | Out-Null; Write-Host "  cancelled $jobId" }
    catch { Write-Warning "cancel failed for $jobId : $_" }
}

# Wait until a cancelled job has really ended. Without this, (a) the TaskManager has only 8 slots and every
# job needs parallelism 8, so a job that is still cancelling keeps the next one from starting, and (b) a job
# that has not fully stopped can commit offsets AFTER the offset reset of the next run.
function Wait-JobTerminal([string]$jobId, [int]$timeoutSec = 60) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        try { $s = (Invoke-RestMethod -Uri "$FlinkRest/jobs/$jobId").state } catch { return }  # gone => terminal
        if ($s -in @('CANCELED','FAILED','FINISHED')) { return }
        Start-Sleep -Seconds 2
    }
    Write-Warning "job $jobId did not reach a terminal state within ${timeoutSec}s"
}

# --- Kafka helpers --------------------------------------------------------------------------------
# PowerShell 5.1 turns the stderr of a native command into a TERMINATING error under
# $ErrorActionPreference='Stop'; docker and the Kafka CLIs write to stderr routinely. Run every such call
# through here.
function Invoke-Native([scriptblock]$block) {
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { return (& $block 2>&1 | ForEach-Object { "$_" }) }
    finally { $ErrorActionPreference = $prev }
}

# All jobs read with the same consumer group and start from its committed offsets, so a run RESUMES where the
# previous one stopped, and records left unread are replayed at full speed. Setting the group to the end of
# the topic before each run makes the runs independent. Call it while no job is running.
function Reset-KafkaOffsets([string]$group, [string]$topic) {
    Write-Host "  resetting consumer group '$group' to latest (so records of a previous run are not replayed)"
    $out = Invoke-Native { docker exec $KafkaContainer kafka-consumer-groups --bootstrap-server kafka-broker:29092 `
        --group $group --topic $topic --reset-offsets --to-latest --execute }
    if ($LASTEXITCODE -ne 0) { Write-Warning "offset reset failed: $out" }
}

# --- Prometheus helpers ---------------------------------------------------------------------------
# Flink's Prometheus reporter SANITIZES label values: every character outside [a-zA-Z0-9_] becomes '_'.
# The Flink job name "URD-backpressure-provenance-<runId>" is therefore exported as the job_name label
# "URD_backpressure_provenance_<runId>", and the operator "sensor-reading-provenance-process-function"
# as task_name "sensor_reading_provenance_process_function". A PromQL selector written with hyphens
# matches NOTHING and the scrape silently yields NaN - it does not error. Always pass a job name through
# this before substituting it into a query. (Confirmed against live Prometheus.)
function ConvertTo-PromLabel([string]$value) {
    return ($value -replace '[^a-zA-Z0-9_]', '_')
}

function Invoke-PromRange([string]$query, [datetime]$start, [datetime]$end, [int]$step = 5) {
    # [DateTimeOffset] honors the local offset and yields correct UTC epoch seconds on both PS 5.1 and 7.
    # (Get-Date -UFormat %s does NOT UTC-adjust under 5.1 - it would shift the window by the TZ offset.)
    $s = ([DateTimeOffset]$start).ToUnixTimeSeconds()
    $e = ([DateTimeOffset]$end).ToUnixTimeSeconds()
    $q = [uri]::EscapeDataString($query)
    $url = "$Prometheus/api/v1/query_range?query=$q&start=$s&end=$e&step=$step"
    $r = Invoke-RestMethod -Uri $url
    if ($r.status -ne 'success') { throw "prom query failed: $query" }
    return $r.data.result
}

function Get-SeriesValues($result) {
    # flatten all series' sample values into a [double[]] (drops NaN)
    $vals = New-Object System.Collections.Generic.List[double]
    foreach ($series in $result) {
        foreach ($pt in $series.values) {
            $d = 0.0
            if ([double]::TryParse([string]$pt[1], [ref]$d) -and -not [double]::IsNaN($d)) { $vals.Add($d) }
        }
    }
    return $vals
}

function Get-Mean($values) {
    if ($values.Count -eq 0) { return [double]::NaN }
    ($values | Measure-Object -Average).Average
}

# --- load driver ----------------------------------------------------------------------------------
# Returns the number of records the driver dropped (Local_QueueFull) so the caller can flag a
# degraded run. stdout is captured for parsing the LOADDRIVER_DROPPED marker; stderr passes through
# to the console (its warning stays visible).
function Invoke-LoadDriver([int]$minutes) {
    Write-Host "  driving load: steady ${minutes}m @ ${Rps} rps, ${Sensors} sensors"
    $out = & dotnet run -c Release --project (Join-Path $PSScriptRoot 'load-driver') -- `
        --scenario steady --sensors $Sensors --rps $Rps --minutes $minutes `
        --anomaly-offset-min $AnomalyOffsetMin --anomaly-share $AnomalyShare --bootstrap $KafkaBootstrapHost
    $out | ForEach-Object { Write-Host "    $_" }
    if ($LASTEXITCODE -ne 0) { throw "load driver exited $LASTEXITCODE" }
    $m = $out | Select-String -Pattern '^\s*LOADDRIVER_DROPPED\s+(\d+)' | Select-Object -First 1
    return [int]($(if ($m) { $m.Matches[0].Groups[1].Value } else { 0 }))
}
