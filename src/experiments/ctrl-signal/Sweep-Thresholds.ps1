<#
.SYNOPSIS
  Threshold-sensitivity sweep of the backpressure controller: thresholds and counters.

.DESCRIPTION
  Shows how the controller behaves when its thresholds or its counters are set differently. The
  backpressure signal is close to two-valued: about 0 until the sink becomes the bottleneck, then a steep step
  to about 0.7-1.0 (see the calibration). So any toSummary between the two values, with any reasonable
  counters, should give the same outcome:

      A baseline (no throttle)  -> hold DETAILED, no false demotion
      B stall    (6s latency)   -> demote toward NONE
      C recovery (throttle off) -> promote back toward DETAILED

  Only the TIMING of the switches should shift with the thresholds/counters, not the outcome. The edges of
  the band are probed deliberately: an extreme-low threshold set (T1) tests whether baseline transients
  trip a false demotion; a high set (T5) tests whether the stall still reaches NONE.

  Everything else is held fixed at the working point of the sink-throttle experiment: backpressure signal,
  non-terminal probe, 6000 ms Toxiproxy latency throttle, the published workload
  (--anomaly-share 0.3 --anomaly-offset-min 1), 5 s poll. Each cell is one Run-SinkThrottle.ps1 run with a
  fresh Kafka-offset reset (so cells are independent).

.PARAMETER Only
  Optional label filter (e.g. 'T1','C2') to run a subset. Default: the full 8-cell matrix.

.EXAMPLE
  ./src/experiments/ctrl-signal/Sweep-Thresholds.ps1                 # full matrix (~1.5 h)
  ./src/experiments/ctrl-signal/Sweep-Thresholds.ps1 -Only T1,T3     # just two cells
#>
[CmdletBinding()]
param(
    [int]$LatencyMs = 6000,
    [int]$BaselineMinutes = 2,
    [int]$StallMinutes = 5,
    [int]$RecoveryMinutes = 3,
    [string[]]$Only,
    [string]$OutDir = '',
    # Campaign folder under the study, e.g. 2026-07-16-threshold-sweep. Artefacts land in
    # <results>/ctrl-signal/<Campaign>/ instead of loose in the study folder. Empty writes into the study
    # folder itself; -OutDir overrides both.
    [string]$Campaign = ''
)

$ErrorActionPreference = 'Stop'
$RepoRoot = Split-Path (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent) -Parent

# Artefacts are sorted by study (see shared/OutputPaths.ps1); -OutDir still wins if given.
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'shared/OutputPaths.ps1')
$OutDir = Resolve-ExperimentOutDir -Study 'ctrl-signal' -Campaign $Campaign -Explicit $OutDir
Set-Location $RepoRoot
$runScript = Join-Path $PSScriptRoot 'Run-SinkThrottle.ps1'

# --- the sweep matrix -------------------------------------------------------------------------------
# Two one-factor-at-a-time sweeps that share the baseline cell (T3 is also the baseline of the C sweep: thr 0.30/0.50, 2/3).
#   T* vary the thresholds with counters fixed at the published 2-hot / 3-cool.
#   C* vary the counters with thresholds fixed at the published 0.30 / 0.50.
$matrix = @(
    # label  toSummary toNone  esc cool   why this point is in the sweep
    @{ label='T1'; toSummary=0.05; toNone=0.10; esc=2; cool=3; note='extreme-low: does baseline transient false-demote?' }
    @{ label='T2'; toSummary=0.15; toNone=0.30; esc=2; cool=3; note='low band' }
    @{ label='T3'; toSummary=0.30; toNone=0.50; esc=2; cool=3; note='BASELINE (published C2 point)' }
    @{ label='T4'; toSummary=0.45; toNone=0.65; esc=2; cool=3; note='mid-high band' }
    @{ label='T5'; toSummary=0.60; toNone=0.80; esc=2; cool=3; note='high: does the stall still reach NONE?' }
    @{ label='C1'; toSummary=0.30; toNone=0.50; esc=1; cool=2; note='twitchy counters (1-hot / 2-cool)' }
    @{ label='C2'; toSummary=0.30; toNone=0.50; esc=3; cool=5; note='sluggish counters (3-hot / 5-cool)' }
    @{ label='C3'; toSummary=0.30; toNone=0.50; esc=4; cool=8; note='very sluggish counters (4-hot / 8-cool)' }
)
if ($Only) { $matrix = @($matrix | Where-Object { $Only -contains $_.label }) }  # @() so a 1-cell filter keeps .Count
if (-not $matrix) { throw "no matrix cells selected" }

# PS 5.1's Export-Csv derives its column set from the FIRST object only. A FAILED cell row (cell/status/
# error) has a different column set from an ok row, so whichever lands first would truncate the others on
# disk. Export via the UNION of all rows' property names so every row keeps every column.
function Export-RowsCsv($rows, [string]$path) {
    $cols = @($rows | ForEach-Object { $_.PSObject.Properties.Name } | Select-Object -Unique)
    $rows | Select-Object $cols | Export-Csv -Path $path -NoTypeInformation -Encoding utf8
}

$stamp = (Get-Date -Format 'yyyyMMddTHHmmssZ')
$summaryPath = Join-Path $OutDir "threshold-sweep-summary-$stamp.csv"
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

Write-Host "=== threshold-sensitivity sweep ==="
Write-Host "  cells        : $($matrix.label -join ', ')"
Write-Host "  fixed        : backpressure signal, non-terminal probe, ${LatencyMs}ms latency throttle,"
Write-Host "                 published workload (share 0.3 / offset 1), 5s poll"
Write-Host "  phases       : A=${BaselineMinutes}m  B=${StallMinutes}m  C=${RecoveryMinutes}m  per cell"
Write-Host "  summary      : $summaryPath`n"

$rows = @()
$i = 0
foreach ($cell in $matrix) {
    $i++
    Write-Host ("`n############ cell {0}/{1}: {2}  (thr {3}/{4}, {5}-hot/{6}-cool) - {7}" -f `
        $i, $matrix.Count, $cell.label, $cell.toSummary, $cell.toNone, $cell.esc, $cell.cool, $cell.note)

    $before = Get-Date
    try {
        & $runScript -JobType backpressure-provenance -ThrottleMode latency -LatencyMs $LatencyMs `
            -BaselineMinutes $BaselineMinutes -StallMinutes $StallMinutes -RecoveryMinutes $RecoveryMinutes `
            -ToSummary $cell.toSummary -ToNone $cell.toNone -EscalatePolls $cell.esc -CooldownPolls $cell.cool `
            -OutDir $OutDir   # so the harvest Get-ChildItem below finds the child's CSV under a non-default -OutDir
    }
    catch {
        Write-Warning "cell $($cell.label) FAILED: $_"
        $rows += [pscustomobject]@{ cell=$cell.label; status='FAILED'; error="$_" }
        continue
    }

    # The run just wrote sinkthrottle-backpressure-provenance-latency-<ts>.csv - grab the newest one that
    # postdates this cell's start, and fold its per-phase prov_level into the robustness summary.
    $csv = Get-ChildItem (Join-Path $OutDir 'sinkthrottle-backpressure-provenance-latency-*.csv') |
        Where-Object { $_.LastWriteTime -ge $before } | Sort-Object LastWriteTime -Descending | Select-Object -First 1
    if (-not $csv) { Write-Warning "cell $($cell.label): no output CSV found"; continue }

    $phaseRows = Import-Csv $csv.FullName
    function PhaseVal([string]$phase, [string]$col) {
        $r = $phaseRows | Where-Object { $_.phase -eq $phase } | Select-Object -First 1
        if ($r) { return $r.$col } else { return '' }
    }
    $rows += [pscustomobject]@{
        cell          = $cell.label
        status        = 'ok'
        toSummary     = $cell.toSummary
        toNone        = $cell.toNone
        esc           = $cell.esc
        cool          = $cell.cool
        note          = $cell.note
        A_level       = PhaseVal 'A-baseline' 'prov_level'   # expect 2.0 (DETAILED, no false demote)
        A_bp          = PhaseVal 'A-baseline' 'bp_max_ms'    # expect ~0
        B_level       = PhaseVal 'B-stall'    'prov_level'   # expect low (demoted; ->0 = NONE)
        B_bp          = PhaseVal 'B-stall'    'bp_max_ms'    # expect high
        B_cpu         = PhaseVal 'B-stall'    'cpu_tm_pct'   # expect low/falling (the point of the experiment)
        C_level       = PhaseVal 'C-recovery' 'prov_level'   # expect climbing back toward 2.0
        csv           = $csv.Name
    }
    # persist after every cell so a mid-sweep interruption still leaves a usable summary
    Export-RowsCsv $rows $summaryPath
}

Write-Host "`n=== sweep summary ==="
$rows | Format-Table cell, toSummary, toNone, esc, cool, A_level, B_level, C_level, B_cpu, B_bp -AutoSize | Out-String | Write-Host
Write-Host "Wrote $summaryPath"
