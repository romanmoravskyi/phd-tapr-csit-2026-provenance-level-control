<#
.SYNOPSIS
  Resolves where an experiment writes its artefacts.

.DESCRIPTION
  Resolution order, first hit wins:

    1. an explicit -OutDir on the runner, which is passed through as given;
    2. $env:PHD_RESULTS_DIR, for redirecting a whole session to scratch space;
    3. <repo root>/results.

  In cases 2 and 3 artefacts are sorted by study (adapt-prov, ctrl-signal) and, when -Campaign is given,
  by campaign:

      <results>/<study>/<campaign>/

  The campaign is a run-id slug such as 2026-07-15-sinkthrottle. Omit it to write directly into the
  study folder.
#>

function Resolve-ExperimentOutDir {
    [CmdletBinding()]
    param(
        # Study folder name: adapt-prov | ctrl-signal.
        [Parameter(Mandatory)][ValidateSet('adapt-prov', 'ctrl-signal')]
        [string]$Study,

        # Optional campaign slug, e.g. 2026-07-15-sinkthrottle. Omit for a run not yet grouped.
        [string]$Campaign,

        # An explicit -OutDir from the caller. Wins over everything else; passed through as given.
        [string]$Explicit
    )

    if ($Explicit) {
        $dir = $Explicit
    }
    elseif ($env:PHD_RESULTS_DIR) {
        $dir = Join-Path $env:PHD_RESULTS_DIR $Study
    }
    else {
        # src/experiments/shared -> experiments -> src -> repo root
        $repoRoot = Split-Path (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent) -Parent
        $dir = Join-Path (Join-Path $repoRoot 'results') $Study
    }

    if ($Campaign -and -not $Explicit) {
        $dir = Join-Path $dir $Campaign
    }

    if (-not (Test-Path $dir)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
    return (Resolve-Path $dir).Path
}
