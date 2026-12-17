<#
.SYNOPSIS
    One-command end-to-end entrypoint for CitiBike-StationPulse (Checkpoint 6).
.EXAMPLE
    .\run.ps1
    .\run.ps1 --date 2024-01-15 --serving-output-md reports/serving_output_sample.md
    .\run.ps1 --dry-run
#>
$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$PythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $PythonExe)) {
    $PythonExe = "python"
}
& $PythonExe (Join-Path $RepoRoot "src\run_pipeline.py") @args
exit $LASTEXITCODE
