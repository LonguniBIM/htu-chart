<#
.SYNOPSIS
    WP2A daily 21:00 VN (Asia/Ho_Chi_Minh) launcher for the BT_7H research archive.
.DESCRIPTION
    Enforces POLARS_MAX_THREADS=2 prior to Python startup, clears deprecated PL_MAX_THREADS,
    and executes research.ops.daily_sync inside the isolated BT7H_RESEARCH_VENV.
#>
[CmdletBinding()]
param(
    [string]$RepoRoot = "D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app",
    [string]$PythonExe = "D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe",
    [switch]$HealGaps,
    [switch]$SkipMirror,
    [switch]$SkipGDriveExport,
    [switch]$EnableShadowCapture
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path -LiteralPath $PythonExe)) {
    Write-Error "Isolated research Python executable not found: $PythonExe"
    exit 1
}

# Enforce V01-RES thread policy and BelowNormal OS priority (IG-09 / B04 coexistence) before Python starts
Remove-Item Env:PL_MAX_THREADS -ErrorAction SilentlyContinue
$env:POLARS_MAX_THREADS = "2"
try {
    [System.Diagnostics.Process]::GetCurrentProcess().PriorityClass = [System.Diagnostics.ProcessPriorityClass]::BelowNormal
} catch {
}

$argsList = @("-m", "research.ops.daily_sync")
if ($HealGaps) { $argsList += "--heal-gaps" }
if ($SkipMirror) { $argsList += "--skip-mirror" }
if ($SkipGDriveExport) { $argsList += "--skip-gdrive-export" }
if ($EnableShadowCapture) { $argsList += "--enable-shadow-capture" }

Push-Location -LiteralPath $RepoRoot
try {
    & $PythonExe @argsList
    $exitCode = $LASTEXITCODE
} finally {
    Pop-Location
}

exit $exitCode
