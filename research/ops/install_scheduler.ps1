<#
.SYNOPSIS
    WP2A Windows Task Scheduler installer for the 21:00 Asia/Ho_Chi_Minh daily research archive sync.
.DESCRIPTION
    Defaults to -Mode DryRun so the task specification can be audited without mutating
    Windows Task Scheduler prior to IG-09 / B04 live coexistence PASS and Owner approval.
#>
[CmdletBinding()]
param(
    [ValidateSet("DryRun", "Install", "Uninstall", "Status")]
    [string]$Mode = "DryRun",
    [string]$TaskName = "BT7H_Daily_Research_Archive_2100VN",
    [string]$TriggerTime = "21:00",
    [string]$RepoRoot = "D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app",
    [string]$PythonExe = "D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe",
    [string]$LauncherScript = "D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\research\ops\run_daily_2100vn.ps1",
    [switch]$EnableShadowCapture
)

$ErrorActionPreference = "Stop"

$actionArguments = "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$LauncherScript`" -RepoRoot `"$RepoRoot`" -PythonExe `"$PythonExe`""
if ($EnableShadowCapture) {
    $actionArguments += " -EnableShadowCapture"
}

$spec = [ordered]@{
    schema_version          = "bt7h.ops.scheduler_spec.v1"
    task_name               = $TaskName
    timezone                = "Asia/Ho_Chi_Minh"
    trigger_daily_time      = $TriggerTime
    start_when_available    = $true
    multiple_instances      = "IgnoreNew"
    execution_time_limit    = "PT30M"
    polars_max_threads      = 2
    duckdb_memory_limit     = "2GiB"
    duckdb_threads          = 2
    rss_stop_threshold      = "4GiB"
    repo_root               = $RepoRoot
    python_exe              = $PythonExe
    launcher_script         = $LauncherScript
    enable_shadow_capture   = [bool]$EnableShadowCapture
    action_execute          = "powershell.exe"
    action_arguments        = $actionArguments
}

if ($Mode -eq "DryRun") {
    $spec | ConvertTo-Json -Depth 4
    exit 0
}

if ($Mode -eq "Status") {
    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($null -eq $existing) {
        [ordered]@{ task_name = $TaskName; installed = $false } | ConvertTo-Json
        exit 0
    }
    $info = Get-ScheduledTaskInfo -TaskName $TaskName -ErrorAction SilentlyContinue
    [ordered]@{
        task_name       = $TaskName
        installed       = $true
        state           = [string]$existing.State
        last_run_time   = if ($info) { [string]$info.LastRunTime } else { $null }
        next_run_time   = if ($info) { [string]$info.NextRunTime } else { $null }
        last_task_result = if ($info) { $info.LastTaskResult } else { $null }
    } | ConvertTo-Json
    exit 0
}

if ($Mode -eq "Uninstall") {
    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($null -ne $existing) {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    }
    [ordered]@{ task_name = $TaskName; status = "UNINSTALLED" } | ConvertTo-Json
    exit 0
}

if (-not (Test-Path -LiteralPath $PythonExe)) {
    Write-Error "Isolated research venv python not found: $PythonExe"
    exit 1
}
if (-not (Test-Path -LiteralPath $LauncherScript)) {
    Write-Error "Launcher script not found: $LauncherScript"
    exit 1
}

$action = New-ScheduledTaskAction `
    -Execute $spec.action_execute `
    -Argument $spec.action_arguments `
    -WorkingDirectory $RepoRoot

$trigger = New-ScheduledTaskTrigger -Daily -At $TriggerTime

$settings = New-ScheduledTaskSettingsSet `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 30) `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Description "BT_7H daily 21:00 VN bounded research archive sync, D:->E: mirror, and Tier-3 Drive export (POLARS_MAX_THREADS=2)." `
    -Force | Out-Null

[ordered]@{
    task_name            = $TaskName
    status               = "INSTALLED"
    trigger_daily_time   = $TriggerTime
    start_when_available = $true
} | ConvertTo-Json
exit 0
