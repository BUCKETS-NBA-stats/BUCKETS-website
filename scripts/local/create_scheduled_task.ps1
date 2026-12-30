# scripts/local/create_scheduled_task.ps1
#
# Run ONCE from an elevated (admin) PowerShell to register the BUCKETS daily refresh task.
# Usage:
#   Set-Location C:\BUCKETS\prod
#   .\scripts\local\create_scheduled_task.ps1
#
# Requirements:
#   - Must be run as Administrator
#   - Machine timezone should be set to Central Time for the triggers to be correct
#
# The task fires at 8, 9, 10, 11 and 12 each morning. NBA.com posts the night's tracking data some time
# between about 7:30 and 10:30 Central; each try refreshes only once the newest night is all posted,
# the noon try refreshes anyway, and a try after the day's refresh stops at once (update.ps1).
# Running this again replaces the task's triggers.
#
# Log output: C:\BUCKETS\prod\logs\update.log  (written by update.ps1 itself)

$ErrorActionPreference = "Stop"

$TaskName   = "BUCKETS Daily Refresh (2025-26)"
$ScriptPath = "C:\BUCKETS\prod\scripts\local\update.ps1"
$WorkingDir = "C:\BUCKETS\prod"
$RunTimes   = @("08:00", "09:00", "10:00", "11:00", "12:00")

# ---- Check for admin rights ----
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator
)
if (-not $isAdmin) {
    throw "This script must be run from an elevated (Administrator) PowerShell."
}

# ---- Identify the user account the task will run as ----
$RunAsUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
Write-Host "Task will run as: $RunAsUser"
Write-Host "Enter your Windows password so the task can run when you are logged out."
Write-Host ""
$SecurePassword = Read-Host -Prompt "Windows password for $RunAsUser" -AsSecureString
$PlainPassword  = [Runtime.InteropServices.Marshal]::PtrToStringAuto(
    [Runtime.InteropServices.Marshal]::SecureStringToBSTR($SecurePassword)
)

try {
    # ---- Action ----
    $Action = New-ScheduledTaskAction `
        -Execute    "powershell.exe" `
        -Argument   "-ExecutionPolicy Bypass -NonInteractive -WindowStyle Hidden -File `"$ScriptPath`"" `
        -WorkingDirectory $WorkingDir

    # ---- Triggers: daily at each of $RunTimes (machine local time) ----
    $Trigger = @($RunTimes | ForEach-Object { New-ScheduledTaskTrigger -Daily -At $_ })

    # ---- Settings ----
    $Settings = New-ScheduledTaskSettingsSet `
        -MultipleInstances    IgnoreNew `
        -ExecutionTimeLimit   (New-TimeSpan -Hours 2) `
        -StartWhenAvailable `
        -WakeToRun `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries

    # ---- Register ----
    Register-ScheduledTask `
        -TaskName  $TaskName `
        -Action    $Action `
        -Trigger   $Trigger `
        -Settings  $Settings `
        -RunLevel  Highest `
        -User      $RunAsUser `
        -Password  $PlainPassword `
        -Force `
        -ErrorAction Stop | Out-Null

    # Register-ScheduledTask can fail without stopping the script (a wrong password, for one), so
    # read the task back
    $Registered = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $Registered -or @($Registered.Triggers).Count -ne $RunTimes.Count) {
        throw "The task wasn't registered (or kept its old times). Check the password: it's your Microsoft account password, not the PIN."
    }

    Write-Host ""
    Write-Host "Task registered successfully."
    Write-Host "  Name      : $TaskName"
    Write-Host "  Runs at   : $($RunTimes -join ', ') daily (machine local time)"
    Write-Host "  Script    : $ScriptPath"
    Write-Host "  Work dir  : $WorkingDir"
    Write-Host "  Log file  : $WorkingDir\logs\update.log"
    Write-Host ""
    Write-Host "Useful commands:"
    Write-Host "  Verify : Get-ScheduledTask -TaskName '$TaskName' | Get-ScheduledTaskInfo"
    Write-Host "  Run now: Start-ScheduledTask -TaskName '$TaskName'"
    Write-Host "  Remove : Unregister-ScheduledTask -TaskName '$TaskName' -Confirm:`$false"
}
finally {
    # Clear plaintext password from memory
    $PlainPassword = $null
    [System.GC]::Collect()
}
