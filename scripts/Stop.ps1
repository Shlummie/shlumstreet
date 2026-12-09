param([switch]$KeepInterface)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
try {
    $status = Invoke-RestMethod -Uri 'http://127.0.0.1:8765/api/status' -TimeoutSec 2
    Invoke-RestMethod -Uri 'http://127.0.0.1:8765/api/lifecycle/stop' -Method Post -Headers @{'X-Shlum-Token'=$status.token} -TimeoutSec 10 | Out-Null
    if (-not $KeepInterface) { Invoke-RestMethod -Uri 'http://127.0.0.1:8765/api/shutdown' -Method Post -Headers @{'X-Shlum-Token'=$status.token} -TimeoutSec 10 | Out-Null }
} catch { Write-Host 'The interface was unavailable; checking the owned server process.' }
if ($KeepInterface) { Write-Host 'Research checkpointed; the interface remains available.'; exit 0 }
$recordPath = Join-Path $projectRoot 'var\server-process.json'
if (Test-Path -LiteralPath $recordPath) {
    $record = Get-Content -LiteralPath $recordPath -Raw | ConvertFrom-Json
    $owned = Get-CimInstance Win32_Process -Filter "ProcessId = $($record.pid)"
    if ($owned) {
        $actualExe = [System.IO.Path]::GetFullPath($owned.ExecutablePath)
        $expectedExe = [System.IO.Path]::GetFullPath($record.executable)
        if ($record.root -ne $projectRoot -or $actualExe -ne $expectedExe -or $owned.CommandLine -notlike '*uvicorn shlumstreet.api:app*') { throw 'PID ownership mismatch; refusing to stop an unrelated process.' }
        # The API has already canceled turns and workers and saved its checkpoint.
        $expectedStart = [DateTimeOffset]::Parse($record.started).UtcDateTime
        if ([Math]::Abs(($owned.CreationDate.ToUniversalTime() - $expectedStart).TotalSeconds) -gt 10) { throw 'PID was reused; refusing to stop an unrelated process.' }
        & taskkill.exe /PID $record.pid /T /F | Out-Null
        Wait-Process -Id $record.pid -Timeout 5 -ErrorAction SilentlyContinue
    }
}
$listener = Get-NetTCPConnection -LocalPort 8765 -State Listen -ErrorAction SilentlyContinue
if ($listener) { throw 'Port 8765 still has a listener. Inspect its owner before stopping anything else.' }
Write-Host 'ShlumStreet stopped; port 8765 is closed. Saved evidence remains in var\.'
