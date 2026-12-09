param([switch]$NoBrowser)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$python = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) { throw 'Run scripts\Setup.ps1 first.' }
$statePath = Join-Path $projectRoot 'var'
New-Item -ItemType Directory -Path $statePath -Force | Out-Null
try {
    $existing = Invoke-RestMethod -Uri 'http://127.0.0.1:8765/api/status' -TimeoutSec 2
    if ($existing.session) {
        Write-Host 'ShlumStreet is already available at http://127.0.0.1:8765'
        if (-not $NoBrowser) { Start-Process 'http://127.0.0.1:8765' }
        exit 0
    }
} catch { }
$process = Start-Process -FilePath $python -ArgumentList '-m','uvicorn','shlumstreet.api:app','--host','127.0.0.1','--port','8765','--no-access-log' -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $statePath 'server.stdout.log') -RedirectStandardError (Join-Path $statePath 'server.stderr.log')
@{pid=$process.Id;root=$projectRoot;started=(Get-Date).ToUniversalTime().ToString('o');executable=$python} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $statePath 'server-process.json') -Encoding UTF8
$ready = $false
for ($attempt=0; $attempt -lt 30; $attempt++) {
    if ($process.HasExited) { throw 'Server exited. Read var\server.stderr.log.' }
    try { $response=Invoke-RestMethod -Uri 'http://127.0.0.1:8765/api/status' -TimeoutSec 1; $ready=$true; break } catch { Start-Sleep -Milliseconds 300 }
}
if (-not $ready) { throw 'Server did not become ready. Read var\server.stderr.log.' }
Write-Host 'ShlumStreet: http://127.0.0.1:8765'
Write-Host 'The app is idle. Use Start or Resume in its interface to authorize research.'
if (-not $NoBrowser) { Start-Process 'http://127.0.0.1:8765' }
