$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Set-Location -LiteralPath $projectRoot
& .\.venv\Scripts\python.exe scripts/probe_setup.py
if ($LASTEXITCODE -ne 0) { throw 'Setup probe failed. Inspect the diagnostic output above.' }
Write-Host 'Alpaca and SEC credentials are checked inside the application without printing secrets.'
