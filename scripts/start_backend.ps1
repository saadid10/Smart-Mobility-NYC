# Start the project's read-only FastAPI server in this terminal. Never kills another process.
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$pythonExe = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonExe)) { throw 'Project .venv Python is missing. See docs/project_execution_guide.md.' }
& $pythonExe --version
if ($LASTEXITCODE -ne 0) { throw 'Project .venv Python could not start in this terminal.' }
try {
    $response = Invoke-RestMethod 'http://127.0.0.1:8000/api/streaming/summary' -TimeoutSec 2 -ErrorAction Stop
    if ($response.animation.active_spark_query -eq $false -and $response.kpis.micro_batches -eq 24) {
        Write-Host 'Smart Mobility FastAPI already responds on port 8000.'
        return
    }
    throw 'Port 8000 responds, but the expected Smart Mobility API was not identified.'
} catch {
    try {
        $occupied = Test-NetConnection 127.0.0.1 -Port 8000 -InformationLevel Quiet -WarningAction SilentlyContinue
        if ($occupied) { throw 'Port 8000 is occupied by another or unidentified server. Stop it manually after identifying it.' }
    } catch {
        if ($_.Exception.Message -like 'Port 8000 is occupied*') { throw }
    }
}
Set-Location -LiteralPath $projectRoot
$env:PYTHONPATH = Join-Path $projectRoot 'backend'
& $pythonExe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
