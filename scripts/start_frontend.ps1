# Start Vite in this terminal. If port 5173 is occupied, inspect it instead of stopping a process.
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$frontendRoot = Join-Path $projectRoot 'frontend'
if (-not (Test-Path -LiteralPath (Join-Path $frontendRoot 'node_modules'))) { throw 'Run npm.cmd ci in frontend first.' }
try {
    $response = Invoke-WebRequest 'http://127.0.0.1:5173/' -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop
    if ($response.Content -match 'Smart Mobility') {
        Write-Host 'A Smart Mobility Vite page already responds on port 5173. Verify it in Edge.'
        return
    }
    throw 'Port 5173 responds, but this is not the expected Smart Mobility page.'
} catch {
    try {
        $occupied = Test-NetConnection 127.0.0.1 -Port 5173 -InformationLevel Quiet -WarningAction SilentlyContinue
        if ($occupied) { throw 'Port 5173 is occupied by another or unidentified server. Stop it manually after identifying it.' }
    } catch {
        if ($_.Exception.Message -like 'Port 5173 is occupied*') { throw }
    }
}
Set-Location -LiteralPath $frontendRoot
npm.cmd run dev -- --host 127.0.0.1 --port 5173
