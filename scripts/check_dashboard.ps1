# Run from any directory. Read-only checks; never starts Spark or stops a process.
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$pythonExe = Join-Path $projectRoot '.venv\Scripts\python.exe'
$lockFile = Join-Path $projectRoot 'requirements-lock-tested.txt'
$npmLock = Join-Path $projectRoot 'frontend\package-lock.json'

Write-Host "Project: $projectRoot"
if (-not (Test-Path -LiteralPath $pythonExe)) { throw 'Project .venv Python is missing.' }
if (-not (Test-Path -LiteralPath $lockFile)) { throw 'Tested Python dependency lock is missing.' }
if (-not (Test-Path -LiteralPath $npmLock)) { throw 'npm package-lock.json is missing.' }
& $pythonExe --version
if ($LASTEXITCODE -ne 0) { throw 'Project .venv Python could not start in this terminal.' }
node --version
if ($LASTEXITCODE -ne 0) { throw 'Node.js could not start.' }
npm.cmd --version
if ($LASTEXITCODE -ne 0) { throw 'npm could not start.' }
java -version
if ($LASTEXITCODE -ne 0) { throw 'Java could not start.' }
Write-Host 'Local prerequisites found. No Spark process was started.'
