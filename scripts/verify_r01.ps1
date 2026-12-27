# Run from an interactive PowerShell session where the Microsoft Store Python works.
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Set-Location -LiteralPath $projectRoot
$venvPython = (Resolve-Path '.\.venv\Scripts\python.exe').Path

function Assert-NativeSuccess([string]$step) {
    if ($LASTEXITCODE -ne 0) { throw "$step failed with exit code $LASTEXITCODE" }
}

$versionCheck = @'
import sys
from pathlib import Path

print(sys.version)
print(sys.executable)
print(sys.base_prefix)
assert sys.version_info[:3] == (3, 11, 9)
assert sys.prefix != sys.base_prefix
assert "temp" not in str(Path(sys.base_prefix)).lower()
'@
$versionCheck | & $venvPython -
Assert-NativeSuccess 'Python 3.11.9'
& $venvPython -m pip install -r requirements.txt -r backend\requirements.txt -c constraints-tested-temp.txt
Assert-NativeSuccess 'Dependency installation'
$importCheck = @'
import pyspark
import pyarrow
import geopandas
import fastapi
import uvicorn
import requests
import bs4
import tqdm
import pandas
import pydantic
import pytest
import httpx
print("IMPORTS_OK")
'@
$importCheck | & $venvPython -
Assert-NativeSuccess 'Imports'
& $venvPython -m pip check
Assert-NativeSuccess 'pip check'

$env:PYSPARK_PYTHON = $venvPython
$env:PYSPARK_DRIVER_PYTHON = $venvPython
Write-Output "PYSPARK_PYTHON=$env:PYSPARK_PYTHON"
Write-Output "PYSPARK_DRIVER_PYTHON=$env:PYSPARK_DRIVER_PYTHON"

Push-Location backend
try {
    & $venvPython -m pytest -q -p no:cacheprovider tests\test_api.py
    Assert-NativeSuccess '7 backend tests'
} finally {
    Pop-Location
}
& $venvPython scripts\test_download_data.py
Assert-NativeSuccess '4 D01 tests'
& $venvPython scripts\test_temporal_contract.py
Assert-NativeSuccess '2 T01 tests'
& $venvPython scripts\test_pyspark_worker.py
Assert-NativeSuccess 'PySpark worker test'

$lockTemp = 'requirements-lock-tested.txt.part'
try {
    $frozenVersions = & $venvPython -m pip freeze --all
    Assert-NativeSuccess 'pip freeze'
    $frozenVersions | Set-Content -LiteralPath $lockTemp -Encoding utf8
    Move-Item -LiteralPath $lockTemp -Destination 'requirements-lock-tested.txt' -Force
} finally {
    if (Test-Path -LiteralPath $lockTemp) { Remove-Item -LiteralPath $lockTemp }
}
Write-Output 'R01_CHECKS_OK'
