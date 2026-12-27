$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$source = Join-Path $root 'artifacts/step8d_colab/smart_mobility_8d_results_v1.zip'
$notebook = Join-Path $root 'artifacts/step8d_colab/08D_MLlib_Multimonth_Training_Colab.ipynb'
$target = Join-Path $root 'data/processed/step8d_colab_v1'
if (Test-Path -LiteralPath $target) { throw "Destination existante : $target" }
$expected = @('april_LR','april_RF','april_GBT','jan_apr_LR','jan_apr_RF','jan_apr_GBT')
$zip = [System.IO.Compression.ZipFile]::OpenRead($source)
try {
    foreach ($entry in $zip.Entries) {
        if ($entry.FullName.StartsWith('/') -or $entry.FullName.Contains('..') -or $entry.FullName.Contains('\')) { throw "Chemin ZIP non sûr : $($entry.FullName)" }
        $stream = $entry.Open()
        try { $buffer = New-Object byte[] 65536; while ($stream.Read($buffer,0,$buffer.Length) -gt 0) {} } finally { $stream.Dispose() }
    }
    foreach ($name in $expected) {
        if ($null -eq $zip.GetEntry("checkpoints/$name.zip") -or $null -eq $zip.GetEntry("checkpoints/$name.json")) { throw "Checkpoint absent : $name" }
    }
    [System.IO.Compression.ZipFile]::ExtractToDirectory($source,$target)
} finally { $zip.Dispose() }
foreach ($name in $expected) {
    $inner = Join-Path $target "checkpoints/$name.zip"
    $directory = Join-Path $target "pipelines/$name"
    $z = [System.IO.Compression.ZipFile]::OpenRead($inner)
    try {
        foreach ($entry in $z.Entries) {
            if ($entry.FullName.StartsWith('/') -or $entry.FullName.Contains('..') -or $entry.FullName.Contains('\')) { throw "Chemin checkpoint non sûr : $($entry.FullName)" }
            $stream = $entry.Open()
            try { $buffer = New-Object byte[] 65536; while ($stream.Read($buffer,0,$buffer.Length) -gt 0) {} } finally { $stream.Dispose() }
        }
        if ($null -eq $z.GetEntry('record.json')) { throw "Record absent : $name" }
    } finally { $z.Dispose() }
    [System.IO.Compression.ZipFile]::ExtractToDirectory($inner,$directory)
    if (-not (Test-Path -LiteralPath (Join-Path $directory 'PipelineModel/metadata')) -or
        -not (Test-Path -LiteralPath (Join-Path $directory 'validation_predictions.parquet'))) { throw "Pipeline incomplet : $name" }
}
$manifest = [ordered]@{
    version = 1
    source_zip = 'artifacts/step8d_colab/smart_mobility_8d_results_v1.zip'
    source_zip_bytes = (Get-Item -LiteralPath $source).Length
    source_zip_sha256 = (Get-FileHash -LiteralPath $source -Algorithm SHA256).Hash.ToLowerInvariant()
    executed_notebook = 'artifacts/step8d_colab/08D_MLlib_Multimonth_Training_Colab.ipynb'
    executed_notebook_sha256 = (Get-FileHash -LiteralPath $notebook -Algorithm SHA256).Hash.ToLowerInvariant()
    selected_pipeline = 'pipelines/jan_apr_LR/PipelineModel'
    checkpoints = @($expected | ForEach-Object { [ordered]@{ name=$_; zip_sha256=(Get-FileHash -LiteralPath (Join-Path $target "checkpoints/$_.zip") -Algorithm SHA256).Hash.ToLowerInvariant() } })
    extracted_files = @((Get-ChildItem -LiteralPath $target -Recurse -File | Where-Object { $_.Name -ne 'import_manifest.json' } | ForEach-Object {
        [ordered]@{ path=$_.FullName.Substring($target.Length + 1).Replace('\','/'); bytes=$_.Length;
                    sha256=(Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant() }
    }))
}
$manifest | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $target 'import_manifest.json') -Encoding UTF8
Write-Output "IMPORTED $target"
