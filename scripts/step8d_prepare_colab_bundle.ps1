# PowerShell fallback for the sandbox: same archive layout as the Python script.
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$feature = Join-Path $root 'data/processed/demand_features_2026_seasons_v1.parquet'
$target = Join-Path $root 'smart_mobility_training_bundle.zip'
if (Test-Path -LiteralPath $target) { throw "Archive existante : $target" }
$required = @('data/processed/step8c_manifest_v1.json','docs/step8C_feature_dictionary.md','docs/step8_ml_experiment_protocol.md','requirements-lock-tested.txt','scripts/step8d_protocol.py')
$paths = @((Get-ChildItem -LiteralPath $feature -Recurse -File | ForEach-Object FullName)) + @($required | ForEach-Object { Join-Path $root $_ })
$manifest8c = Get-Content -LiteralPath (Join-Path $root $required[0]) -Raw | ConvertFrom-Json
$count = 0
foreach ($m in $manifest8c.months.PSObject.Properties) { $count += [int]$m.Value.ml_output.rows }
if ($count -ne 599640) { throw "Volume 8C inattendu : $count" }
foreach ($m in $manifest8c.months.PSObject.Properties) {
    $number = [int]$m.Name.Substring(5,2)
    foreach ($part in $m.Value.ml_output.parts) {
        $source = Join-Path $feature "year=2026/month=$number/$($part.name)"
        if ((Get-Item -LiteralPath $source).Length -ne [int64]$part.bytes -or (Get-FileHash -LiteralPath $source -Algorithm SHA256).Hash.ToLowerInvariant() -ne $part.sha256) { throw "Part modifiée : $source" }
    }
}
$entries = @()
foreach ($file in $paths) {
    $item = Get-Item -LiteralPath $file
    $relative = $item.FullName.Substring($root.Length + 1).Replace('\','/')
    $entries += [ordered]@{ path=$relative; bytes=$item.Length; sha256=(Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash.ToLowerInvariant() }
}
$lock = Get-Content -LiteralPath (Join-Path $root 'requirements-lock-tested.txt') -Raw
$packages = [ordered]@{}
foreach ($name in @('pyspark','pyarrow','pandas')) {
    $match = [regex]::Match($lock, "(?m)^$name==([^\s]+)")
    $packages[$name] = if ($match.Success) { $match.Groups[1].Value } else { $null }
}
$metadata = [ordered]@{ bundle_version=1; feature_rows=599640; months=@('2026-01','2026-04','2026-07','2026-10'); files=$entries; local_versions=[ordered]@{ python='3.11.9 (.venv/pyvenv.cfg)'; platform='Windows'; packages=$packages; java_note='Vérifier java -version dans Colab' } }
Add-Type -AssemblyName System.IO.Compression
Add-Type -AssemblyName System.IO.Compression.FileSystem
$zip = [System.IO.Compression.ZipFile]::Open($target,[System.IO.Compression.ZipArchiveMode]::Create)
try {
    foreach ($file in $paths) {
        $relative = (Get-Item -LiteralPath $file).FullName.Substring($root.Length + 1).Replace('\','/')
        [System.IO.Compression.ZipFileExtensions]::CreateEntryFromFile($zip,$file,$relative,[System.IO.Compression.CompressionLevel]::Optimal) | Out-Null
    }
    $entry = $zip.CreateEntry('bundle_manifest.json')
    $writer = [System.IO.StreamWriter]::new($entry.Open(),[System.Text.UTF8Encoding]::new($false))
    try { $writer.Write(($metadata | ConvertTo-Json -Depth 20)) } finally { $writer.Dispose() }
} finally { $zip.Dispose() }
$archive = [System.IO.Compression.ZipFile]::OpenRead($target)
try { if ($archive.Entries.Count -ne ($paths.Count + 1)) { throw 'Nombre de fichiers ZIP incohérent' } } finally { $archive.Dispose() }
$size = (Get-Item -LiteralPath $target).Length
$sha = (Get-FileHash -LiteralPath $target -Algorithm SHA256).Hash.ToLowerInvariant()
Write-Output "ARCHIVE $target | $size octets | SHA-256 $sha"
