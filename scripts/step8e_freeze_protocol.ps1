$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$output = Join-Path $root 'data/processed/step8e_v1'
$path = Join-Path $output 'protocol_frozen.json'
if (Test-Path -LiteralPath $path) { throw "Protocole déjà figé : $path" }
$import = Get-Content -LiteralPath (Join-Path $root 'data/processed/step8d_colab_v1/import_manifest.json') -Raw | ConvertFrom-Json
$source = Get-Content -LiteralPath (Join-Path $root 'data/processed/step8c_manifest_v1.json') -Raw | ConvertFrom-Json
$pipelines = @($import.checkpoints | ForEach-Object {
    [ordered]@{ name=$_.name; checkpoint_zip_sha256=$_.zip_sha256;
                model_path="data/processed/step8d_colab_v1/pipelines/$($_.name)/PipelineModel" }
})
$manifest = [ordered]@{
    version = 1
    frozen_at_utc = [DateTime]::UtcNow.ToString('o')
    selected_model = 'jan_apr_LR'
    selection_rule = 'RMSE validation minimal, puis MAE, puis biais absolu ; sélection définitive 8D'
    pipelines = $pipelines
    source_features = 'data/processed/demand_features_2026_seasons_v1.parquet'
    source_8c_manifest_sha256 = (Get-FileHash -LiteralPath (Join-Path $root 'data/processed/step8c_manifest_v1.json') -Algorithm SHA256).Hash.ToLowerInvariant()
    source_8d_zip_sha256 = $import.source_zip_sha256
    baseline_features = @($source.baseline_features)
    model_inputs = @('Borough','service_zone','area_km2','zone_cum_mean','hour_num','dow_num','hour_sin','hour_cos','dow_sin','dow_cos','is_weekend_num','lag_1h','lag_2h','lag_24h','lag_168h','rolling_mean_3h','rolling_mean_24h')
    target = 'label = pickup_count'
    periods = [ordered]@{
        train_april = '2026-04-08T00:00:00 <= t < 2026-05-01T00:00:00'
        train_jan_apr = '2026-01-08T00:00:00 <= t < 2026-02-01T00:00:00 OU train_april'
        validation = '2026-07-08T00:00:00 <= t < 2026-07-20T00:00:00'
        test = '2026-07-20T00:00:00 <= t < 2026-08-01T00:00:00'
    }
    expected_rows = [ordered]@{ train_april=145176; train_jan_apr=296664; validation=75744; test=75744 }
    rolling_protocol = 'one-step-ahead: historiques strictement antérieurs, fenêtres réinitialisées au début de chaque mois'
    metrics = @('n','MAE','RMSE','R2','bias_prediction_minus_actual','negative_count','negative_fraction','inference_seconds')
    raw_prediction = 'prediction; métriques scientifiques principales et comparaison 8D'
    clipped_prediction = 'prediction_clipped = max(0, prediction); métriques secondaires et usage opérationnel'
    baselines = @('lag_24h','lag_168h')
    no_refit = $true
    no_model_reselection_on_test = $true
}
New-Item -ItemType Directory -Path $output -Force | Out-Null
$manifest | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $path -Encoding UTF8
Write-Output "FROZEN $path SHA256=$((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant())"
