"""Étape 5 — Prédiction de la demande horaire par zone avec Apache Spark MLlib.

Stratégie méthodologique :
- Prédiction à horizon 1 heure (rolling one-step-ahead) sur l'ensemble des 263
  zones géographiques NYC (sans filtrage anticipé sur is_active_zone).
- Features strictement causales (lags 1h, 2h, 24h, 168h et moyennes glissantes
  sur le passé uniquement, variables calendaires et attributs de zone).
- Séparation chronologique stricte 70 % entraînement / 15 % validation / 15 % test.
- Ajustement des encodeurs (StringIndexer, OneHotEncoder) uniquement sur le train.
- Comparaison Baseline (lag 24h, lag 168h) vs RandomForestRegressor vs GBTRegressor.
- Évaluation MAE, RMSE et R² sur les 263 zones et en complément sur les 258 zones actives.
"""

from __future__ import annotations

import math
import os
from pathlib import Path
import shutil
import sys
import time

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

HOURLY_PARQUET = Path("data/processed/hourly_demand.parquet")
MODEL_DIR = Path("data/processed/models/demand_best_model")
PREDICTIONS_PARQUET = Path("data/processed/ml_predictions.parquet")

MIN_CAUSAL_HOUR = "2026-10-08 00:00:00"  # Après les 168 premières heures (lag_168h)


def create_spark_session() -> SparkSession:
    """Initialiser une SparkSession locale adaptée à 8 Go de RAM sous Windows."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.appName("Step5_MLlib_HourlyDemand")
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def evaluate_regression(
    df_pred: DataFrame,
    prediction_col: str,
    label_col: str = "pickup_count",
) -> dict[str, float]:
    """Calculer MAE, RMSE et R² avec RegressionEvaluator."""
    df_eval = df_pred.select(
        F.col(label_col).cast("double").alias("label_eval"),
        F.col(prediction_col).cast("double").alias("pred_eval"),
    )
    metrics: dict[str, float] = {}
    for metric_name in ("mae", "rmse", "r2"):
        evaluator = RegressionEvaluator(
            labelCol="label_eval",
            predictionCol="pred_eval",
            metricName=metric_name,
        )
        metrics[metric_name] = float(evaluator.evaluate(df_eval))
    return metrics


def evaluate_both_scopes(
    df_pred: DataFrame,
    prediction_col: str,
) -> tuple[dict[str, float], dict[str, float]]:
    """Évaluer sur les 263 zones (principal) et sur les 258 zones actives (complément)."""
    m_all = evaluate_regression(df_pred, prediction_col)
    m_active = evaluate_regression(
        df_pred.filter(F.col("is_active_zone") == F.lit(True)), prediction_col
    )
    return m_all, m_active


def save_parquet_safely(df: DataFrame, target_path: Path, num_parts: int = 2) -> None:
    """Écrire un Parquet de façon atomique sans altérer les données existantes."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(target_path.name + ".tmp")
    if tmp_path.exists():
        shutil.rmtree(tmp_path)
    df.coalesce(num_parts).write.mode("overwrite").parquet(str(tmp_path))
    if target_path.exists():
        shutil.rmtree(target_path)
    tmp_path.rename(target_path)


def save_model_safely(model: PipelineModel, target_path: Path) -> None:
    """Sauvegarder le PipelineModel MLlib de façon atomique."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(target_path.name + ".tmp")
    if tmp_path.exists():
        shutil.rmtree(tmp_path)
    model.write().overwrite().save(str(tmp_path))
    if target_path.exists():
        shutil.rmtree(target_path)
    tmp_path.rename(target_path)


def extract_feature_names(df_assembled: DataFrame, features_col: str = "features") -> list[str]:
    """Extraire les noms lisibles des composantes du vecteur de features MLlib."""
    attrs = df_assembled.schema[features_col].metadata.get("ml_attr", {}).get("attrs", {})
    indexed: dict[int, str] = {}
    for attr_type in ("numeric", "binary", "nominal"):
        for item in attrs.get(attr_type, []):
            indexed[int(item["idx"])] = str(item["name"])
    if not indexed:
        return []
    return [indexed.get(i, f"feat_{i}") for i in range(max(indexed.keys()) + 1)]


def build_causal_features(df_hourly: DataFrame) -> DataFrame:
    """Construire les variables strictement causales (horizon 1h, aucune fuite)."""
    w_zone = Window.partitionBy("PULocationID").orderBy("pickup_hour")

    df_feat = (
        df_hourly.withColumn("PULocationID_str", F.col("PULocationID").cast("string"))
        # Lags strictement passés (aucune donnée >= t)
        .withColumn("lag_1h", F.lag("pickup_count", 1).over(w_zone).cast("double"))
        .withColumn("lag_2h", F.lag("pickup_count", 2).over(w_zone).cast("double"))
        .withColumn("lag_24h", F.lag("pickup_count", 24).over(w_zone).cast("double"))
        .withColumn("lag_168h", F.lag("pickup_count", 168).over(w_zone).cast("double"))
        # Moyennes glissantes causales sur [t-3, t-1], [t-24, t-1] et moyenne
        # cumulative strictement passée par zone (initialisée sur 01–07 oct.)
        .withColumn(
            "rolling_mean_3h",
            F.avg("pickup_count").over(w_zone.rowsBetween(-3, -1)).cast("double"),
        )
        .withColumn(
            "rolling_mean_24h",
            F.avg("pickup_count").over(w_zone.rowsBetween(-24, -1)).cast("double"),
        )
        .withColumn(
            "zone_cum_mean",
            F.avg("pickup_count").over(
                w_zone.rowsBetween(Window.unboundedPreceding, -1)
            ).cast("double"),
        )
        # Encodages cycliques calendaires (connus d'avance pour l'heure cible t)
        .withColumn(
            "hour_sin",
            F.sin(F.lit(2.0 * math.pi) * F.col("hour") / F.lit(24.0)),
        )
        .withColumn(
            "hour_cos",
            F.cos(F.lit(2.0 * math.pi) * F.col("hour") / F.lit(24.0)),
        )
        .withColumn(
            "dow_sin",
            F.sin(F.lit(2.0 * math.pi) * (F.col("day_of_week") - F.lit(1)) / F.lit(7.0)),
        )
        .withColumn(
            "dow_cos",
            F.cos(F.lit(2.0 * math.pi) * (F.col("day_of_week") - F.lit(1)) / F.lit(7.0)),
        )
        .withColumn("is_weekend_num", F.col("is_weekend").cast("double"))
        .withColumn("hour_num", F.col("hour").cast("double"))
        .withColumn("dow_num", F.col("day_of_week").cast("double"))
        .withColumn("label", F.col("pickup_count").cast("double"))
        # Conserver uniquement les heures >= 2026-10-08 00:00 (après démarrage lag_168h)
        .filter(F.col("pickup_hour") >= F.lit(MIN_CAUSAL_HOUR).cast("timestamp"))
        # Exclure explicitement les métriques contemporaines de l'heure t (anti-leakage)
        .select(
            "PULocationID",
            "PULocationID_str",
            "Borough",
            "Zone",
            "service_zone",
            "area_km2",
            "is_active_zone",
            "pickup_hour",
            "pickup_date",
            "hour",
            "day_of_week",
            "is_weekend",
            "pickup_count",
            "label",
            "hour_num",
            "dow_num",
            "hour_sin",
            "hour_cos",
            "dow_sin",
            "dow_cos",
            "is_weekend_num",
            "lag_1h",
            "lag_2h",
            "lag_24h",
            "lag_168h",
            "rolling_mean_3h",
            "rolling_mean_24h",
            "zone_cum_mean",
        )
    )
    return df_feat


def print_metrics_line(
    name: str, split: str, m_all: dict[str, float], m_active: dict[str, float], elapsed: float | None = None
) -> None:
    """Afficher de façon homogène les métriques sur 263 et 258 zones."""
    time_txt = f" | {elapsed:.2f} s" if elapsed is not None else ""
    print(
        f"  [{split:<4}] {name:<26} | "
        f"263 zones -> MAE={m_all['mae']:.3f}, RMSE={m_all['rmse']:.3f}, R2={m_all['r2']:.4f} | "
        f"258 actives -> MAE={m_active['mae']:.3f}, RMSE={m_active['rmse']:.3f}, R2={m_active['r2']:.4f}"
        f"{time_txt}"
    )


def main() -> int:
    """Exécuter la chaîne complète MLlib : features, split 70/15/15, entraînement et évaluation."""
    if not HOURLY_PARQUET.exists():
        raise FileNotFoundError(f"Fichier introuvable : {HOURLY_PARQUET}")

    t_global = time.perf_counter()
    spark = create_spark_session()

    try:
        df_hourly = spark.read.parquet(str(HOURLY_PARQUET))
        df_all = build_causal_features(df_hourly)

        # Contrôle d'absence de NULLs dans les features causales après 2026-10-08
        feature_check_cols = [
            "area_km2", "zone_cum_mean", "hour_num", "dow_num", "hour_sin", "hour_cos",
            "dow_sin", "dow_cos", "is_weekend_num",
            "lag_1h", "lag_2h", "lag_24h", "lag_168h",
            "rolling_mean_3h", "rolling_mean_24h", "label",
        ]
        null_row = df_all.agg(
            *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in feature_check_cols]
        ).first()
        assert null_row is not None
        non_zero_nulls = {c: int(null_row[c]) for c in feature_check_cols if int(null_row[c]) > 0}
        if non_zero_nulls:
            raise AssertionError(f"Valeurs nulles inattendues dans les features : {non_zero_nulls}")

        # Vérification mathématique de causalité stricte de zone_cum_mean (zone 237)
        warmup_stats_237 = (
            df_hourly.filter(
                (F.col("PULocationID") == 237)
                & (F.col("pickup_hour") < F.lit(MIN_CAUSAL_HOUR).cast("timestamp"))
            )
            .agg(
                F.count("*").alias("n_warmup"),
                F.avg("pickup_count").alias("expected_warmup_mean"),
                F.sum("pickup_count").alias("sum_warmup"),
            )
            .first()
        )
        first_two_237 = (
            df_all.filter(F.col("PULocationID") == 237)
            .select("pickup_hour", "pickup_count", "zone_cum_mean")
            .orderBy("pickup_hour")
            .limit(2)
            .collect()
        )
        assert warmup_stats_237 is not None and len(first_two_237) == 2
        n_warm = int(warmup_stats_237["n_warmup"])
        exp_t0 = float(warmup_stats_237["expected_warmup_mean"])
        sum_warm = float(warmup_stats_237["sum_warmup"])
        obs_t0 = float(first_two_237[0]["zone_cum_mean"])
        obs_t1 = float(first_two_237[1]["zone_cum_mean"])
        y_t0 = float(first_two_237[0]["pickup_count"])
        exp_t1 = (sum_warm + y_t0) / (n_warm + 1)
        if abs(obs_t0 - exp_t0) > 1e-9 or abs(obs_t1 - exp_t1) > 1e-9:
            raise AssertionError(
                f"Fuite détectée dans zone_cum_mean : t0={obs_t0} (att={exp_t0}), t1={obs_t1} (att={exp_t1})"
            )
        print(
            f"=== 0. CONTRÔLE CAUSALITÉ zone_cum_mean (ZONE 237) ===\n"
            f"  Warmup 01–07 oct. ({n_warm} h) -> zone_cum_mean(08/10 00h) = {obs_t0:.6f} (exact)\n"
            f"  Après 00h (y={int(y_t0)})          -> zone_cum_mean(08/10 01h) = {obs_t1:.6f} (exact)"
        )

        # ------------------------------------------------------------------
        # 1. Séparation chronologique stricte 70 % / 15 % / 15 %
        # ------------------------------------------------------------------
        hours = [
            r["pickup_hour"]
            for r in df_all.select("pickup_hour").distinct().orderBy("pickup_hour").collect()
        ]
        n_hours = len(hours)
        train_end_idx = int(n_hours * 0.70)
        val_end_idx = int(n_hours * 0.85)

        train_end_ts = hours[train_end_idx - 1]
        val_start_ts = hours[train_end_idx]
        val_end_ts = hours[val_end_idx - 1]
        test_start_ts = hours[val_end_idx]

        df_train_raw = df_all.filter(F.col("pickup_hour") <= F.lit(train_end_ts))
        df_val_raw = df_all.filter(
            (F.col("pickup_hour") >= F.lit(val_start_ts))
            & (F.col("pickup_hour") <= F.lit(val_end_ts))
        )
        df_test_raw = df_all.filter(F.col("pickup_hour") >= F.lit(test_start_ts))

        n_train = df_train_raw.count()
        n_val = df_val_raw.count()
        n_test = df_test_raw.count()
        n_total = n_train + n_val + n_test

        # Assertions anti-fuite temporelle
        assert train_end_ts < val_start_ts and val_end_ts < test_start_ts
        assert n_total == n_hours * 263, f"Incohérence lignes : {n_total} vs {n_hours * 263}"

        print("=== 1. SÉPARATION CHRONOLOGIQUE STRICTE (263 ZONES) ===")
        print(f"  Heures exploitables (>= {MIN_CAUSAL_HOUR}) : {n_hours} h ({n_total:,} lignes)")
        print(f"  Train (70 %) : {hours[0]} -> {train_end_ts} | {train_end_idx} h | {n_train:,} lignes ({n_train/n_total*100:.1f} %)")
        print(f"  Val   (15 %) : {val_start_ts} -> {val_end_ts} | {val_end_idx - train_end_idx} h | {n_val:,} lignes ({n_val/n_total*100:.1f} %)")
        print(f"  Test  (15 %) : {test_start_ts} -> {hours[-1]} | {n_hours - val_end_idx} h | {n_test:,} lignes ({n_test/n_total*100:.1f} %)")

        # ------------------------------------------------------------------
        # 2. Ajustement du préprocesseur StringIndexer/OneHotEncoder UNIQUEMENT
        #    sur le Train (aucune table externe requise : zone_cum_mean est déjà
        #    calculée de manière strictement causale dans build_causal_features)
        # ------------------------------------------------------------------
        preproc_pipeline = Pipeline(
            stages=[
                StringIndexer(inputCol="Borough", outputCol="borough_idx", handleInvalid="keep"),
                StringIndexer(inputCol="service_zone", outputCol="service_idx", handleInvalid="keep"),
                OneHotEncoder(
                    inputCols=["borough_idx", "service_idx"],
                    outputCols=["borough_ohe", "service_ohe"],
                    handleInvalid="keep",
                ),
                VectorAssembler(
                    inputCols=[
                        "borough_ohe",
                        "service_ohe",
                        "area_km2",
                        "zone_cum_mean",
                        "hour_num",
                        "dow_num",
                        "hour_sin",
                        "hour_cos",
                        "dow_sin",
                        "dow_cos",
                        "is_weekend_num",
                        "lag_1h",
                        "lag_2h",
                        "lag_24h",
                        "lag_168h",
                        "rolling_mean_3h",
                        "rolling_mean_24h",
                    ],
                    outputCol="features",
                ),
            ]
        )

        t0 = time.perf_counter()
        preproc_model = preproc_pipeline.fit(df_train_raw)
        t_preproc = time.perf_counter() - t0

        keep_cols = [
            "PULocationID", "Borough", "Zone", "is_active_zone",
            "pickup_hour", "pickup_date", "hour", "day_of_week", "is_weekend",
            "pickup_count", "label", "lag_1h", "lag_24h", "lag_168h", "features",
        ]
        train_df = preproc_model.transform(df_train_raw).select(*keep_cols).cache()
        val_df = preproc_model.transform(df_val_raw).select(*keep_cols).cache()
        test_df = preproc_model.transform(df_test_raw).select(*keep_cols).cache()

        # Matérialisation contrôlée des 3 splits réduits (< 60 Mo en RAM)
        _ = (train_df.count(), val_df.count(), test_df.count())
        feature_names = extract_feature_names(train_df, "features")
        print(f"\n=== 2. PRÉPROCESSEUR AJUSTÉ SUR TRAIN UNIQUEMENT [{t_preproc:.2f} s] ===")
        print(f"  Dimension du vecteur features : {len(feature_names)} composantes")

        # ------------------------------------------------------------------
        # 3. Baselines (lag_24h et lag_168h) sur Validation et Test
        # ------------------------------------------------------------------
        print("\n=== 3. ÉVALUATION DES BASELINES ===")
        val_b24_all, val_b24_act = evaluate_both_scopes(val_df, "lag_24h")
        test_b24_all, test_b24_act = evaluate_both_scopes(test_df, "lag_24h")
        val_b168_all, val_b168_act = evaluate_both_scopes(val_df, "lag_168h")
        test_b168_all, test_b168_act = evaluate_both_scopes(test_df, "lag_168h")

        print_metrics_line("Baseline (lag_24h)", "VAL", val_b24_all, val_b24_act)
        print_metrics_line("Baseline (lag_168h)", "VAL", val_b168_all, val_b168_act)
        print_metrics_line("Baseline (lag_24h)", "TEST", test_b24_all, test_b24_act)
        print_metrics_line("Baseline (lag_168h)", "TEST", test_b168_all, test_b168_act)

        # ------------------------------------------------------------------
        # 4. Entraînement séquentiel RandomForestRegressor & GBTRegressor
        #    (sélection des hyperparamètres EXCLUSIVEMENT sur Validation)
        # ------------------------------------------------------------------
        candidates = [
            (
                "RF_trees30_depth8",
                RandomForestRegressor(
                    featuresCol="features", labelCol="label",
                    numTrees=30, maxDepth=8, subsamplingRate=0.8, seed=42,
                ),
            ),
            (
                "RF_trees40_depth10",
                RandomForestRegressor(
                    featuresCol="features", labelCol="label",
                    numTrees=40, maxDepth=10, subsamplingRate=0.8, seed=42,
                ),
            ),
            (
                "GBT_iter30_depth5_lr0.10",
                GBTRegressor(
                    featuresCol="features", labelCol="label",
                    maxIter=30, maxDepth=5, stepSize=0.10, subsamplingRate=0.8, seed=42,
                ),
            ),
            (
                "GBT_iter50_depth6_lr0.08",
                GBTRegressor(
                    featuresCol="features", labelCol="label",
                    maxIter=50, maxDepth=6, stepSize=0.08, subsamplingRate=0.8, seed=42,
                ),
            ),
        ]

        print("\n=== 4. ENTRAÎNEMENT ET SÉLECTION SUR VALIDATION ===")
        results_val: list[dict] = []
        best_entry: dict | None = None

        for model_name, estimator in candidates:
            t_start = time.perf_counter()
            reg_model = estimator.fit(train_df)
            fit_sec = time.perf_counter() - t_start

            # Transformer d'abord pour obtenir "prediction", puis clipper à >= 0
            val_scored = reg_model.transform(val_df).withColumn(
                "pred_clipped",
                F.when(F.col("prediction") < 0.0, F.lit(0.0)).otherwise(F.col("prediction")),
            )
            val_all, val_act = evaluate_both_scopes(val_scored, "pred_clipped")
            print_metrics_line(model_name, "VAL", val_all, val_act, elapsed=fit_sec)

            entry = {
                "name": model_name,
                "model": reg_model,
                "fit_sec": fit_sec,
                "val_all": val_all,
                "val_act": val_act,
            }
            results_val.append(entry)
            if best_entry is None or val_all["rmse"] < best_entry["val_all"]["rmse"]:
                best_entry = entry

        assert best_entry is not None
        best_name = best_entry["name"]
        best_reg_model = best_entry["model"]
        print(
            f"\n>>> Meilleur modèle sélectionné sur Validation : {best_name} "
            f"(RMSE Val 263 zones = {best_entry['val_all']['rmse']:.3f})"
        )

        # ------------------------------------------------------------------
        # 5. Évaluation finale indépendante sur Test (meilleur RF, meilleur GBT
        #    et modèle retenu)
        # ------------------------------------------------------------------
        print("\n=== 5. ÉVALUATION FINALE SUR LE JEU DE TEST INDÉPENDANT ===")
        best_rf = min(
            (r for r in results_val if r["name"].startswith("RF_")),
            key=lambda r: r["val_all"]["rmse"],
        )
        best_gbt = min(
            (r for r in results_val if r["name"].startswith("GBT_")),
            key=lambda r: r["val_all"]["rmse"],
        )

        for label_entry in (best_rf, best_gbt):
            test_scored = label_entry["model"].transform(test_df).withColumn(
                "pred_clipped",
                F.when(F.col("prediction") < 0.0, F.lit(0.0)).otherwise(F.col("prediction")),
            )
            t_all, t_act = evaluate_both_scopes(test_scored, "pred_clipped")
            suffix = " [RETENU]" if label_entry["name"] == best_name else ""
            print_metrics_line(label_entry["name"] + suffix, "TEST", t_all, t_act)

        # ------------------------------------------------------------------
        # 6. Importance des variables & Analyse d'erreurs sur Test
        # ------------------------------------------------------------------
        print(f"\n=== 6. TOP 15 VARIABLES IMPORTANTES ({best_name}) ===")
        importances = best_reg_model.featureImportances.toArray().tolist()
        paired = sorted(
            zip(feature_names, importances), key=lambda kv: kv[1], reverse=True
        )[:15]
        for rank, (fname, imp) in enumerate(paired, start=1):
            print(f"  {rank:>2}. {fname:<30} : {imp:.4f}")

        # Prédictions Validation + Test du modèle retenu
        def format_preds(df_split: DataFrame, split_label: str) -> DataFrame:
            return (
                best_reg_model.transform(df_split)
                .withColumn(
                    "pred_best_model",
                    F.round(
                        F.when(F.col("prediction") < 0.0, F.lit(0.0)).otherwise(
                            F.col("prediction")
                        ),
                        2,
                    ),
                )
                .withColumn("split", F.lit(split_label))
                .withColumn("model_name", F.lit(best_name))
                .select(
                    "split",
                    "model_name",
                    "PULocationID",
                    "Borough",
                    "Zone",
                    "is_active_zone",
                    "pickup_hour",
                    "pickup_date",
                    "hour",
                    "day_of_week",
                    "is_weekend",
                    "lag_1h",
                    "lag_24h",
                    "lag_168h",
                    F.col("pickup_count").alias("actual_pickup_count"),
                    F.col("lag_24h").alias("pred_baseline_lag24"),
                    "pred_best_model",
                )
            )

        df_val_preds = format_preds(val_df, "val")
        df_test_preds = format_preds(test_df, "test")

        print("\n=== 7. ANALYSE DES ERREURS SUR TEST (PAR JOUR ET PAR HEURE) ===")
        df_test_err = df_test_preds.withColumn(
            "abs_err", F.abs(F.col("actual_pickup_count") - F.col("pred_best_model"))
        ).withColumn(
            "sq_err", F.pow(F.col("actual_pickup_count") - F.col("pred_best_model"), 2)
        )
        print("  Par jour du test (263 zones) :")
        (
            df_test_err.groupBy("pickup_date")
            .agg(
                F.count("*").alias("n"),
                F.round(F.avg("actual_pickup_count"), 2).alias("moy_reelle"),
                F.round(F.avg("pred_best_model"), 2).alias("moy_predite"),
                F.round(F.avg("abs_err"), 2).alias("mae"),
                F.round(F.sqrt(F.avg("sq_err")), 2).alias("rmse"),
            )
            .orderBy("pickup_date")
            .show(10, truncate=False)
        )

        print("  Top 10 zones par volume moyen sur Test (258 zones actives) :")
        (
            df_test_err.filter(F.col("is_active_zone"))
            .groupBy("PULocationID", "Borough", "Zone")
            .agg(
                F.round(F.avg("actual_pickup_count"), 2).alias("moy_reelle"),
                F.round(F.avg("pred_best_model"), 2).alias("moy_predite"),
                F.round(F.avg("abs_err"), 2).alias("mae"),
                F.round(F.sqrt(F.avg("sq_err")), 2).alias("rmse"),
            )
            .orderBy(F.desc("moy_reelle"))
            .show(10, truncate=False)
        )

        # ------------------------------------------------------------------
        # 7. Sauvegarde atomique du PipelineModel complet et des prédictions
        # ------------------------------------------------------------------
        full_pipeline_model = PipelineModel(
            stages=list(preproc_model.stages) + [best_reg_model]
        )
        save_model_safely(full_pipeline_model, MODEL_DIR)

        df_all_preds = df_val_preds.unionByName(df_test_preds).orderBy(
            "pickup_hour", "PULocationID"
        )
        save_parquet_safely(df_all_preds, PREDICTIONS_PARQUET, num_parts=2)

        # Relecture de contrôle des prédictions et du PipelineModel autonome
        df_saved_preds = spark.read.parquet(str(PREDICTIONS_PARQUET))
        saved_count = df_saved_preds.count()
        assert saved_count == n_val + n_test, (
            f"Écart prédictions sauvegardées : {saved_count} vs {n_val + n_test}"
        )

        reloaded_model = PipelineModel.load(str(MODEL_DIR))
        df_reloaded_test = (
            reloaded_model.transform(df_test_raw)
            .withColumn(
                "pred_reloaded",
                F.round(
                    F.when(F.col("prediction") < 0.0, F.lit(0.0)).otherwise(
                        F.col("prediction")
                    ),
                    2,
                ),
            )
            .select("PULocationID", "pickup_hour", "pred_reloaded")
        )
        max_diff_row = (
            df_saved_preds.filter(F.col("split") == "test")
            .join(df_reloaded_test, on=["PULocationID", "pickup_hour"], how="inner")
            .agg(
                F.count("*").alias("matched"),
                F.max(F.abs(F.col("pred_best_model") - F.col("pred_reloaded"))).alias("max_diff"),
            )
            .first()
        )
        assert max_diff_row is not None
        assert int(max_diff_row["matched"]) == n_test
        assert float(max_diff_row["max_diff"]) < 1e-6

        total_sec = time.perf_counter() - t_global
        print("\n=== 8. SAUVEGARDES ET CONTRÔLES FINAUX ===")
        print(f"  Modèle sauvegardé      : {MODEL_DIR}")
        print(
            f"  Rechargement autonome  : OK (matched={int(max_diff_row['matched']):,}, "
            f"max_diff={float(max_diff_row['max_diff']):.6f})"
        )
        print(f"  Prédictions sauvegard. : {PREDICTIONS_PARQUET} ({saved_count:,} lignes Val+Test)")
        print(f"  Durée totale script 10 : {total_sec:.2f} s")

        train_df.unpersist()
        val_df.unpersist()
        test_df.unpersist()
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Erreur dans 10_train_demand_mllib.py : {exc}", file=sys.stderr)
        sys.exit(1)
