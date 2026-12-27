"""8B: sequential, resumable seasonal Yellow Taxi cleaning. No hourly aggregation."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import time

import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, TimestampNTZType

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data/raw/yellow_taxi"
MANIFESTS = ROOT / "data/raw/manifests"
LOOKUP = ROOT / "data/raw/taxi_zone_lookup/taxi_zone_lookup.csv"
OUTPUT = ROOT / "data/processed/yellow_taxi_clean_2026_seasons_v1.parquet"
RUN_MANIFEST = OUTPUT / "_step8b_manifest.json"
MONTHS = ("2026-01", "2026-04", "2026-07", "2026-10")
EXPECTED_RAW = {"2026-01": 3724889, "2026-04": 3831240, "2026-07": 3530109, "2026-10": 4366094}
OCT_SHA = "c6f2b92a084aaea876f54fe191c0b0059fac657ffa9fc7435289ae96e1318368"
TARGET_RAW_TYPES = {"VendorID": "int32", "tpep_pickup_datetime": "timestamp[us]",
    "tpep_dropoff_datetime": "timestamp[us]", "passenger_count": "int64", "trip_distance": "double",
    "RatecodeID": "int64", "store_and_fwd_flag": "large_string", "PULocationID": "int32",
    "DOLocationID": "int32", "payment_type": "int64", "fare_amount": "double", "extra": "double",
    "mta_tax": "double", "tip_amount": "double", "tolls_amount": "double",
    "improvement_surcharge": "double", "total_amount": "double", "congestion_surcharge": "double",
    "Airport_fee": "double", "cbd_congestion_fee": "double", "request_source": "large_string"}

spec = importlib.util.spec_from_file_location("legacy_clean", Path(__file__).with_name("05_clean_yellow_taxi.py"))
legacy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(legacy)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def load_sources():
    sources = {}
    for month in MONTHS:
        path = RAW / f"yellow_tripdata_{month}.parquet"
        if month == "2026-10":
            expected_sha = OCT_SHA
        else:
            record = json.loads((MANIFESTS / f"tlc_{month}.json").read_text(encoding="utf-8"))["files"][0]
            if record["requested_month"] != month or record["relative_path"] != path.relative_to(ROOT).as_posix():
                raise RuntimeError(f"Manifeste source incohérent: {month}")
            expected_sha = record["sha256"]
        import hashlib
        digest = hashlib.sha256()
        with path.open("rb") as fh:
            for block in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(block)
        if digest.hexdigest() != expected_sha:
            raise RuntimeError(f"SHA-256 source différent: {month}")
        parquet = pq.ParquetFile(path)
        if parquet.metadata.num_rows != EXPECTED_RAW[month]:
            raise RuntimeError(f"Nombre de lignes brutes inattendu: {month}")
        fields = {f.name: str(f.type) for f in parquet.schema_arrow}
        expected_fields = dict(TARGET_RAW_TYPES)
        if month in ("2026-01", "2026-04"):
            expected_fields.pop("request_source")
        if fields != expected_fields:
            raise RuntimeError(f"Schéma source incompatible: {month}: {fields}")
        sources[month] = {"path": path, "sha256": expected_sha, "rows": parquet.metadata.num_rows,
                          "bytes": path.stat().st_size, "fields": fields}
    if sum(s["rows"] for s in sources.values()) != 15452332 or sum(s["bytes"] for s in sources.values()) != 265706070:
        raise RuntimeError("Totaux 8A différents")
    return sources


def harmonize(df):
    """Preserve all raw columns; absent request_source stays NULL, never zero/false."""
    if "request_source" not in df.columns:
        return df.withColumn("request_source", F.lit(None).cast(StringType())).withColumn("request_source_available", F.lit(False))
    return df.withColumn("request_source_available", F.lit(True))


def bounds(month):
    year, number = map(int, month.split("-"))
    start = datetime(year, number, 1)
    end = datetime(year + (number == 12), number % 12 + 1, 1)
    return start, end


def exclusion_reasons(df, start, end):
    pickup = F.col("tpep_pickup_datetime")
    zone_bad = (F.col("PULocationID").isNull() | F.col("DOLocationID").isNull()
                | ~F.col("PULocationID").between(1, 265) | ~F.col("DOLocationID").between(1, 265))
    negative = F.col("tpep_dropoff_datetime") < pickup
    reasons = [
        ("pickup_null", pickup.isNull()),
        ("pickup_before_month", pickup < F.lit(start)),
        ("pickup_after_month", pickup >= F.lit(end)),
        ("invalid_zone_ids", zone_bad),
        ("negative_duration", negative),
    ]
    # Spark three-valued logic: dropoff NULL is allowed by legacy rule.
    valid = pickup.isNotNull() & (pickup >= F.lit(start)) & (pickup < F.lit(end)) & ~zone_bad & (F.col("tpep_dropoff_datetime").isNull() | ~negative)
    return valid, reasons


def enrich(df, lookup):
    """Business expressions mirror 05_clean_yellow_taxi.py; raw values are preserved."""
    duration = F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
    result = (df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.date_trunc("hour", "tpep_pickup_datetime"))
        .withColumn("pickup_hour_of_day", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_day_of_week", ((F.dayofweek("tpep_pickup_datetime") + 5) % 7) + 1)
        .withColumn("is_weekend", F.col("pickup_day_of_week") >= 6)
        .withColumn("duration_sec_raw", duration)
        .withColumn("is_negative_amount", F.col("total_amount") < 0)
        .withColumn("is_extreme_amount", F.col("total_amount") > legacy.MAX_VALID_TOTAL_AMOUNT)
        .withColumn("total_amount_clean", F.when(F.col("total_amount").isNull() | F.col("is_negative_amount") | F.col("is_extreme_amount"), F.lit(None).cast("double")).otherwise(F.col("total_amount")))
        .withColumn("fare_amount_clean", F.when(F.col("fare_amount").isNull() | (F.col("fare_amount") < 0) | F.col("is_negative_amount") | F.col("is_extreme_amount"), F.lit(None).cast("double")).otherwise(F.col("fare_amount")))
        .withColumn("is_invalid_distance", F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0))
        .withColumn("is_extreme_distance", F.col("trip_distance") > legacy.MAX_VALID_DISTANCE_MILES)
        .withColumn("trip_distance_clean", F.when(F.col("is_invalid_distance") | F.col("is_extreme_distance"), F.lit(None).cast("double")).otherwise(F.col("trip_distance")))
        .withColumn("is_invalid_duration", F.col("tpep_dropoff_datetime").isNull() | (F.col("duration_sec_raw") <= 0))
        .withColumn("is_extreme_duration", F.col("duration_sec_raw") > legacy.MAX_VALID_DURATION_SECONDS)
        .withColumn("duration_min_clean", F.when(F.col("is_invalid_duration") | F.col("is_extreme_duration"), F.lit(None).cast("double")).otherwise(F.round(F.col("duration_sec_raw") / 60.0, 2)))
        .withColumn("is_special_pu_zone", F.col("PULocationID").isin(*legacy.SPECIAL_ZONE_IDS))
        .withColumn("is_special_do_zone", F.col("DOLocationID").isin(*legacy.SPECIAL_ZONE_IDS))
        .withColumn("is_valid_nyc_pu", ~F.col("is_special_pu_zone"))
        .withColumn("is_ehail", F.when(F.col("request_source_available"), F.col("request_source").isNotNull()).otherwise(F.lit(None).cast("boolean")))
        .withColumn("pickup_local_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_local_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("civil_hour_id", F.date_format("tpep_pickup_datetime", "yyyy-MM-dd'T'HH"))
        .withColumn("year", F.year("tpep_pickup_datetime"))
        .withColumn("month", F.month("tpep_pickup_datetime")))
    pu = lookup.select(F.col("LocationID").alias("PU_JoinID"), F.col("Borough").alias("PU_Borough"), F.col("Zone").alias("PU_Zone"), F.col("service_zone").alias("PU_ServiceZone"))
    do = lookup.select(F.col("LocationID").alias("DO_JoinID"), F.col("Borough").alias("DO_Borough"), F.col("Zone").alias("DO_Zone"))
    return (result.join(F.broadcast(pu), result.PULocationID == pu.PU_JoinID, "left").drop("PU_JoinID")
            .join(F.broadcast(do), F.col("DOLocationID") == do.DO_JoinID, "left").drop("DO_JoinID"))


def summary(df, flags):
    expressions = [F.count("*").alias("rows")]
    expressions += [F.sum(F.when(condition, 1).otherwise(0)).alias(name) for name, condition in flags.items()]
    return {k: (int(v) if isinstance(v, int) else v) for k, v in df.agg(*expressions).first().asDict().items()}


def files_facts(path):
    import hashlib
    parts = sorted(path.glob("part-*.parquet"))
    if not parts:
        raise RuntimeError(f"Aucun Parquet produit: {path}")
    def checksum(file):
        digest = hashlib.sha256()
        with file.open("rb") as fh:
            for block in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()
    return {"size_bytes": sum(p.stat().st_size for p in parts),
            "row_count": sum(pq.ParquetFile(p).metadata.num_rows for p in parts),
            "files": [{"name": p.name, "size_bytes": p.stat().st_size,
                       "sha256": checksum(p)} for p in parts]}


def process_month(spark, month, source, lookup):
    started = time.monotonic()
    raw = spark.read.parquet(str(source["path"]))
    if not isinstance(raw.schema["tpep_pickup_datetime"].dataType, TimestampNTZType):
        raise RuntimeError(f"Spark n'a pas lu pickup en TIMESTAMP_NTZ: {month}")
    raw = harmonize(raw)
    start, end = bounds(month)
    valid, reasons = exclusion_reasons(raw, start, end)
    raw_flags = {name: condition for name, condition in reasons}
    raw_flags.update({f"raw_null_{name}": F.col(name).isNull() for name in raw.columns})
    before = summary(raw, raw_flags)
    if before["rows"] != source["rows"]:
        raise RuntimeError(f"Compte Spark/PyArrow différent: {month}")
    # Exact duplicate groups are counted, not removed. This shuffle is bounded to one month.
    duplicate_rows = raw.groupBy(*raw.columns).count().where(F.col("count") > 1).agg(
        F.sum(F.col("count") - 1).alias("n")).first()["n"] or 0
    cleaned = enrich(raw.where(valid), lookup)
    after_flags = {name: F.col(name) for name in ("is_valid_nyc_pu", "is_special_pu_zone", "is_special_do_zone",
        "is_negative_amount", "is_extreme_amount", "is_invalid_distance", "is_extreme_distance",
        "is_invalid_duration", "is_extreme_duration")}
    after_flags.update({f"clean_null_{name}": F.col(name).isNull() for name in cleaned.columns})
    before_write = summary(cleaned, after_flags)
    excluded = before["rows"] - before_write["rows"]
    if excluded < 0 or before_write["rows"] + excluded != before["rows"]:
        raise RuntimeError(f"Conservation des lignes échouée: {month}")
    target = OUTPUT / "year=2026" / f"month={int(month[-2:])}"
    staging = OUTPUT / "_staging" / f"month={int(month[-2:])}"
    if target.exists():
        raise FileExistsError(f"Sortie existante sans validation: {target}")
    if staging.exists():
        shutil.rmtree(staging)  # own uncommitted staging only
    staging.parent.mkdir(parents=True, exist_ok=True)
    cleaned.drop("year", "month").coalesce(4).write.mode("errorifexists").option("compression", "snappy").parquet(str(staging))
    facts = files_facts(staging)
    if facts["row_count"] != before_write["rows"]:
        raise RuntimeError(f"Nombre écrit différent: {month}")
    result = {"month": month, "source_sha256": source["sha256"], "source_bytes": source["bytes"],
              "raw": before, "exact_duplicate_extra_rows": int(duplicate_rows),
              "excluded": excluded, "clean": before_write, "output": facts,
              "elapsed_seconds": round(time.monotonic() - started, 2), "completed_at_utc": utc_now()}
    (staging / "_step8b_result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    target.parent.mkdir(parents=True, exist_ok=True)
    staging.rename(target)
    return result


def finalize(run):
    report = ROOT / "docs/step8B_multimonth_cleaning_report.md"
    lines = ["# Étape 8B — Nettoyage des quatre saisons 2026", "",
             "Périmètre discontinu : janvier, avril, juillet, octobre. Sortie versionnée : `data/processed/yellow_taxi_clean_2026_seasons_v1.parquet`. Aucune agrégation horaire, aucun lag ni entraînement.", "",
             "| Mois | Bruts | Exclus | Conservés | Pickups géographiques | Zones PU spéciales | Taille nettoyée (octets) | Durée (s) |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for month in MONTHS:
        r = run["months"][month]
        lines.append(f"| {month} | {r['raw']['rows']:,} | {r['excluded']:,} | {r['clean']['rows']:,} | {r['clean']['is_valid_nyc_pu']:,} | {r['clean']['is_special_pu_zone']:,} | {r['output']['size_bytes']:,} | {r['elapsed_seconds']:.2f} |")
    lines += ["", "## Schéma et conversions", "",
              "Les 20 colonnes communes gardent leurs types sources : timestamps Parquet `timestamp[us]` sans fuseau, zones `int32`, mesures `double`. `request_source` est absent en janvier et avril ; il devient une chaîne NULL typée dans ces mois, avec `request_source_available=false` et `is_ehail=NULL`. Aucune absence n'est remplacée par zéro. Les timestamps sont lus en Spark `TIMESTAMP_NTZ` avec session UTC et interprétés comme heures civiles de New York. Les champs `pickup_local_date`, `pickup_local_hour` et `civil_hour_id` sont dérivés sans décalage fixe.", "",
              "## Contrôles quantitatifs", "",
              "Le manifeste `_step8b_manifest.json` contient par mois : SHA-256 source, motifs d'exclusion (qui peuvent se chevaucher), valeurs NULL avant/après pour chaque colonne, doublons exacts constatés sans suppression, anomalies de montant, distance et durée, taille et SHA-256 de chaque part Parquet, temps et paramètres Spark. L'équation `bruts = exclus + conservés` est vérifiée avant publication et les comptes sont relus depuis les pieds Parquet. Les zones 264/265 sont conservées, mais exclues du compteur des pickups géographiques.", ""]
    lines += ["### Valeurs NULL", "", "| Colonne | Janvier avant / après | Avril avant / après | Juillet avant / après | Octobre avant / après |",
              "| --- | --- | --- | --- | --- |"]
    raw_columns = sorted(k.removeprefix("raw_null_") for k in run["months"]["2026-01"]["raw"] if k.startswith("raw_null_"))
    for name in raw_columns:
        cells = []
        for month in MONTHS:
            r = run["months"][month]
            cells.append(f"{r['raw'].get('raw_null_' + name, 'absent')} / {r['clean'].get('clean_null_' + name, 'absent')}")
        lines.append("| " + name + " | " + " | ".join(cells) + " |")
    lines.append("")
    for month in MONTHS:
        r = run["months"][month]
        lines += [f"### {month}", "", f"Doublons exacts supplémentaires : {r['exact_duplicate_extra_rows']:,}. Motifs d'exclusion (chevauchements possibles) :", ""]
        for key in ("pickup_null", "pickup_before_month", "pickup_after_month", "invalid_zone_ids", "negative_duration"):
            lines.append(f"- {key} : {r['raw'][key]:,}")
        lines += ["", "Anomalies conservées / neutralisées :", ""]
        for key in ("is_negative_amount", "is_extreme_amount", "is_invalid_distance", "is_extreme_distance", "is_invalid_duration", "is_extreme_duration"):
            lines.append(f"- {key} : {r['clean'][key]:,}")
        lines.append("")
    lines += ["## Référence octobre", "",
              "Contrôles attendus et vérifiés : 4 366 094 bruts, 4 366 059 conservés et 4 359 650 pickups géographiques. Les sorties historiques demeurent intactes.", "",
              "## Commande", "", "`.\\.venv\\Scripts\\python.exe -B scripts\\step8b_clean_multimonth.py`", "",
              "## Suite", "", "Examiner les anomalies et les NULL par mois avant toute étape 8C. Ne relier aucune fenêtre temporelle entre les mois manquants.", ""]
    report.write_text("\n".join(lines), encoding="utf-8")
    readme = ROOT / "README.md"
    content = readme.read_text(encoding="utf-8")
    marker = "## Étape 8B — quatre saisons nettoyées"
    if marker not in content:
        content += f"\n{marker}\n\nJanvier, avril, juillet et octobre 2026 : {sum(run['months'][m]['clean']['rows'] for m in MONTHS):,} trajets nettoyés sur 15 452 332 bruts. Données partitionnées dans `data/processed/yellow_taxi_clean_2026_seasons_v1.parquet` ; voir [rapport 8B](docs/step8B_multimonth_cleaning_report.md). Les quatre mois sont discontinus.\n"
        readme.write_text(content, encoding="utf-8")


def save_run(run):
    OUTPUT.mkdir(parents=True, exist_ok=True)
    temporary = RUN_MANIFEST.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(run, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(RUN_MANIFEST)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", choices=MONTHS, help="Un mois seulement ; sinon les quatre séquentiellement")
    args = parser.parse_args()
    sources = load_sources()
    if RUN_MANIFEST.exists():
        run = json.loads(RUN_MANIFEST.read_text(encoding="utf-8"))
    else:
        import hashlib
        lookup_sha = hashlib.sha256(LOOKUP.read_bytes()).hexdigest()
        run = {"version": 1, "created_at_utc": utc_now(), "output": str(OUTPUT.relative_to(ROOT)),
               "lookup": {"path": str(LOOKUP.relative_to(ROOT)), "sha256": lookup_sha},
               "spark": {"master": "local[2]", "driver_memory": "2g", "shuffle_partitions": 4,
                         "session_timezone": "UTC", "timestamp_type": "TIMESTAMP_NTZ"}, "months": {}}
    import hashlib
    if run["lookup"]["sha256"] != hashlib.sha256(LOOKUP.read_bytes()).hexdigest():
        raise RuntimeError("Lookup TLC différent du manifeste de traitement")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (SparkSession.builder.appName("Step8B_SeasonalCleaning").master("local[2]")
             .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
             .config("spark.sql.parquet.compression.codec", "snappy").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        lookup = spark.read.csv(str(LOOKUP), header=True, inferSchema=True)
        if lookup.count() != 265 or lookup.select("LocationID").distinct().count() != 265:
            raise RuntimeError("Lookup TLC non unique ou incomplet")
        for month in ((args.month,) if args.month else MONTHS):
            target = OUTPUT / "year=2026" / f"month={int(month[-2:])}"
            if month not in run["months"] and target.exists():
                recovery = target / "_step8b_result.json"
                if not recovery.exists():
                    raise RuntimeError(f"Sortie sans validation récupérable: {target}")
                entry = json.loads(recovery.read_text(encoding="utf-8"))
                if entry["source_sha256"] != sources[month]["sha256"] or files_facts(target) != entry["output"]:
                    raise RuntimeError(f"Sortie interrompue différente: {month}")
                run["months"][month] = entry
                save_run(run)
            if month in run["months"]:
                entry = run["months"][month]
                if entry["source_sha256"] != sources[month]["sha256"] or files_facts(target) != entry["output"]:
                    raise RuntimeError(f"Mois déjà traité différent du manifeste: {month}")
                print(f"SKIP {month}: validé", flush=True)
                continue
            result = process_month(spark, month, sources[month], lookup)
            run["months"][month] = result
            save_run(run)
            print(f"DONE {month}: raw={result['raw']['rows']} clean={result['clean']['rows']} seconds={result['elapsed_seconds']}", flush=True)
        if len(run["months"]) == 4:
            october = run["months"]["2026-10"]
            if (october["raw"]["rows"], october["clean"]["rows"], october["clean"]["is_valid_nyc_pu"]) != (4366094, 4366059, 4359650):
                raise RuntimeError("Écart octobre historique : documenter avant validation 8B")
            finalize(run)
            print("8B_COMPLETE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
