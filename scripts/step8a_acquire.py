"""Step 8A: acquire three official 2026 Yellow Taxi files and inspect four seasons."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from urllib.parse import urlparse

import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests
import download_data as d

MONTHS = ("2026-01", "2026-04", "2026-07", "2026-10")
NEW = MONTHS[:3]
OCT_SHA = "c6f2b92a084aaea876f54fe191c0b0059fac657ffa9fc7435289ae96e1318368"
REPORT = d.PROJECT_ROOT / "docs/step8A_data_acquisition_report.md"
INVENTORY = d.PROJECT_ROOT / "docs/step8A_four_seasons_inventory.json"
REQUIRED = {"tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
            "trip_distance", "passenger_count", "total_amount"}
OFFICIAL = {m: f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{m}.parquet" for m in NEW}
RETRY_DELAYS = (1, 2, 4)


def network_error(exc):
    return isinstance(exc, (requests.ConnectionError, requests.Timeout)) and not isinstance(exc, requests.exceptions.SSLError)


def retry_request(operation):
    for delay in (*RETRY_DELAYS, None):
        try:
            return operation()
        except (requests.RequestException, RuntimeError) as exc:
            root = exc.__cause__ if isinstance(exc, RuntimeError) else exc
            if not network_error(root) or delay is None:
                raise
            print(f"RETRY network: {type(exc).__name__}; wait={delay}s", flush=True)
            time.sleep(delay)


def curl(args):
    if sys.platform != "win32":
        raise RuntimeError("curl.exe de secours disponible uniquement sous Windows")
    result = subprocess.run(["curl.exe", "--location", "--silent", "--show-error", "--fail",
                             "--proto", "=https", "--proto-redir", "=https",
                             "--connect-timeout", "15", "--max-time", "3600", *args],
                            capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(f"curl.exe exit={result.returncode}: {result.stderr.strip()}")
    return result.stdout


def checked_url(url, expected):
    parsed = urlparse(url.strip())
    d.require_official_url(url.strip())
    if parsed.hostname != "d37ci6vzurychx.cloudfront.net" or Path(parsed.path).name != expected:
        raise RuntimeError(f"URL finale inattendue: {url}")
    return url.strip()


def remote_head(session, url, expected):
    try:
        remote = retry_request(lambda: d.get_remote_metadata(session, url))
        checked_url(remote.url, expected)
        return remote
    except RuntimeError as exc:
        # download_data wraps requests exceptions; only its network failure is eligible.
        if not network_error(exc.__cause__):
            raise
    except requests.RequestException as exc:
        if not network_error(exc):
            raise
    print(f"FALLBACK curl HEAD {expected}", flush=True)
    output = curl(["--head", "--dump-header", "-", "--output", "NUL",
                   "--write-out", "\nCURL_EFFECTIVE_URL:%{url_effective}\n", url])
    marker = "CURL_EFFECTIVE_URL:"
    if marker not in output:
        raise RuntimeError("URL finale curl HEAD manquante")
    headers, final = output.rsplit(marker, 1)
    final = checked_url(final.strip(), expected)
    blocks = [block for block in headers.replace("\r\n", "\n").split("\n\n") if block.strip().startswith("HTTP/")]
    if not blocks:
        raise RuntimeError("En-têtes curl HEAD manquants")
    values = {}
    for line in blocks[-1].splitlines()[1:]:
        if ":" in line:
            key, value = line.split(":", 1)
            values[key.lower()] = value.strip()
    length = values.get("content-length")
    if not length or not length.isdigit():
        raise RuntimeError("Content-Length curl HEAD manquant")
    return d.RemoteFileInfo(final, int(length), values.get("last-modified"), values.get("etag"))


def download(session, remote, path):
    """Keep download_data's validation/publish path; use curl only after network failures."""
    if path.exists() or path.with_suffix(path.suffix + ".part").exists():
        raise FileExistsError(f"Fichier déjà présent: {path}")
    try:
        retry_request(lambda: d.download_file_streaming(session, remote, path, "yellow_taxi"))
        return "requests"
    except RuntimeError as exc:
        if not network_error(exc.__cause__):
            raise
    print(f"FALLBACK curl GET {path.name}", flush=True)
    part = path.with_suffix(path.suffix + ".part")
    try:
        final = curl(["--output", str(part), "--write-out", "%{url_effective}", remote.url])
        checked_url(final, path.name)
        if part.stat().st_size != remote.content_length:
            raise RuntimeError("Taille curl GET différente du HEAD")
        d.file_facts(part, "yellow_taxi")
        os.link(part, path)  # atomic, fails if a validated file appeared meanwhile
        part.unlink()
        return "curl.exe"
    except Exception:
        part.unlink(missing_ok=True)
        raise


def preflight(session):
    remotes = {}
    for month in NEW:
        url = OFFICIAL[month]  # links previously validated on the official TLC portal
        expected = f"yellow_tripdata_{month}.parquet"
        if urlparse(url).hostname != "d37ci6vzurychx.cloudfront.net" or Path(urlparse(url).path).name != expected:
            raise RuntimeError(f"Lien officiel inattendu: {url}")
        remote = remote_head(session, url, expected)
        if Path(urlparse(remote.url).path).name != expected or not remote.content_length:
            raise RuntimeError(f"HEAD incomplet: {remote.url}")
        remotes[month] = remote
        print(f"HEAD {month}: {remote.content_length} bytes {remote.url}", flush=True)
    free = shutil.disk_usage(d.PROJECT_ROOT).free
    needed = sum(r.content_length for m, r in remotes.items()
                 if not (d.YELLOW_DIR / f"yellow_tripdata_{m}.parquet").exists())
    print(f"DISK free={free} needed={needed}", flush=True)
    if free < max(2 * needed, 2 * 1024**3):
        raise RuntimeError("Espace disque insuffisant avec marge de sécurité")
    return remotes


def acquire(session, month, remote):
    path = d.YELLOW_DIR / f"yellow_tripdata_{month}.parquet"
    manifest = d.MANIFEST_DIR / f"tlc_{month}.json"
    prior = None
    if manifest.exists():
        matches = [r for r in json.loads(manifest.read_text(encoding="utf-8"))["files"]
                   if r.get("source_id") == "yellow_taxi" and r.get("requested_month") == month]
        if len(matches) != 1:
            raise RuntimeError(f"Manifeste ambigu: {manifest}")
        prior = matches[0]
    if prior and not path.exists():
        raise RuntimeError(f"Manifeste sans brut: {path}")
    acquired = None
    transfer_method = None
    if not path.exists():
        transfer_method = download(session, remote, path)
        acquired = datetime.now(timezone.utc).isoformat()
    facts = d.file_facts(path, "yellow_taxi")
    if facts["size_bytes"] != remote.content_length:
        raise RuntimeError(f"Taille différente du HEAD: {path}")
    if prior:
        if (prior["size_bytes"], prior["sha256"]) != (facts["size_bytes"], facts["sha256"]):
            raise RuntimeError(f"Fichier différent du manifeste: {path}")
        return prior
    record = {"source_id": "yellow_taxi", "requested_month": month, "resolved_official_url": remote.url,
              "file_name": path.name, "relative_path": path.relative_to(d.PROJECT_ROOT).as_posix(),
              **facts, "acquired_at_utc": acquired, "last_modified": remote.last_modified if acquired else None,
              "etag": remote.etag if acquired else None, "transfer_method": transfer_method,
              "validation_status": "validated_at_acquisition" if acquired else "existing_local_validated_provenance_unverified"}
    d.write_manifest(month, [record])
    return record


def inspect(month):
    path = d.YELLOW_DIR / f"yellow_tripdata_{month}.parquet"
    parquet = pq.ParquetFile(path)
    fields = {f.name: str(f.type) for f in parquet.schema_arrow}
    if not REQUIRED.issubset(fields):
        raise RuntimeError(f"Colonnes indispensables absentes {month}: {sorted(REQUIRED - fields.keys())}")
    year, number = map(int, month.split("-"))
    start, end = datetime(year, number, 1), datetime(year + (number == 12), number % 12 + 1, 1)
    minimum = maximum = None
    nulls = outside = 0
    for batch in parquet.iter_batches(batch_size=65536, columns=["tpep_pickup_datetime"]):
        values = batch.column(0)
        bounds = pc.min_max(values).as_py()
        if bounds["min"] is not None:
            minimum = bounds["min"] if minimum is None else min(minimum, bounds["min"])
            maximum = bounds["max"] if maximum is None else max(maximum, bounds["max"])
        nulls += values.null_count
        outside += int(pc.sum(pc.cast(pc.or_(pc.less(values, start), pc.greater_equal(values, end)), "int64")).as_py() or 0)
    return {"row_count": parquet.metadata.num_rows, "column_count": len(fields),
            "row_group_count": parquet.metadata.num_row_groups, "size_bytes": path.stat().st_size,
            "fields": fields, "physical_schema": str(parquet.schema),
            "pickup_min": minimum.isoformat() if minimum else None,
            "pickup_max": maximum.isoformat() if maximum else None,
            "pickup_null": nulls, "pickup_outside_month": outside,
            "required_columns_present": True}


def write_outputs(records, quality):
    rows = sum(quality[m]["row_count"] for m in MONTHS)
    size = sum(quality[m]["size_bytes"] for m in MONTHS)
    fields = sorted(set().union(*(quality[m]["fields"] for m in MONTHS)))
    differences = [f for f in fields if len({quality[m]["fields"].get(f, "ABSENT") for m in MONTHS}) > 1]
    inventory = {"months": [{"month": m, "provenance": records[m], "inspection": quality[m]} for m in MONTHS],
                 "total_rows": rows, "total_size_bytes": size, "schema_differences": differences}
    lines = ["# Étape 8A — Acquisition Yellow Taxi, quatre saisons 2026", "",
             "Janvier, avril, juillet et octobre forment un échantillon saisonnier discontinu, sans couverture exhaustive de 2026.", "",
             f"Portail officiel : {d.TLC_PORTAL_URL}", "",
             "| Mois | Lignes brutes | Colonnes | Octets | Période réelle des pickups | Hors mois | SHA-256 |",
             "| --- | ---: | ---: | ---: | --- | ---: | --- |"]
    for m in MONTHS:
        q, r = quality[m], records[m]
        lines.append(f"| {m} | {q['row_count']:,} | {q['column_count']} | {q['size_bytes']:,} | {q['pickup_min']} → {q['pickup_max']} | {q['pickup_outside_month']:,} | `{r['sha256']}` |")
    lines += [f"| **Total** | **{rows:,}** | — | **{size:,}** ({size/1024**2:.2f} MiB) | — | — | — |", "",
              "## Provenance et intégrité", ""]
    for m in MONTHS:
        r, q = records[m], quality[m]
        lines.append(f"- {m} : {r.get('resolved_official_url') or 'URL historique non attestée'} ; " +
                     (f"manifeste `data/raw/manifests/tlc_{m}.json`" if m in NEW else "SHA-256 rétrospectif AUDIT-01") +
                     f" ; statut {r['validation_status']} ; {q['row_group_count']} row groups ; {q['pickup_null']} pickups NULL ; colonnes indispensables présentes.")
    lines += ["", "## Différences de schéma", "",
              "Schémas Arrow et physiques complets dans `docs/step8A_four_seasons_inventory.json`.", ""]
    if differences:
        lines += ["| Colonne | Janvier | Avril | Juillet | Octobre |", "| --- | --- | --- | --- | --- |"]
        for f in differences:
            lines.append("| " + f + " | " + " | ".join(quality[m]["fields"].get(f, "ABSENT") for m in MONTHS) + " |")
    else:
        lines.append("Aucune différence de nom ou type Arrow détectée.")
    lines += ["", "## Commandes exécutées", "",
              "`Get-FileHash data/raw/yellow_taxi/yellow_tripdata_2026-10.parquet -Algorithm SHA256`",
              "`.\\.venv\\Scripts\\python.exe -B scripts\\step8a_acquire.py --preflight`",
              "`.\\.venv\\Scripts\\python.exe -B scripts\\step8a_acquire.py --run`", "",
              "## Recommandations 8B", "",
              "Traiter les mois séparément et réinitialiser les fenêtres. Examiner les pickups hors mois avant nettoyage. Geler un test inédit avant entraînement. Octobre est une référence historique déjà évaluée. Aucun entraînement ou nettoyage en 8A.", ""]
    INVENTORY.write_text(json.dumps(inventory, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    REPORT.write_text("\n".join(lines), encoding="utf-8")
    print(f"COMPLETE rows={rows} bytes={size}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--preflight", action="store_true")
    group.add_argument("--run", action="store_true")
    args = parser.parse_args()
    if INVENTORY.exists():
        raise FileExistsError("Inventaire 8A déjà présent ; vérifier avant réexécution")
    october = d.YELLOW_DIR / "yellow_tripdata_2026-10.parquet"
    if not october.is_file() or d.sha256_file(october) != OCT_SHA:
        raise RuntimeError("Empreinte octobre différente de AUDIT-01")
    print(f"OCTOBER_SHA_OK {OCT_SHA}", flush=True)
    with d.create_session() as session:
        remotes = preflight(session)
        if args.preflight:
            return
        records = {m: acquire(session, m, remotes[m]) for m in NEW}
    records["2026-10"] = {"resolved_official_url": None, **d.file_facts(october, "yellow_taxi"),
                           "validation_status": "audit_01_retrospective_sha256"}
    quality = {m: inspect(m) for m in MONTHS}
    write_outputs(records, quality)


if __name__ == "__main__":
    main()
