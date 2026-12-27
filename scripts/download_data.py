"""Download and verify official NYC TLC datasets for Smart Mobility NYC.

This script resolves a requested month on the official NYC TLC portal,
validates streamed downloads before publication, preserves existing raw files,
and writes an acquisition manifest.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
from dataclasses import dataclass
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sys
from typing import Iterable
from urllib.parse import urljoin, urlparse
import zipfile

from bs4 import BeautifulSoup
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from tqdm import tqdm

TLC_PORTAL_URL = "https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page"
REQUEST_TIMEOUT = (15, 120)
CHUNK_SIZE = 256 * 1024  # 256 KiB streaming buffer
USER_AGENT = "ProjetSparkIADATA-Downloader/1.0 (+https://www.nyc.gov/site/tlc/)"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
MANIFEST_DIR = RAW_DIR / "manifests"
YELLOW_DIR = RAW_DIR / "yellow_taxi"
LOOKUP_DIR = RAW_DIR / "taxi_zone_lookup"
SHAPEFILE_DIR = RAW_DIR / "taxi_zone_shapefile"

REQUIRED_LOOKUP_COLUMNS = {"LocationID", "Borough", "Zone", "service_zone"}
REQUIRED_SHAPEFILE_EXTENSIONS = {".shp", ".shx", ".dbf", ".prj"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RemoteFileInfo:
    """Metadata retrieved from an HTTP HEAD request."""

    url: str
    content_length: int | None
    last_modified: str | None
    etag: str | None = None


def require_official_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname not in {
        "www.nyc.gov", "d37ci6vzurychx.cloudfront.net"
    } or parsed.username or parsed.password:
        raise RuntimeError(f"URL hors des hôtes officiels TLC : {url}")
    return url


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def file_facts(path: Path, source: str) -> dict:
    size = path.stat().st_size
    if not size:
        raise RuntimeError(f"Fichier vide : {path}")
    facts = {"size_bytes": size, "sha256": sha256_file(path),
             "row_count": None, "parquet_schema": None}
    if source == "yellow_taxi":
        with pa.input_stream(path) as stream:
            parquet = pq.ParquetFile(stream)
            facts["row_count"] = parquet.metadata.num_rows
            facts["parquet_schema"] = str(parquet.schema_arrow)
        if facts["row_count"] <= 0:
            raise RuntimeError(f"Parquet sans lignes : {path}")
    elif source == "taxi_zone_lookup":
        with path.open(encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh)
            if not REQUIRED_LOOKUP_COLUMNS.issubset(reader.fieldnames or []):
                raise RuntimeError(f"Colonnes lookup manquantes : {path}")
            if not next(reader, None):
                raise RuntimeError(f"Lookup sans lignes : {path}")
    elif source == "taxi_zone_shapefile":
        with zipfile.ZipFile(path) as archive:
            if archive.testzip() is not None or not REQUIRED_SHAPEFILE_EXTENSIONS.issubset(
                {Path(name).suffix.lower() for name in archive.namelist()}
            ):
                raise RuntimeError(f"ZIP shapefile invalide : {path}")
    return facts


def write_manifest(month: str, records: list[dict]) -> Path:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    path = MANIFEST_DIR / f"tlc_{month}.json"
    with path.open("x", encoding="utf-8") as fh:
        json.dump({"manifest_version": 1, "requested_month": month,
                   "files": records}, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
    return path


def format_bytes(num_bytes: int | None) -> str:
    """Format a byte count into a human-readable string."""
    if num_bytes is None:
        return "inconnu"
    size = float(num_bytes)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024.0 or unit == "GiB":
            return f"{size:.2f} {unit} ({num_bytes:,} octets)"
        size /= 1024.0
    return f"{num_bytes:,} octets"


def create_session() -> requests.Session:
    """Create a configured HTTP session with a descriptive User-Agent."""
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def fetch_official_links(
    session: requests.Session,
    preferred_month: str | None = None,
) -> dict[str, str]:
    """Scrape the official NYC TLC page to extract verified dataset URLs.

    Args:
        session: Active HTTP session.
        preferred_month: Required ``YYYY-MM`` string to select a specific month.

    Returns:
        Mapping with keys ``yellow_taxi``, ``taxi_zone_lookup``, and
        ``taxi_zone_shapefile``.
    """
    if not preferred_month or not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", preferred_month):
        raise ValueError("--month obligatoire au format YYYY-MM")
    logger.info("Récupération des liens officiels depuis : %s", TLC_PORTAL_URL)
    try:
        response = session.get(TLC_PORTAL_URL, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        require_official_url(response.url)
    except requests.RequestException as exc:
        raise RuntimeError(
            f"Impossible d'accéder au portail officiel NYC TLC ({TLC_PORTAL_URL}) : {exc}"
        ) from exc

    soup = BeautifulSoup(response.text, "html.parser")
    hrefs = [
        urljoin(TLC_PORTAL_URL, tag["href"].strip())
        for tag in soup.find_all("a", href=True)
        if tag["href"].strip()
    ]

    yellow_pattern = re.compile(r"yellow_tripdata_(\d{4}-\d{2})\.parquet$")
    yellow_by_month: dict[str, str] = {}
    lookup_url: str | None = None
    shapefile_url: str | None = None

    for href in hrefs:
        if urlparse(href).scheme != "https" or urlparse(href).hostname not in {
            "www.nyc.gov", "d37ci6vzurychx.cloudfront.net"
        }:
            continue
        match = yellow_pattern.search(urlparse(href).path)
        if match:
            yellow_by_month[match.group(1)] = href
        elif href.endswith("taxi_zone_lookup.csv"):
            lookup_url = href
        elif href.endswith("taxi_zones.zip"):
            shapefile_url = href

    if not yellow_by_month:
        raise RuntimeError(
            "Aucun lien Yellow Taxi (.parquet) trouvé sur le portail officiel TLC."
        )
    if not lookup_url:
        raise RuntimeError(
            "Lien Taxi Zone Lookup (taxi_zone_lookup.csv) introuvable sur le portail TLC."
        )
    if not shapefile_url:
        raise RuntimeError(
            "Lien Taxi Zone Shapefile (taxi_zones.zip) introuvable sur le portail TLC."
        )

    if preferred_month not in yellow_by_month:
        available = ", ".join(sorted(yellow_by_month)[-6:])
        raise RuntimeError(
            f"Mois '{preferred_month}' introuvable sur le portail TLC. "
            f"Derniers mois disponibles : {available}"
        )
    selected_month = preferred_month

    logger.info("Mois Yellow Taxi sélectionné : %s", selected_month)
    return {
        "yellow_taxi": yellow_by_month[selected_month],
        "taxi_zone_lookup": lookup_url,
        "taxi_zone_shapefile": shapefile_url,
    }


def get_remote_metadata(session: requests.Session, url: str) -> RemoteFileInfo:
    """Query HTTP HEAD metadata for a remote file."""
    require_official_url(url)
    try:
        response = session.head(
            url,
            allow_redirects=True,
            headers={"Accept-Encoding": "identity"},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        require_official_url(response.url)
    except requests.RequestException as exc:
        raise RuntimeError(
            f"Échec de la vérification HTTP HEAD pour {url} : {exc}"
        ) from exc

    raw_length = response.headers.get("Content-Length")
    content_length = int(raw_length) if raw_length and raw_length.isdigit() else None
    last_modified = response.headers.get("Last-Modified")
    return RemoteFileInfo(
        url=response.url,
        content_length=content_length,
        last_modified=last_modified,
        etag=response.headers.get("ETag"),
    )


def download_file_streaming(
    session: requests.Session,
    remote: RemoteFileInfo,
    dest_path: Path,
    source: str = "yellow_taxi",
) -> bool:
    """Download to .part, validate, then publish without overwriting.

    Returns:
        True if a download occurred.
    """
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    if dest_path.exists():
        raise FileExistsError(f"Fichier brut déjà présent ; aucun écrasement : {dest_path}")

    temp_path = dest_path.with_suffix(dest_path.suffix + ".part")
    if temp_path.exists():
        raise FileExistsError(f"Fichier partiel déjà présent : {temp_path}")
    logger.info(
        "Téléchargement en flux de %s (taille estimée : %s)",
        dest_path.name,
        format_bytes(remote.content_length),
    )

    try:
        with session.get(remote.url, stream=True, timeout=REQUEST_TIMEOUT) as resp:
            resp.raise_for_status()
            require_official_url(resp.url)
            if resp.url != remote.url:
                raise RuntimeError(f"URL finale GET différente du HEAD validé : {resp.url}")
            total_header = resp.headers.get("Content-Length")
            total_bytes = (
                int(total_header)
                if total_header and total_header.isdigit()
                else remote.content_length
            )

            bytes_written = 0
            with (
                open(temp_path, "xb") as fh,
                tqdm(
                    total=total_bytes,
                    unit="B",
                    unit_scale=True,
                    unit_divisor=1024,
                    desc=dest_path.name,
                ) as progress,
            ):
                for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                    if not chunk:
                        continue
                    fh.write(chunk)
                    bytes_written += len(chunk)
                    progress.update(len(chunk))

        if bytes_written <= 0:
            raise RuntimeError(f"Le fichier téléchargé est vide : {dest_path.name}")
        if total_bytes is not None and bytes_written != total_bytes:
            raise RuntimeError(
                f"Téléchargement incomplet pour {dest_path.name} : "
                f"{bytes_written} octets reçus sur {total_bytes} attendus."
            )
        if remote.content_length is not None and bytes_written != remote.content_length:
            raise RuntimeError(f"Taille différente du HEAD pour {dest_path.name}")

        file_facts(temp_path, source)
        os.link(temp_path, dest_path)  # fails if destination appeared concurrently
        temp_path.unlink()
    except Exception as exc:
        if temp_path.exists():
            temp_path.unlink(missing_ok=True)
        raise RuntimeError(f"Erreur lors du téléchargement de {remote.url} : {exc}") from exc

    logger.info(
        "Téléchargement terminé : %s (%s)",
        dest_path,
        format_bytes(dest_path.stat().st_size),
    )
    return True


def find_shapefile_components(directory: Path) -> dict[str, Path]:
    """Locate required shapefile extensions recursively within ``directory``."""
    found: dict[str, Path] = {}
    for file_path in directory.rglob("*"):
        if file_path.is_file():
            ext = file_path.suffix.lower()
            if ext in REQUIRED_SHAPEFILE_EXTENSIONS and file_path.stat().st_size > 0:
                found[ext] = file_path
    return found


def extract_shapefile(zip_path: Path, target_dir: Path) -> None:
    """Safely extract the NYC taxi zones shapefile archive into ``target_dir``."""
    if not zipfile.is_zipfile(zip_path):
        raise RuntimeError(f"Archive ZIP invalide ou corrompue : {zip_path}")

    existing = find_shapefile_components(target_dir)
    if REQUIRED_SHAPEFILE_EXTENSIONS.issubset(existing.keys()):
        logger.info(
            "Shapefile déjà extrait et complet dans %s, extraction ignorée.",
            target_dir,
        )
        return
    if existing:
        raise FileExistsError(
            f"Extraction partielle existante ; vérification manuelle requise : {target_dir}"
        )

    resolved_target = target_dir.resolve()
    with zipfile.ZipFile(zip_path, "r") as zf:
        bad_member = zf.testzip()
        if bad_member is not None:
            raise RuntimeError(
                f"Fichier corrompu détecté dans l'archive ZIP : {bad_member}"
            )

        for member in zf.infolist():
            member_path = (resolved_target / member.filename).resolve()
            if resolved_target not in member_path.parents and member_path != resolved_target:
                raise RuntimeError(
                    f"Chemin dangereux détecté dans l'archive ZIP : {member.filename}"
                )

        zf.extractall(resolved_target)

    logger.info("Archive Shapefile extraite dans : %s", target_dir)


def verify_parquet(parquet_path: Path) -> None:
    """Inspect Parquet metadata and schema without loading rows into RAM."""
    if not parquet_path.is_file() or parquet_path.stat().st_size == 0:
        raise RuntimeError(f"Fichier Parquet manquant ou vide : {parquet_path}")

    pf = pq.ParquetFile(parquet_path)
    metadata = pf.metadata
    schema = pf.schema_arrow

    print("\n=== VÉRIFICATION DATASET 1 : YELLOW TAXI (PARQUET) ===")
    print(f"Fichier        : {parquet_path}")
    print(f"Taille         : {format_bytes(parquet_path.stat().st_size)}")
    print(f"Lignes         : {metadata.num_rows:,}")
    print(f"Row groups     : {metadata.num_row_groups}")
    print(f"Colonnes ({len(schema)}) :")
    for field in schema:
        print(f"  - {field.name}: {field.type}")


def verify_lookup(csv_path: Path, preview_rows: int = 5) -> None:
    """Verify the Taxi Zone Lookup CSV columns and print sample rows."""
    if not csv_path.is_file() or csv_path.stat().st_size == 0:
        raise RuntimeError(f"Fichier Lookup CSV manquant ou vide : {csv_path}")

    with open(csv_path, mode="r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        columns = list(reader.fieldnames or [])
        missing = REQUIRED_LOOKUP_COLUMNS.difference(columns)
        if missing:
            raise RuntimeError(
                f"Colonnes manquantes dans {csv_path.name} : {sorted(missing)}"
            )

        sample: list[dict[str, str]] = []
        total_rows = 0
        for row in reader:
            total_rows += 1
            if len(sample) < preview_rows:
                sample.append(row)

    if total_rows == 0:
        raise RuntimeError(f"Le fichier Lookup CSV ne contient aucune ligne : {csv_path}")

    print("\n=== VÉRIFICATION DATASET 2 : TAXI ZONE LOOKUP (CSV) ===")
    print(f"Fichier        : {csv_path}")
    print(f"Taille         : {format_bytes(csv_path.stat().st_size)}")
    print(f"Nombre lignes  : {total_rows:,}")
    print(f"Colonnes       : {columns}")
    print(f"Aperçu ({len(sample)} premières lignes) :")
    for row in sample:
        print(f"  {row}")


def verify_shapefile(shapefile_dir: Path) -> None:
    """Verify that all required shapefile components exist and are non-empty."""
    found = find_shapefile_components(shapefile_dir)
    missing = REQUIRED_SHAPEFILE_EXTENSIONS.difference(found.keys())
    if missing:
        raise RuntimeError(
            f"Composants Shapefile manquants dans {shapefile_dir} : {sorted(missing)}"
        )

    print("\n=== VÉRIFICATION DATASET 3 : TAXI ZONE SHAPEFILE ===")
    print(f"Dossier        : {shapefile_dir}")
    for ext in sorted(REQUIRED_SHAPEFILE_EXTENSIONS):
        path = found[ext]
        print(f"  - {path.name} ({format_bytes(path.stat().st_size)})")


def ensure_project_directories(directories: Iterable[Path]) -> None:
    """Ensure required raw data directories exist."""
    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Télécharge et vérifie les datasets officiels NYC TLC."
    )
    parser.add_argument(
        "--month",
        type=str,
        required=True,
        help="Mois Yellow Taxi obligatoire au format YYYY-MM.",
    )
    return parser.parse_args()


def main() -> int:
    """Run the discovery, streaming download, extraction, and verification flow."""
    args = parse_args()
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.month):
        raise ValueError("--month doit être au format YYYY-MM")
    if (MANIFEST_DIR / f"tlc_{args.month}.json").exists():
        raise FileExistsError("Manifeste déjà présent pour ce mois ; aucun écrasement")
    ensure_project_directories([YELLOW_DIR, LOOKUP_DIR, SHAPEFILE_DIR])

    with create_session() as session:
        links = fetch_official_links(session, preferred_month=args.month)

        targets = {
            "yellow_taxi": YELLOW_DIR / Path(links["yellow_taxi"]).name,
            "taxi_zone_lookup": LOOKUP_DIR / Path(links["taxi_zone_lookup"]).name,
            "taxi_zone_shapefile": SHAPEFILE_DIR / Path(links["taxi_zone_shapefile"]).name,
        }

        remotes = {
            key: get_remote_metadata(session, url) for key, url in links.items()
        }

        print("\n=== FICHIERS OFFICIELS À TÉLÉCHARGER ===")
        for key, remote in remotes.items():
            print(
                f"- {key}: {targets[key].name} | {format_bytes(remote.content_length)} | "
                f"Modifié: {remote.last_modified or 'N/A'}\n  URL: {remote.url}"
            )
        print()

        records = []
        for key, remote in remotes.items():
            target = targets[key]
            acquired_at = None
            if not target.exists():
                download_file_streaming(session, remote, target, key)
                acquired_at = datetime.now(timezone.utc).isoformat()
            facts = file_facts(target, key)
            if not acquired_at and remote.content_length is not None and facts["size_bytes"] != remote.content_length:
                raise RuntimeError(f"Fichier existant de taille différente de HEAD ; conservation sans écrasement : {target}")
            if acquired_at and remote.content_length is not None and facts["size_bytes"] != remote.content_length:
                raise RuntimeError(f"Taille différente de HEAD pour {target}")
            records.append({"source_id": key, "requested_month": args.month,
                            "resolved_official_url": remote.url,
                            "file_name": target.name,
                            "relative_path": target.relative_to(PROJECT_ROOT).as_posix(),
                            **facts, "acquired_at_utc": acquired_at,
                            "last_modified": remote.last_modified if acquired_at else None,
                            "etag": remote.etag if acquired_at else None,
                            "validation_status": "validated_at_acquisition" if acquired_at else "existing_local_validated_provenance_unverified"})

    manifest_path = write_manifest(args.month, records)
    logger.info("Manifeste d'acquisition : %s", manifest_path)

    extract_shapefile(targets["taxi_zone_shapefile"], SHAPEFILE_DIR)

    verify_parquet(targets["yellow_taxi"])
    verify_lookup(targets["taxi_zone_lookup"])
    verify_shapefile(SHAPEFILE_DIR)

    logger.info("Tous les datasets ont été téléchargés et vérifiés avec succès.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        logger.error("Échec du script : %s", exc)
        sys.exit(1)
