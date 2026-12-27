"""Package only validated 8C features and reproducibility metadata for Colab."""
from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import zipfile

ROOT = Path(__file__).resolve().parent.parent
FEATURES = ROOT / "data/processed/demand_features_2026_seasons_v1.parquet"
REQUIRED = [ROOT / "data/processed/step8c_manifest_v1.json",
            ROOT / "docs/step8C_feature_dictionary.md",
            ROOT / "docs/step8_ml_experiment_protocol.md",
            ROOT / "requirements-lock-tested.txt",
            ROOT / "scripts/step8d_protocol.py"]
ARCHIVE = ROOT / "smart_mobility_training_bundle.zip"


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def bundle_files():
    if not FEATURES.is_dir():
        raise FileNotFoundError(FEATURES)
    files = sorted(p for p in FEATURES.rglob("*") if p.is_file()) + REQUIRED
    for path in files:
        if not path.is_file() or not path.resolve().is_relative_to(ROOT.resolve()):
            raise RuntimeError(f"Fichier absent ou hors projet : {path}")
    return files


def validate_8c():
    manifest = json.loads(REQUIRED[0].read_text(encoding="utf-8"))
    if set(manifest["months"]) != {"2026-01", "2026-04", "2026-07", "2026-10"}:
        raise RuntimeError("Manifeste 8C incomplet")
    if sum(item["ml_output"]["rows"] for item in manifest["months"].values()) != 599640:
        raise RuntimeError("Volume ML 8C inattendu")
    for month, item in manifest["months"].items():
        directory = FEATURES / "year=2026" / f"month={int(month[-2:])}"
        for part in item["ml_output"]["parts"]:
            path = directory / part["name"]
            if path.stat().st_size != part["bytes"] or sha256(path) != part["sha256"]:
                raise RuntimeError(f"Part Parquet modifiée : {path}")


def versions():
    packages = {}
    for name in ("pyspark", "pyarrow", "pandas"):
        try:
            packages[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            packages[name] = None
    return {"python": platform.python_version(), "platform": platform.platform(), "packages": packages,
            "java_note": "Vérifier java -version dans Colab ; verrou local dans requirements-lock-tested.txt"}


def create_bundle(destination=ARCHIVE):
    validate_8c()
    files = bundle_files()
    entries = [{"path": p.relative_to(ROOT).as_posix(), "bytes": p.stat().st_size, "sha256": sha256(p)} for p in files]
    manifest = {"bundle_version": 1, "feature_rows": 599640, "months": ["2026-01", "2026-04", "2026-07", "2026-10"],
                "files": entries, "local_versions": versions()}
    destination = Path(destination)
    if destination.exists():
        raise FileExistsError(f"Archive existante, aucun écrasement : {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".part")
    if temporary.exists():
        raise FileExistsError(temporary)
    try:
        with zipfile.ZipFile(temporary, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=6, allowZip64=True) as archive:
            for path in files:
                archive.write(path, path.relative_to(ROOT).as_posix())
            archive.writestr("bundle_manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
        with zipfile.ZipFile(temporary) as archive:
            if archive.testzip() is not None or set(archive.namelist()) != {e["path"] for e in entries} | {"bundle_manifest.json"}:
                raise RuntimeError("Archive ZIP invalide")
        temporary.rename(destination)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise
    print(f"ARCHIVE {destination} | {destination.stat().st_size} octets | SHA-256 {sha256(destination)}")
    return destination


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ARCHIVE)
    args = parser.parse_args()
    create_bundle(args.output)
