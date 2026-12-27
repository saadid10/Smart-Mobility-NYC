"""Préparer un petit rejeu réel, immuable, sans lancer Spark ni charger le mois en mémoire."""

from __future__ import annotations

from bisect import insort
from collections import Counter, defaultdict
from datetime import date
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq


SOURCE = Path("data/processed/yellow_taxi_clean.parquet")
OUTPUT = Path("data/streaming_replay/step7A_oct01_oct02")
DATES = (date(2026, 10, 1), date(2026, 10, 2))
PER_HOUR = 8
SPECIAL_PER_DAY = 2
ROWS_PER_FILE = 48
COLUMNS = (
    "tpep_pickup_datetime",
    "pickup_date",
    "pickup_hour",
    "pickup_hour_of_day",
    "PULocationID",
    "DOLocationID",
    "is_valid_nyc_pu",
)


def sort_key(row: dict) -> tuple:
    return (
        row["tpep_pickup_datetime"],
        row["PULocationID"],
        row["DOLocationID"],
    )


def keep_first(bucket: list, row: dict, limit: int, serial: int) -> None:
    insort(bucket, (sort_key(row), serial, row))
    if len(bucket) > limit:
        bucket.pop()


def main() -> None:
    if OUTPUT.exists():
        raise FileExistsError(f"Sortie déjà présente : {OUTPUT}")
    if not SOURCE.exists():
        raise FileNotFoundError(SOURCE)

    dataset = ds.dataset(SOURCE, format="parquet")
    missing = set(COLUMNS) - set(dataset.schema.names)
    if missing:
        raise ValueError(f"Colonnes absentes : {sorted(missing)}")

    daily = Counter()
    eligible = Counter()
    selected = defaultdict(list)
    special = defaultdict(list)
    date_filter = ds.field("pickup_date").isin(DATES)
    scanner = dataset.scanner(columns=list(COLUMNS), filter=date_filter,
                              batch_size=8192, use_threads=False)
    serial = 0
    for batch in scanner.to_batches():
        for row in batch.to_pylist():
            serial += 1
            day = row["pickup_date"]
            daily[str(day)] += 1
            if row["is_valid_nyc_pu"]:
                eligible[str(day)] += 1
                key = (day, row["pickup_hour_of_day"])
                keep_first(selected[key], row, PER_HOUR, serial)
            else:
                keep_first(special[day], row, SPECIAL_PER_DAY, serial)

    rows = [row for bucket in selected.values() for _, _, row in bucket]
    rows.extend(row for bucket in special.values() for _, _, row in bucket)
    rows.sort(key=lambda r: (r["tpep_pickup_datetime"], r["PULocationID"],
                             r["DOLocationID"], r["is_valid_nyc_pu"]))
    if any(len(selected[(day, hour)]) != PER_HOUR for day in DATES for hour in range(24)):
        raise AssertionError("Une heure ne contient pas assez de trajets admissibles")
    if any(len(special[day]) != SPECIAL_PER_DAY for day in DATES):
        raise AssertionError("Une journée ne contient pas assez de zones spéciales")

    OUTPUT.mkdir(parents=True)
    try:
        files = []
        schema = pa.schema([dataset.schema.field(c) for c in COLUMNS])
        for index, start in enumerate(range(0, len(rows), ROWS_PER_FILE), 1):
            chunk = rows[start:start + ROWS_PER_FILE]
            name = f"batch-{index:03d}.parquet"
            table = pa.Table.from_pylist(chunk, schema=schema)
            pq.write_table(table, OUTPUT / name, compression="snappy")
            files.append({"file": name, "rows": len(chunk),
                          "eligible": sum(bool(r["is_valid_nyc_pu"]) for r in chunk)})
        manifest = {
            "source": str(SOURCE), "days": [str(d) for d in DATES],
            "selection": "8 premiers pickups éligibles par heure et 2 premiers pickups de zone spéciale par jour; ordre (timestamp, PU, DO)",
            "source_rows_by_day": dict(daily), "source_eligible_by_day": dict(eligible),
            "prepared_rows": len(rows),
            "prepared_eligible": sum(bool(r["is_valid_nyc_pu"]) for r in rows),
            "prepared_special": sum(not r["is_valid_nyc_pu"] for r in rows),
            "files": files,
        }
        (OUTPUT / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(json.dumps(manifest, ensure_ascii=False, indent=2))
    except BaseException:
        for path in OUTPUT.iterdir():
            path.unlink()
        OUTPUT.rmdir()
        raise


if __name__ == "__main__":
    main()
