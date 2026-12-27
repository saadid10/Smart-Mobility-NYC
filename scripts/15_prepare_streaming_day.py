"""Préparer les 24 lots horaires réels du 1er octobre 2026, sans Spark ni Pandas."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json
from pathlib import Path
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq


SOURCE = Path("data/processed/yellow_taxi_clean.parquet")
ROOT = Path("data/streaming_replay")
DAY = date(2026, 10, 1)
COLUMNS = (
    "tpep_pickup_datetime", "pickup_date", "pickup_hour",
    "pickup_hour_of_day", "PULocationID", "DOLocationID", "is_valid_nyc_pu",
)


def main() -> None:
    dataset = ds.dataset(SOURCE, format="parquet")
    missing = set(COLUMNS) - set(dataset.schema.names)
    if missing:
        raise ValueError(f"Colonnes absentes : {sorted(missing)}")
    day_filter = ds.field("pickup_date") == DAY
    source_rows = dataset.count_rows(filter=day_filter)
    source_eligible = dataset.count_rows(filter=day_filter & (ds.field("is_valid_nyc_pu") == True))
    if source_rows != 145831 or source_eligible != 145634:
        raise AssertionError(f"Volume quotidien inattendu : {source_rows}, {source_eligible}")
    run_name = datetime.now(timezone.utc).strftime("step7C_oct01_full_%Y%m%dT%H%M%SZ_") + uuid.uuid4().hex[:8]
    output = ROOT / run_name
    output.mkdir(parents=True, exist_ok=False)
    schema = pa.schema([
        pa.field(c, pa.timestamp("us") if c == "pickup_hour" else dataset.schema.field(c).type)
        for c in COLUMNS
    ])
    writers: dict[int, pq.ParquetWriter] = {}
    counts = [0] * 24
    eligible = [0] * 24
    try:
        scanner = dataset.scanner(columns=list(COLUMNS), filter=day_filter,
                                  batch_size=8192, use_threads=False)
        for batch in scanner.to_batches():
            table = pa.Table.from_batches([batch])
            table = table.set_column(2, "pickup_hour", table.column("pickup_hour").cast(pa.timestamp("us")))
            for hour in pc.unique(table.column("pickup_hour_of_day")).to_pylist():
                if hour is None or not 0 <= hour <= 23:
                    raise AssertionError(f"Heure invalide : {hour}")
                part = table.filter(pc.equal(table.column("pickup_hour_of_day"), hour))
                if hour not in writers:
                    writers[hour] = pq.ParquetWriter(
                        output / f"batch-{hour + 1:03d}.parquet", schema,
                        compression="snappy", use_dictionary=True,
                    )
                writers[hour].write_table(part)
                counts[hour] += part.num_rows
                eligible[hour] += pc.sum(part.column("is_valid_nyc_pu").cast(pa.int64())).as_py() or 0
        for writer in writers.values():
            writer.close()
        writers.clear()
        if len(writers) != 0 or any(n == 0 for n in counts):
            raise AssertionError("Un lot horaire est vide")
        if sum(counts) != source_rows or sum(eligible) != source_eligible:
            raise AssertionError("Les sommes horaires diffèrent du Parquet nettoyé")
        files = [
            {"file": f"batch-{hour + 1:03d}.parquet", "hour": hour,
             "rows": counts[hour], "eligible": eligible[hour],
             "special": counts[hour] - eligible[hour]}
            for hour in range(24)
        ]
        manifest = {
            "source": str(SOURCE), "days": [str(DAY)],
            "selection": "tous les trajets nettoyés du 1er octobre 2026, conservés dans 24 fichiers par heure civile historique",
            "source_rows_by_day": {str(DAY): source_rows},
            "source_eligible_by_day": {str(DAY): source_eligible},
            "prepared_rows": sum(counts), "prepared_eligible": sum(eligible),
            "prepared_special": sum(counts) - sum(eligible),
            "physical_timestamp_unit": "microseconds", "files": files,
        }
        (output / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(json.dumps({"output": str(output), "rows": sum(counts),
                          "eligible": sum(eligible), "special": sum(counts) - sum(eligible),
                          "files": len(files)}, ensure_ascii=False), flush=True)
    finally:
        for writer in writers.values():
            writer.close()


if __name__ == "__main__":
    main()
