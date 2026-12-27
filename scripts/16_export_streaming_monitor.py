"""Auditer 7C en lecture seule et exporter des résultats historiques pour un futur monitor."""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import uuid

import pyarrow as pa
import pyarrow.parquet as pq


ROOT = Path("data/streaming_replay")
RUN = ROOT / "structured_streaming/20261215T142534Z-fa0b6c82"
EXPORT_ROOT = ROOT / "monitor_exports"


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, data: object) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def ids(path: Path) -> list[int]:
    return sorted(int(p.name) for p in path.iterdir() if p.is_file() and p.name.isdecimal())


def key(row: dict) -> tuple:
    return (row["PULocationID"], str(row["pickup_date"]), row["pickup_hour_of_day"], row["is_valid_nyc_pu"])


def counts(path: Path) -> Counter:
    return Counter({key(row): row["pickup_count"] for row in pq.read_table(path).to_pylist()})


def stats(values: list[float]) -> dict:
    return {
        "min": min(values), "max": max(values),
        "mean": round(statistics.mean(values), 3),
        "median": round(statistics.median(values), 3),
    }


def folder_size(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def main() -> None:
    session = read_json(RUN / "session.json")
    result = read_json(RUN / "result_manifest.json")
    prior_comparison = read_json(RUN / "batch_comparison.json")
    source = Path(session["source"])
    source_manifest = read_json(source / "manifest.json")
    names = [item["file"] for item in source_manifest["files"]]
    if session["status"] != result["status"] or result["status"] != "final":
        raise AssertionError("Le run n'est pas final")
    if len(names) != 24 or names != [f"batch-{i + 1:03d}.parquet" for i in range(24)]:
        raise AssertionError("Manifest source inattendu")
    for subdir in ("offsets", "commits"):
        if ids(RUN / "checkpoint" / subdir) != list(range(24)):
            raise AssertionError(f"Checkpoint incomplet : {subdir}")
    source_entries = {}
    for log_path in (RUN / "checkpoint/sources/0").iterdir():
        if not log_path.is_file() or not (log_path.name.isdecimal() or log_path.name.endswith(".compact")):
            continue
        for line in log_path.read_text(encoding="utf-8").splitlines()[1:]:
            entry = json.loads(line)
            batch_id = entry["batchId"]
            if batch_id in source_entries and source_entries[batch_id] != entry:
                raise AssertionError(f"Source log contradictoire pour batch {batch_id}")
            source_entries[batch_id] = entry
    if sorted(source_entries) != list(range(24)):
        raise AssertionError("Journal source du checkpoint incomplet")

    summaries = [read_json(RUN / "snapshots" / f"batch-{i:03d}" / "summary.json") for i in range(24)]
    progress = [read_json(RUN / "progress" / f"batch-{i:03d}.json") for i in range(24)]
    arrivals = [read_json(RUN / "arrivals" / f"batch-{i + 1:03d}.json") for i in range(24)]
    source_counts = Counter()
    previous_snapshot = Counter()
    frames = []
    batch_rows = []
    running_total = running_eligible = running_special = 0

    for i, filename in enumerate(names):
        source_table = pq.read_table(source / filename)
        input_table = pq.read_table(RUN / "input" / filename)
        if source_table.column("pickup_hour").type != pa.timestamp("us"):
            source_table = source_table.set_column(
                2, "pickup_hour", source_table.column("pickup_hour").cast(pa.timestamp("us"))
            )
        if not source_table.equals(input_table):
            raise AssertionError(f"Copie d'entrée différente de la source : {filename}")
        file_counts = Counter(key(row) for row in source_table.select(
            ["PULocationID", "pickup_date", "pickup_hour_of_day", "is_valid_nyc_pu"]
        ).to_pylist())
        source_counts.update(file_counts)
        received = sum(file_counts.values())
        eligible = sum(n for k, n in file_counts.items() if k[3])
        special = received - eligible
        running_total += received
        running_eligible += eligible
        running_special += special

        source_log = source_entries[i]
        if source_log["batchId"] != i or not source_log["path"].endswith("/" + filename):
            raise AssertionError(f"Source log incohérent pour batch {i}")
        offset_log = (RUN / "checkpoint/offsets" / str(i)).read_text(encoding="utf-8").splitlines()
        if json.loads(offset_log[2])["logOffset"] != i:
            raise AssertionError(f"Offset incohérent pour batch {i}")

        snapshot = counts(RUN / "snapshots" / f"batch-{i:03d}" / "aggregates.parquet")
        increment = snapshot - previous_snapshot
        if snapshot - increment != previous_snapshot or increment != file_counts:
            raise AssertionError(f"Snapshot incrémental incohérent pour batch {i}")
        previous_snapshot = snapshot
        summary = summaries[i]
        if (summary["batch_id"], summary["delta_events"], summary["total_events"],
            summary["eligible"], summary["special"], summary["bad_time"]) != (
            i, received, running_total, running_eligible, running_special, 0
        ):
            raise AssertionError(f"Résumé incohérent pour batch {i}")
        if progress[i]["batch_id"] != i or progress[i]["num_input_rows"] != received:
            raise AssertionError(f"Progression incohérente pour batch {i}")
        if arrivals[i]["file"] != filename:
            raise AssertionError(f"Arrivée incohérente pour batch {i}")

        duration_ms = progress[i]["duration_ms"].get("triggerExecution")
        if not isinstance(duration_ms, (int, float)) or duration_ms <= 0:
            raise AssertionError(f"Durée manquante pour batch {i}")
        batch_rows.append({
            "batch_id": i, "file": filename, "historical_hour": i,
            "arrival_utc": arrivals[i]["published_utc"],
            "committed_utc": summary["committed_utc"],
            "events": received, "eligible": eligible, "excluded": special,
            "cumulative_events": running_total, "cumulative_eligible": running_eligible,
            "cumulative_excluded": running_special,
            "trigger_duration_ms": duration_ms,
            "observed_throughput_events_s": round(received / (duration_ms / 1000), 3),
            "observed_memory_mb": progress[i]["observed_memory"],
            "phase": "before_controlled_stop" if i < 12 else "after_checkpoint_resume",
        })
        cells = [
            {"zone_id": k[0], "pickup_date": k[1], "hour": k[2], "pickup_count": n}
            for k, n in sorted(snapshot.items()) if k[3]
        ]
        frames.append({"batch_id": i, "status": "final" if i == 23 else "partial",
                       "cumulative_events": running_total, "cumulative_eligible": running_eligible,
                       "cumulative_excluded": running_special, "zone_hour_counts": cells})

    reference = counts(RUN / "batch_reference.parquet")
    final = previous_snapshot
    if source_counts != reference or reference != final:
        raise AssertionError("Écart cellule par cellule entre source, batch et streaming")
    if (running_total, running_eligible, running_special) != (145831, 145634, 197):
        raise AssertionError("Totaux incorrects")
    if (result["events"], result["eligible"], result["special"], result["micro_batches"]) != (
        running_total, running_eligible, running_special, 24
    ) or prior_comparison["full_cell_comparison"] != "identical":
        raise AssertionError("Manifeste final incohérent")

    demand_hour = Counter()
    demand_zone = Counter()
    for (zone, day, hour, valid), n in final.items():
        if valid:
            demand_hour[hour] += n
            demand_zone[zone] += n
    durations = [b["trigger_duration_ms"] / 1000 for b in batch_rows]
    rows = [b["events"] for b in batch_rows]
    rates = [b["observed_throughput_events_s"] for b in batch_rows]
    memory = [b["observed_memory_mb"] for b in batch_rows]
    python_rss = [m["python_rss_mb"] for m in memory if m["python_rss_mb"] is not None]
    children_rss = [m["spark_children_rss_mb"] for m in memory if m["spark_children_rss_mb"] is not None]
    combined_rss = [m["python_rss_mb"] + m["spark_children_rss_mb"] for m in memory
                    if m["python_rss_mb"] is not None and m["spark_children_rss_mb"] is not None]
    sizes = {name: folder_size(RUN / name) for name in
             ("input", "snapshots", "checkpoint", "progress", "arrivals")}
    sizes["final_snapshot_bytes"] = folder_size(RUN / "snapshots/batch-023")
    audit = {
        "run_id": session["run_id"], "source_files": len(names), "commits": 24,
        "offsets": 24, "source_logs": 24, "snapshots": 24,
        "events": running_total, "eligible": running_eligible, "excluded": running_special,
        "sum_batch_deltas": sum(b["events"] for b in batch_rows), "bad_time": 0,
        "source_input_row_equality": True, "increment_per_file_equality": True,
        "source_batch_stream_cell_equality": True,
        "detailed_cells": len(final), "geographic_zone_hour_cells": len(frames[-1]["zone_hour_counts"]),
        "controlled_stop_after_batch": 11, "resume_first_batch": 12,
        "sizes_bytes": sizes,
    }
    monitor = {
        "schema_version": 1, "dataset_kind": "historical_streaming_result_animation",
        "simulation_notice": "Simulation de l'arrivée progressive de trajets historiques ; aucun flux taxi NYC en temps réel.",
        "run_id": session["run_id"], "run_status": "final",
        "historical_period": {"start_local": "2026-10-01T00:00:00",
                              "end_exclusive_local": "2026-10-02T00:00:00",
                              "time_convention": "heure civile métier NYC, timestamp_ntz ; pas de conversion UTC validée"},
        "processing_period_utc": {"started": session["started_utc"],
                                   "finished": session["finished_utc"]},
        "checkpoint": {"status": "24 commits et 24 offsets cohérents", "controlled_pause_after_files": 12,
                       "resume_from_batch_id": 12, "failure_recovery_tested": False},
        "kpis": {"events": running_total, "eligible_pickups": running_eligible,
                 "excluded_special_events": running_special, "micro_batches": 24,
                 "observed_trigger_throughput_events_s": round(running_total / sum(durations), 3)},
        "batches": batch_rows,
        "demand_by_historical_hour": [
            {"hour": hour, "pickup_count": demand_hour[hour]} for hour in range(24)
        ],
        "top_zones": [
            {"zone_id": zone, "pickup_count": count}
            for zone, count in sorted(demand_zone.items(), key=lambda x: (-x[1], x[0]))[:10]
        ],
        "comparison": {"status": "identical", "detailed_cells": len(final),
                       "different_cells": 0, "batch_total": sum(reference.values()),
                       "stream_total": sum(final.values())},
        "performance": {"events_per_batch": stats(rows), "trigger_duration_seconds": stats(durations),
                        "batch_throughput_events_s": stats(rates),
                        "sum_trigger_seconds": round(sum(durations), 3),
                        "resume_process_elapsed_seconds": result["elapsed_seconds"],
                        "python_rss_mb_sampled": stats(python_rss) if python_rss else None,
                        "spark_children_rss_mb_sampled": stats(children_rss) if children_rss else None,
                        "combined_rss_mb_sampled": stats(combined_rss) if combined_rss else None,
                        "sizes_bytes": sizes},
        "animation": {"mode": "saved_historical_results", "frame_count": 24,
                      "frame_file": "frames.json", "active_spark_query": False},
    }

    export = EXPORT_ROOT / (datetime.now(timezone.utc).strftime("step7D_%Y%m%dT%H%M%SZ_") + uuid.uuid4().hex[:8])
    export.mkdir(parents=True, exist_ok=False)
    write_json(export / "audit.json", audit)
    write_json(export / "monitor.json", monitor)
    write_json(export / "frames.json", {"schema_version": 1, "run_id": session["run_id"], "frames": frames})
    files = {}
    for filename in ("audit.json", "monitor.json", "frames.json"):
        path = export / filename
        files[filename] = {"bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    write_json(export / "manifest.json", {
        "schema_version": 1, "source_run": str(RUN), "source_replay": str(source),
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "status": "verified", "files": files,
    })
    print(json.dumps({"export": str(export), "events": running_total,
                      "eligible": running_eligible, "excluded": running_special,
                      "frames": len(frames), "cells": len(final), "checks": "passed"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
