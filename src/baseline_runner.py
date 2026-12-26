# Runs native MongoDB (no hash chain), injects a controlled tampering/deletion pass using a saved ground-truth key list, 
# and logs detection rate (expected: 0%) to results/

import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

from load_workload import iter_workload_batches


def _apply_writes_to_usertable(col, writes: List[Dict]) -> None:
    for w in writes:
        col.update_one(
            {"_id": w["key"]},
            {
                "$set": {
                    "table": w["table"],
                    "payload": w["payload"],
                    "last_tx_id": w["tx_id"],
                }
            },
            upsert=True,
        )


def run_baseline(
    db,
    csv_path: Path,
    results_dir: Path,
    run_id: str,
    batch_size: int = 500,
    tamper_ratio: float = 0.02,
    seed: int = 42,
) -> Dict:
    col = db["usertable"]
    col.delete_many({})

    rng = random.Random(seed)
    written_keys: List[str] = []
    write_ops = 0
    read_ops = 0

    t0 = time.perf_counter()
    for batch in iter_workload_batches(csv_path, batch_size=batch_size):
        writes = [r for r in batch if r["operation"] == "WRITE"]
        reads = [r for r in batch if r["operation"] == "READ"]
        read_ops += len(reads)

        if writes:
            _apply_writes_to_usertable(col, writes)
            write_ops += len(writes)
            written_keys.extend(w["key"] for w in writes)

    load_elapsed = time.perf_counter() - t0
    unique_keys = list(dict.fromkeys(written_keys))

    sample_size = max(1, int(len(unique_keys) * tamper_ratio)) if unique_keys else 0
    targets = rng.sample(unique_keys, k=min(sample_size, len(unique_keys)))
    half = len(targets) // 2
    modified_keys = targets[:half]
    deleted_keys = targets[half:]

    for k in modified_keys:
        col.update_one({"_id": k}, {"$set": {"payload.field0": "TAMPERED_VALUE"}})
    for k in deleted_keys:
        col.delete_one({"_id": k})

    # Native MongoDB has no built-in cryptographic tamper detection
    detected_keys: List[str] = []
    ground_truth_keys = sorted(set(modified_keys) | set(deleted_keys))
    detection_rate = 0.0

    summary = {
        "mode": "baseline",
        "run_id": run_id,
        "dataset": csv_path.name,
        "write_ops": write_ops,
        "read_ops": read_ops,
        "load_seconds": round(load_elapsed, 4),
        "write_throughput_ops_sec": round(write_ops / load_elapsed, 2) if load_elapsed > 0 else 0.0,
        "injected_modified": len(modified_keys),
        "injected_deleted": len(deleted_keys),
        "ground_truth_tampered_count": len(ground_truth_keys),
        "detected_count": len(detected_keys),
        "detection_rate": detection_rate,
        "recovery_seconds": None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    results_dir.mkdir(parents=True, exist_ok=True)
    out_file = results_dir / f"{run_id}_baseline.json"
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
