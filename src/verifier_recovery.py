# Re-verifies the chain after tampering or a simulated mid-batch crash, isolates affected keys,
# rolls back only those records from their latest snapshot, and records metrics to results/.

import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

from baseline_runner import _apply_writes_to_usertable
from chain_logger import HashChainLogger
from load_workload import iter_workload_batches


def run_proposed_with_recovery(
    db,
    csv_path: Path,
    results_dir: Path,
    run_id: str,
    batch_size: int = 500,
    tamper_ratio: float = 0.02,
    crash_at_batch: Optional[int] = None,
    seed: int = 42,
) -> Dict:
    usertable = db["usertable"]
    usertable.delete_many({})
    db["hash_checkpoints"].delete_many({"run_id": run_id})
    db["recovery_snapshots"].delete_many({"run_id": run_id})
    db["recovery_snapshots"].create_index([("run_id", 1), ("key", 1), ("seq", -1), ("tx_id", -1)])


    logger = HashChainLogger(db=db, run_id=run_id)
    rng = random.Random(seed)

    written_keys: List[str] = []
    write_ops = 0
    read_ops = 0
    crash_triggered = False
    batch_idx = 0

    t0 = time.perf_counter()
    for batch in iter_workload_batches(csv_path, batch_size=batch_size):
        batch_idx += 1
        writes = [r for r in batch if r["operation"] == "WRITE"]
        reads = [r for r in batch if r["operation"] == "READ"]
        read_ops += len(reads)

        if writes:
            _apply_writes_to_usertable(usertable, writes)
            should_crash = crash_at_batch is not None and batch_idx == crash_at_batch
            try:
                logger.append_checkpoint(writes, force_crash_before_commit=should_crash)
            except RuntimeError:
                crash_triggered = True
                break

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
        usertable.update_one({"_id": k}, {"$set": {"payload.field0": "TAMPERED_VALUE"}})
    for k in deleted_keys:
        usertable.delete_one({"_id": k})

    ground_truth_set = set(modified_keys) | set(deleted_keys)

    # Verify + selective forensic recovery
    t_rec = time.perf_counter()
    verification = logger.verify_chain()
    affected_keys = verification["affected_keys"]

    recovered_count = 0
    for key in affected_keys:
        snap = db["recovery_snapshots"].find_one(
            {"run_id": run_id, "key": key},
            sort=[("seq", -1), ("tx_id", -1)],
        )
        if snap:
            usertable.replace_one(
                {"_id": key},
                {
                    "_id": key,
                    "table": "usertable",
                    "payload": snap["payload"],
                    "last_tx_id": snap["tx_id"],
                },
                upsert=True,
            )
            recovered_count += 1

    post_recovery_verify = logger.verify_chain()
    recovery_elapsed = time.perf_counter() - t_rec

    detected_set = set(affected_keys)
    true_positives = len(detected_set & ground_truth_set)
    detection_rate = (true_positives / len(ground_truth_set)) if ground_truth_set else 1.0

    remaining_issues = (
        post_recovery_verify["tampered_count"]
        + post_recovery_verify["missing_count"]
        + len(post_recovery_verify["broken_seqs"])
    )

    summary = {
        "mode": "proposed_hash_chain",
        "run_id": run_id,
        "dataset": csv_path.name,
        "write_ops": write_ops,
        "read_ops": read_ops,
        "load_seconds": round(load_elapsed, 4),
        "write_throughput_ops_sec": round(write_ops / load_elapsed, 2) if load_elapsed > 0 else 0.0,
        "crash_triggered": crash_triggered,
        "checkpoints_checked": verification["checkpoints_checked"],
        "broken_seqs": verification["broken_seqs"],
        "injected_modified": len(modified_keys),
        "injected_deleted": len(deleted_keys),
        "ground_truth_tampered_count": len(ground_truth_set),
        "detected_count": len(affected_keys),
        "true_positives": true_positives,
        "detection_rate": round(detection_rate, 4),
        "recovered_count": recovered_count,
        "recovery_seconds": round(recovery_elapsed, 4),
        "post_recovery_remaining_issues": remaining_issues,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    
    if remaining_issues > 0:
        print("POST_ERR:", post_recovery_verify["broken_seqs"], post_recovery_verify["missing_details"], post_recovery_verify["tampered_details"][:3])


    results_dir.mkdir(parents=True, exist_ok=True)
    out_file = results_dir / f"{run_id}_proposed.json"
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
