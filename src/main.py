# Your main CLI orchestrator; reads .env / CLI flags and runs baseline vs. proposed across 10k, 50k, 100k, and 250k scales into results/

import argparse
import json
import os
import sys
from pathlib import Path
from typing import List

from dotenv import load_dotenv
from pymongo import MongoClient

SRC_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SRC_DIR.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from baseline_runner import run_baseline
from verifier_recovery import run_proposed_with_recovery


def resolve_datasets(data_dir: Path, scales: List[str]) -> List[Path]:
    paths = []
    for scale in scales:
        candidate = data_dir / f"ycsb_{scale}.csv"
        if candidate.exists():
            paths.append(candidate)
        else:
            print(f"[WARN] Missing dataset: {candidate}")
    return paths


def main() -> None:
    load_dotenv(PROJECT_ROOT / ".env")

    parser = argparse.ArgumentParser(description="Run MongoDB Baseline vs Hash-Chain Experiments")
    parser.add_argument(
        "--scales",
        nargs="+",
        default=["10000", "50000", "100000", "250000"], #"10000", "50000", "100000", "250000"
        help="Dataset scales matching ycsb_workload_a_<scale>.csv",
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--tamper-ratio", type=float, default=0.02)
    parser.add_argument("--crash-at-batch", type=int, default=None)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--mode",
        choices=["all", "baseline", "proposed"],
        default="all",
    )
    args = parser.parse_args()

    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    db_name = os.getenv("DB_NAME", "glassdb_mongo_ext")

    data_dir = PROJECT_ROOT / "data"
    results_dir = PROJECT_ROOT / "results"
    results_dir.mkdir(parents=True, exist_ok=True)

    datasets = resolve_datasets(data_dir, args.scales)
    if not datasets:
        raise FileNotFoundError(f"No matching CSV files found in {data_dir}")

    client = MongoClient(mongo_uri)
    db = client[db_name]

    combined = []
    for csv_path in datasets:
        scale_tag = csv_path.stem.replace("ycsb_workload_a_", "")
        run_id = f"ycsb_a_{scale_tag}"

        if args.mode in ("all", "baseline"):
            base_summary = run_baseline(
                db=db,
                csv_path=csv_path,
                results_dir=results_dir,
                run_id=run_id,
                batch_size=args.batch_size,
                tamper_ratio=args.tamper_ratio,
                seed=args.seed,
            )
            combined.append(base_summary)
            print(
                f"[BASELINE {scale_tag}] throughput={base_summary['write_throughput_ops_sec']} ops/s "
                f"det_rate={base_summary['detection_rate']}"
            )

        if args.mode in ("all", "proposed"):
            prop_summary = run_proposed_with_recovery(
                db=db,
                csv_path=csv_path,
                results_dir=results_dir,
                run_id=run_id,
                batch_size=args.batch_size,
                tamper_ratio=args.tamper_ratio,
                crash_at_batch=args.crash_at_batch,
                seed=args.seed,
            )
            combined.append(prop_summary)
            print(
                f"[PROPOSED {scale_tag}] throughput={prop_summary['write_throughput_ops_sec']} ops/s "
                f"det_rate={prop_summary['detection_rate']} rec_s={prop_summary['recovery_seconds']} "
                f"remaining_issues={prop_summary['post_recovery_remaining_issues']}"
            )

    summary_path = results_dir / "experiment_summary.json"
    summary_path.write_text(json.dumps(combined, indent=2), encoding="utf-8")
    client.close()
    print(f"[DONE] Saved summary to {summary_path}")


if __name__ == "__main__":
    i=0
    while i < 3:
        main()
        i+=1
