# Reads results/*.csv or results/*.json and outputs the comparison tables/charts you’ll drop into Section 5.

import json
from pathlib import Path
from typing import Dict, List

import matplotlib.pyplot as plt


def load_records(results_dir: Path) -> List[Dict]:
    summary_file = results_dir / "experiment_summary.json"
    if summary_file.exists():
        return json.loads(summary_file.read_text(encoding="utf-8"))

    records: List[Dict] = []
    for p in sorted(results_dir.glob("*.json")):
        if p.name == "experiment_summary.json":
            continue
        records.append(json.loads(p.read_text(encoding="utf-8")))
    return records


def scale_key(rec: Dict) -> int:
    name = rec.get("dataset", "")
    digits = "".join(ch for ch in name if ch.isdigit())
    return int(digits) if digits else 0


def main() -> None:
    project_root = Path(__file__).resolve().parent.parent
    results_dir = project_root / "results"
    records = load_records(results_dir)

    if not records:
        print(f"[WARN] No result JSON files found in {results_dir}")
        return

    records.sort(key=lambda r: (scale_key(r), r.get("mode", "")))

    print(f"{'Dataset':<28} {'Mode':<20} {'Ops/s':>10} {'DetRate':>8} {'Rec(s)':>8} {'RemErr':>7}")
    print("-" * 92)
    for r in records:
        rec_s = f"{r['recovery_seconds']:.4f}" if r.get("recovery_seconds") is not None else "N/A"
        rem = str(r.get("post_recovery_remaining_issues", "N/A"))
        print(
            f"{r.get('dataset', ''):<28} "
            f"{r.get('mode', ''):<20} "
            f"{r.get('write_throughput_ops_sec', 0):>10.2f} "
            f"{r.get('detection_rate', 0):>8.2f} "
            f"{rec_s:>8} "
            f"{rem:>7}"
        )

    baseline = [r for r in records if r.get("mode") == "baseline"]
    proposed = [r for r in records if r.get("mode") == "proposed_hash_chain"]

    if baseline and proposed:
        labels = [str(scale_key(r)) for r in baseline]
        base_tp = [r.get("write_throughput_ops_sec", 0) for r in baseline]
        prop_tp = [r.get("write_throughput_ops_sec", 0) for r in proposed]

        plt.figure(figsize=(8, 4.5))
        x = range(len(labels))
        width = 0.36
        plt.bar([i - width / 2 for i in x], base_tp, width=width, label="Baseline (Native MongoDB)")
        plt.bar([i + width / 2 for i in x], prop_tp, width=width, label="Proposed (Hash-Chain)")
        plt.xticks(list(x), labels)
        plt.xlabel("Workload Scale (records)")
        plt.ylabel("Write Throughput (ops/sec)")
        plt.title("Write Throughput: Baseline vs. Hash-Chained MongoDB")
        plt.legend()
        plt.tight_layout()
        tp_path = results_dir / "throughput_comparison.png"
        plt.savefig(tp_path, dpi=200)
        plt.close()
        print(f"[SAVED] {tp_path}")

    if proposed:
        labels = [str(scale_key(r)) for r in proposed]
        rec_times = [r.get("recovery_seconds") or 0.0 for r in proposed]

        plt.figure(figsize=(8, 4.5))
        plt.plot(labels, rec_times, marker="o")
        plt.xlabel("Workload Scale (records)")
        plt.ylabel("Recovery Time (seconds)")
        plt.title("Selective Forensic Recovery Time by Scale")
        plt.tight_layout()
        rec_path = results_dir / "recovery_time.png"
        plt.savefig(rec_path, dpi=200)
        plt.close()
        print(f"[SAVED] {rec_path}")


if __name__ == "__main__":
    main()
