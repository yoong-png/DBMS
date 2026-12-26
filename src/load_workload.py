# Streams data/ycsb_workload_a_*.csv in batches, parses tx_id, operation, key, and field0–field9, and returns clean write/read metrics 
# (throughput, latency).

import csv
from pathlib import Path
from typing import Dict, Iterator, List

FIELD_KEYS = [f"field{i}" for i in range(10)]


def iter_workload_batches(csv_path: Path, batch_size: int = 500) -> Iterator[List[Dict]]:
    """Yields batches of parsed YCSB workload rows from a CSV file."""
    batch: List[Dict] = []

    with csv_path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            payload = {k: row.get(k, "") for k in FIELD_KEYS}
            record = {
                "tx_id": int(row["tx_id"]),
                "operation": row["operation"].strip().upper(),
                "table": row.get("table", "usertable").strip(),
                "key": row["key"].strip(),
                "payload": payload,
            }
            batch.append(record)

            if len(batch) >= batch_size:
                yield batch
                batch = []

    if batch:
        yield batch
