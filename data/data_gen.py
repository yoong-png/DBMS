import csv
import os
import random
import string
import numpy as np

# Configuration matching YCSB Workload A & GlassDB setup
SCALES = [10_000, 50_000, 100_000, 250_000]
READ_RATIO = 0.50       # 50% Read / 50% Write
NUM_FIELDS = 10         # Standard YCSB default: 10 fields
FIELD_LENGTH = 100      # Standard YCSB default: 100 bytes per field (1 KB total)
ZIPF_ALPHA = 1.99       # Controls key skew (1 + 0.99 standard YCSB constant)
OUTPUT_DIR = "data"

# Pre-generate a fast character pool for 100-byte field payloads
CHAR_POOL = "".join(random.choices(string.ascii_letters + string.digits, k=100_000))

def generate_payload(rng):
    """Generates a 10-field YCSB record payload (1 KB total)."""
    record = {}
    pool_len = len(CHAR_POOL) - FIELD_LENGTH
    for i in range(NUM_FIELDS):
        start = rng.integers(0, pool_len)
        record[f"field{i}"] = CHAR_POOL[start : start + FIELD_LENGTH]
    return record

def generate_dataset(num_records):
    rng = np.random.default_rng(seed=42)
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    # 1. Generate balanced 50/50 READ and WRITE operations
    num_reads = int(num_records * READ_RATIO)
    num_writes = num_records - num_reads
    operations = np.array(["READ"] * num_reads + ["WRITE"] * num_writes)
    rng.shuffle(operations)

    # 2. Generate Zipfian-distributed keys (bounded within the keyspace)
    # Keyspace size typically scales with record count
    keyspace_size = num_records
    raw_zipf = rng.zipf(ZIPF_ALPHA, size=num_records)
    key_indices = (raw_zipf - 1) % keyspace_size

    # 3. Write transactions to CSV
    filename = os.path.join(OUTPUT_DIR, f"ycsb_{num_records}.csv")
    fieldnames = ["tx_id", "operation", "table", "key"] + [f"field{i}" for i in range(NUM_FIELDS)]

    with open(filename, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        for tx_id in range(1, num_records + 1):
            op = operations[tx_id - 1]
            key = f"user{key_indices[tx_id - 1]:010d}"
            
            row = {
                "tx_id": tx_id,
                "operation": op,
                "table": "usertable",
                "key": key,
            }

            # Include 1 KB field values only on WRITE operations; leave empty on READs
            if op == "WRITE":
                row.update(generate_payload(rng))
            
            writer.writerow(row)

    print(f"Generated {filename} ({num_records:,} records | {num_reads:,} READ, {num_writes:,} WRITE)")

if __name__ == "__main__":
    for scale in SCALES:
        generate_dataset(scale)
