# Builds SHA-256 hash-chained checkpoints over WRITE batches/oplog entries and persists checkpoint metadata
# plus recovery mappings for selective rollback.

import hashlib
import json
from datetime import datetime, timezone
from typing import Dict, List, Optional


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def compute_record_hash(key: str, payload: Dict) -> str:
    raw = canonical_json({"key": key, "payload": payload}).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_batch_digest(entries: List[Dict]) -> str:
    return hashlib.sha256(canonical_json(entries).encode("utf-8")).hexdigest()


def compute_chain_hash(prev_hash: str, seq: int, batch_digest: str) -> str:
    chain_input = f"{prev_hash}:{seq}:{batch_digest}".encode("utf-8")
    return hashlib.sha256(chain_input).hexdigest()


class HashChainLogger:
    def __init__(
        self,
        db,
        run_id: str,
        checkpoint_col: str = "hash_checkpoints",
        snap_col: str = "recovery_snapshots",
    ):
        self.db = db
        self.run_id = run_id
        self.checkpoints = db[checkpoint_col]
        self.snapshots = db[snap_col]
        self.prev_hash = "0" * 64
        self.seq = 0

    def load_latest_chain_state(self) -> Optional[Dict]:
        doc = self.checkpoints.find_one({"run_id": self.run_id}, sort=[("seq", -1)])
        if doc:
            self.prev_hash = doc["chain_hash"]
            self.seq = doc["seq"]
        return doc

    def append_checkpoint(self, writes: List[Dict], force_crash_before_commit: bool = False) -> Dict:
        """Hashes a batch of WRITE operations and appends a chained checkpoint."""
        self.seq += 1
        entries = []
        snapshot_docs = []

        for w in writes:
            rec_hash = compute_record_hash(w["key"], w["payload"])
            entries.append({"tx_id": w["tx_id"], "key": w["key"], "rec_hash": rec_hash})
            snapshot_docs.append({
                "run_id": self.run_id,
                "seq": self.seq,
                "tx_id": w["tx_id"],
                "key": w["key"],
                "payload": w["payload"],
                "rec_hash": rec_hash,
            })

        batch_digest = compute_batch_digest(entries)
        chain_hash = compute_chain_hash(self.prev_hash, self.seq, batch_digest)

        checkpoint_doc = {
            "run_id": self.run_id,
            "seq": self.seq,
            "tx_start": writes[0]["tx_id"] if writes else None,
            "tx_end": writes[-1]["tx_id"] if writes else None,
            "count": len(writes),
            "prev_hash": self.prev_hash,
            "batch_digest": batch_digest,
            "chain_hash": chain_hash,
            "entries": entries,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

        if force_crash_before_commit:
            raise RuntimeError(f"Simulated crash before committing checkpoint seq={self.seq}")

        if snapshot_docs:
            self.snapshots.insert_many(snapshot_docs, ordered=False)

        self.checkpoints.insert_one(checkpoint_doc)
        self.prev_hash = chain_hash
        return checkpoint_doc

    def verify_chain(self) -> Dict:
        """Verifies checkpoint chain integrity and live usertable state against latest writes."""
        docs = list(self.checkpoints.find({"run_id": self.run_id}).sort("seq", 1))
        expected_prev = "0" * 64
        broken_seqs = []
        latest_expected: Dict[str, Dict] = {}

        for doc in docs:
            seq = doc["seq"]
            entries = doc.get("entries", [])

            if doc.get("prev_hash") != expected_prev:
                broken_seqs.append(seq)

            recomputed_batch_digest = compute_batch_digest(entries)
            if recomputed_batch_digest != doc.get("batch_digest"):
                broken_seqs.append(seq)

            expected_chain_hash = compute_chain_hash(
                doc.get("prev_hash", ""),
                seq,
                doc.get("batch_digest", ""),
            )
            if expected_chain_hash != doc.get("chain_hash"):
                broken_seqs.append(seq)

            for entry in entries:
                latest_expected[entry["key"]] = {
                    "seq": seq,
                    "tx_id": entry["tx_id"],
                    "rec_hash": entry["rec_hash"],
                }

            expected_prev = doc.get("chain_hash", "")

        usertable = self.db["usertable"]
        tampered_keys = []
        missing_keys = []

        for key, meta in latest_expected.items():
            live_doc = usertable.find_one({"_id": key})
            if live_doc is None:
                missing_keys.append({
                    "seq": meta["seq"],
                    "tx_id": meta["tx_id"],
                    "key": key,
                })
                continue

            live_payload = live_doc.get("payload", {})
            live_hash = compute_record_hash(key, live_payload)
            if live_hash != meta["rec_hash"]:
                tampered_keys.append({
                    "seq": meta["seq"],
                    "tx_id": meta["tx_id"],
                    "key": key,
                    "expected_hash": meta["rec_hash"],
                    "actual_hash": live_hash,
                })

        affected_keys = sorted(
            {item["key"] for item in tampered_keys} | {item["key"] for item in missing_keys}
        )
        return {
            "run_id": self.run_id,
            "checkpoints_checked": len(docs),
            "broken_seqs": sorted(set(broken_seqs)),
            "tampered_count": len(tampered_keys),
            "missing_count": len(missing_keys),
            "affected_keys": affected_keys,
            "tampered_details": tampered_keys,
            "missing_details": missing_keys,
        }
