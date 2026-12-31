"""Check the effective storage TOML files locally before broker SQS rollout."""

import argparse
from pathlib import Path
import tomllib


def validate(sm, pm, en, broker):
    if any(v.get("metadata_backend") != "raft" for v in sm + pm):
        raise ValueError("every SM and PM voter must explicitly select raft")
    for voter in sm:
        retention = voter.get("metadata_retention_secs", -1)
        if retention != 0 and retention < 16 * 86400:
            raise ValueError("explicitly disable SM pruning for bounded tests or keep >=16 days")
    if len(en) < 3 or len({node.get("node_id") for node in en if node.get("node_id")}) != len(en):
        raise ValueError("supply at least three ENs with distinct explicit node IDs")
    for node in en:
        if not node.get("journal_path", "").strip() or node.get("journal_max_batch_bytes") != 2097152:
            raise ValueError("each EN needs a persistent journal path and a 2 MiB journal batch")
        url = node.get("object_store_url", "").strip()
        if not url or url.startswith("memory:"):
            raise ValueError("each EN needs durable object storage")
    hosts = [config.get("partition", {}).get("host", {}) for config in broker]
    for field in ("id", "incarnation", "endpoint"):
        values = [host.get("server", {}).get(field) for host in hosts]
        if not all(values) or len(set(values)) != len(values):
            raise ValueError(f"range-owning brokers need distinct explicit server {field} values")
    for host in hosts:
        if host.get("storage_class") != "journal_s3" or host.get("replication_factor", 0) < 3:
            raise ValueError("each range-owning broker needs an explicit JournalS3 WAL and at least three replicas")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for role in ("sm", "pm", "en", "broker"):
        parser.add_argument("--" + role, nargs="+", type=Path, required=True)
    args = parser.parse_args()
    try:
        validate(**{role: [tomllib.loads(p.read_text()) for p in paths]
                    for role, paths in vars(args).items()})
    except (ValueError, OSError) as error:
        parser.error(str(error))
