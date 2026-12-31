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
    endpoints = set()
    for config in broker:
        host = config.get("partition", {}).get("host", {})
        if {"server", "partitions", "mode"}.intersection(host):
            raise ValueError("use PM enrollment and placement, not static PS identities or ranges")
        address = config.get("advertise_host", "").strip().lower()
        bind, _, port = host.get("listen", "").rpartition(":")
        if address in ("", "0.0.0.0", "::") or not bind or not port.isdecimal() or not 0 < int(port) <= 65535:
            raise ValueError("each host needs an advertised address and a fixed PS listen port")
        endpoint = (address, int(port))
        if endpoint in endpoints:
            raise ValueError("each broker needs a distinct advertised PS endpoint")
        endpoints.add(endpoint)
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
