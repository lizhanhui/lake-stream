"""Check the effective storage TOML files locally before broker SQS rollout."""

import argparse
from pathlib import Path
import tomllib


def validate(sm, pm, en, broker):
    if any(v.get("metadata_backend") != "raft" for v in sm + pm):
        raise ValueError("every SM and PM voter must explicitly select raft")
    clusters = {v.get("cluster", "").strip() for v in pm}
    if len(clusters) != 1 or not next(iter(clusters)):
        raise ValueError("every PM voter must share a non-empty cluster ID")
    cluster = next(iter(clusters))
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
        if "local_kv" in config:
            raise ValueError("remove obsolete [local_kv]; use shared PM-managed [partition]")
        if config.get("cluster_id", "").strip() != cluster:
            raise ValueError("each broker cluster_id must match the PM cluster")
        partition = config.get("partition", {})
        if {"server", "partitions", "mode", "host", "managers", "listen"}.intersection(partition):
            raise ValueError("use flat [partition] with PM enrollment and placement")
        addrs = partition.get("manager_addrs", [])
        if not isinstance(addrs, list) or not addrs or any(not isinstance(a, str) or not a.strip() for a in addrs):
            raise ValueError("each broker needs non-empty partition.manager_addrs")
        if not isinstance(partition.get("rpc_key_env"), str) or not partition["rpc_key_env"].strip():
            raise ValueError("each broker needs partition.rpc_key_env")
        address = config.get("advertise_host", "").strip().lower()
        port = partition.get("port")
        if (
            address in ("", "0.0.0.0", "::")
            or isinstance(port, bool)
            or not isinstance(port, int)
            or not 0 < port <= 65535
        ):
            raise ValueError("each broker needs an advertised address and a fixed PS port")
        endpoint = (address, port)
        if endpoint in endpoints:
            raise ValueError("each broker needs a distinct advertised PS endpoint")
        endpoints.add(endpoint)
        storage_class = partition.get("storage_class", "journal_s3")
        replication_factor = partition.get("replication_factor", 3)
        if storage_class != "journal_s3" or replication_factor < 3:
            raise ValueError("each range-owning broker needs a JournalS3 WAL and at least three replicas")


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
