#!/usr/bin/env python3
"""Verify Cargo dependency graph isolation for Lake Stream.

Only the two metadata control-plane manager packages (`stream-manager` and
`partition-manager`) may depend on database drivers (SQLx / MySQL / Refinery),
Raft (`openraft`), or embedded RocksDB (`rocksdb` / `librocksdb-sys`).

Every other workspace package (including `common`, `broker-core`, `protocol-*`,
and the root `lake-stream` package containing the `broker` binary) is checked
independently over `cargo metadata --locked --format-version 1`.
"""

from __future__ import annotations

import argparse
from collections import deque
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

MANAGER_PACKAGES = frozenset({"stream-manager", "partition-manager"})

FORBIDDEN_EXACT = frozenset(
    {
        "stream-manager",
        "partition-manager",
        "sqlx",
        "mysql_async",
        "mysql_common",
        "refinery",
        "openraft",
        "rocksdb",
        "librocksdb-sys",
        "rusqlite",
        "libsqlite3-sys",
    }
)

FORBIDDEN_PREFIXES = (
    "sqlx-",
    "mysql_",
    "refinery-",
    "openraft-",
    "rocksdb-",
    "librocksdb-",
)


def is_forbidden(pkg_name: str) -> bool:
    if pkg_name in FORBIDDEN_EXACT:
        return True
    return any(pkg_name.startswith(prefix) for prefix in FORBIDDEN_PREFIXES)


def _dep_kinds_for_resolved_edge(dep_entry: dict[str, Any]) -> set[str]:
    """Extract normalized dependency kinds (`normal`, `build`, `dev`) on a resolved edge."""
    kinds: set[str] = set()
    dep_kinds = dep_entry.get("dep_kinds")
    if not dep_kinds:
        return {"normal"}
    for dk in dep_kinds:
        kind = dk.get("kind")
        kinds.add("normal" if kind is None else str(kind))
    return kinds


def check_metadata(metadata: dict[str, Any]) -> list[tuple[str, list[str]]]:
    """Inspect Cargo metadata and return `(root_pkg_name, shortest_offending_chain)` violations."""
    packages_by_id: dict[str, dict[str, Any]] = {
        pkg["id"]: pkg for pkg in metadata["packages"]
    }
    workspace_member_ids = set(metadata["workspace_members"])
    resolve_nodes: dict[str, dict[str, Any]] = {
        node["id"]: node for node in metadata["resolve"]["nodes"]
    }

    violations: list[tuple[str, list[str]]] = []

    non_manager_members = sorted(
        (packages_by_id[pid] for pid in workspace_member_ids if packages_by_id[pid]["name"] not in MANAGER_PACKAGES),
        key=lambda p: p["name"],
    )

    for root_pkg in non_manager_members:
        root_id = root_pkg["id"]
        root_name = root_pkg["name"]

        # 1. Check ALL declared dependencies (normal, build, dev, optional, target, renamed).
        declared_offender: tuple[str, list[str]] | None = None
        for dep in root_pkg.get("dependencies", []):
            dep_name = dep["name"]
            if is_forbidden(dep_name):
                rename = dep.get("rename")
                label = f"{dep_name} (renamed as {rename})" if rename else dep_name
                kind = dep.get("kind") or "normal"
                opt = ", optional" if dep.get("optional") else ""
                tgt = f", target={dep['target']}" if dep.get("target") else ""
                declared_offender = (
                    root_name,
                    [root_name, f"{label} [declared {kind}{opt}{tgt}]"],
                )
                break
        if declared_offender is not None:
            violations.append(declared_offender)
            continue

        # 2. BFS walk over the resolved dependency graph.
        #    Depth 0 (the non-manager root package): follow normal, build, AND dev edges.
        #    Depth >= 1 (transitive packages): follow normal and build edges only
        #    (do not follow unrelated crates' own dev-dependencies).
        queue: deque[tuple[str, list[str], int]] = deque([(root_id, [root_name], 0)])
        visited: set[str] = {root_id}
        found_chain: list[str] | None = None

        while queue:
            curr_id, path, depth = queue.popleft()
            node = resolve_nodes.get(curr_id)
            if node is None:
                continue

            allowed_kinds = {"normal", "build", "dev"} if depth == 0 else {"normal", "build"}
            for dep_entry in node.get("deps", []):
                kinds = _dep_kinds_for_resolved_edge(dep_entry)
                if not (kinds & allowed_kinds):
                    continue
                next_id = dep_entry["pkg"]
                next_pkg = packages_by_id[next_id]
                next_name = next_pkg["name"]
                edge_alias = dep_entry.get("name")
                step_label = (
                    f"{next_name} (as {edge_alias})"
                    if edge_alias and edge_alias.replace("-", "_") != next_name.replace("-", "_")
                    else next_name
                )
                next_path = [*path, step_label]
                if is_forbidden(next_name):
                    found_chain = next_path
                    break
                if next_id not in visited:
                    visited.add(next_id)
                    queue.append((next_id, next_path, depth + 1))
            if found_chain is not None:
                break

        if found_chain is not None:
            violations.append((root_name, found_chain))

    return violations


def run_self_test() -> None:
    """Verify the checker catches indirect/renamed/dev violations and ignores harmless workspace-only deps."""
    # Fixture 1: Injected indirect violation via renamed transitive crate + dev-dep violation.
    bad_metadata = {
        "workspace_members": ["pkg-app", "pkg-broker", "pkg-pm"],
        "packages": [
            {
                "id": "pkg-app",
                "name": "app",
                "dependencies": [
                    {"name": "mid", "kind": None, "optional": False, "rename": None, "target": None}
                ],
            },
            {
                "id": "pkg-mid",
                "name": "mid",
                "dependencies": [
                    {
                        "name": "rocksdb",
                        "kind": None,
                        "optional": True,
                        "rename": "kv_engine",
                        "target": None,
                    }
                ],
            },
            {
                "id": "pkg-rocksdb",
                "name": "rocksdb",
                "dependencies": [
                    {"name": "librocksdb-sys", "kind": None, "optional": False, "rename": None, "target": None}
                ],
            },
            {"id": "pkg-rocks-sys", "name": "librocksdb-sys", "dependencies": []},
            {
                "id": "pkg-broker",
                "name": "broker-core",
                "dependencies": [
                    {"name": "test-helper", "kind": "dev", "optional": False, "rename": None, "target": None}
                ],
            },
            {
                "id": "pkg-helper",
                "name": "test-helper",
                "dependencies": [
                    {"name": "sqlx-mysql", "kind": None, "optional": False, "rename": None, "target": None}
                ],
            },
            {"id": "pkg-sqlx-mysql", "name": "sqlx-mysql", "dependencies": []},
            {
                "id": "pkg-pm",
                "name": "partition-manager",
                "dependencies": [
                    {"name": "sqlx-mysql", "kind": None, "optional": False, "rename": None, "target": None}
                ],
            },
        ],
        "resolve": {
            "nodes": [
                {"id": "pkg-app", "deps": [{"name": "mid", "pkg": "pkg-mid", "dep_kinds": [{"kind": None}]}]},
                {
                    "id": "pkg-mid",
                    "deps": [{"name": "kv_engine", "pkg": "pkg-rocksdb", "dep_kinds": [{"kind": None}]}],
                },
                {
                    "id": "pkg-rocksdb",
                    "deps": [{"name": "librocksdb-sys", "pkg": "pkg-rocks-sys", "dep_kinds": [{"kind": None}]}],
                },
                {"id": "pkg-rocks-sys", "deps": []},
                {
                    "id": "pkg-broker",
                    "deps": [{"name": "test_helper", "pkg": "pkg-helper", "dep_kinds": [{"kind": "dev"}]}],
                },
                {
                    "id": "pkg-helper",
                    "deps": [{"name": "sqlx_mysql", "pkg": "pkg-sqlx-mysql", "dep_kinds": [{"kind": None}]}],
                },
                {"id": "pkg-sqlx-mysql", "deps": []},
                {
                    "id": "pkg-pm",
                    "deps": [{"name": "sqlx_mysql", "pkg": "pkg-sqlx-mysql", "dep_kinds": [{"kind": None}]}],
                },
            ]
        },
    }
    bad_violations = dict(check_metadata(bad_metadata))
    assert "app" in bad_violations, f"expected app violation, got {bad_violations}"
    assert bad_violations["app"] == ["app", "mid", "rocksdb (as kv_engine)"], bad_violations["app"]
    assert "broker-core" in bad_violations, f"expected broker-core dev violation, got {bad_violations}"
    assert bad_violations["broker-core"] == ["broker-core", "test-helper", "sqlx-mysql"], bad_violations["broker-core"]
    assert "partition-manager" not in bad_violations

    # Fixture 2: Harmless workspace-only declaration (only manager crates + unrelated transitive dev-dep).
    good_metadata = {
        "workspace_members": ["pkg-broker", "pkg-pm"],
        "packages": [
            {
                "id": "pkg-broker",
                "name": "broker-core",
                "dependencies": [
                    {"name": "third-party", "kind": None, "optional": False, "rename": None, "target": None}
                ],
            },
            {
                "id": "pkg-third",
                "name": "third-party",
                "dependencies": [
                    {"name": "sqlx", "kind": "dev", "optional": False, "rename": None, "target": None}
                ],
            },
            {"id": "pkg-sqlx", "name": "sqlx", "dependencies": []},
            {
                "id": "pkg-pm",
                "name": "partition-manager",
                "dependencies": [
                    {"name": "sqlx", "kind": None, "optional": False, "rename": None, "target": None}
                ],
            },
        ],
        "resolve": {
            "nodes": [
                {
                    "id": "pkg-broker",
                    "deps": [{"name": "third_party", "pkg": "pkg-third", "dep_kinds": [{"kind": None}]}],
                },
                {
                    "id": "pkg-third",
                    "deps": [{"name": "sqlx", "pkg": "pkg-sqlx", "dep_kinds": [{"kind": "dev"}]}],
                },
                {"id": "pkg-sqlx", "deps": []},
                {
                    "id": "pkg-pm",
                    "deps": [{"name": "sqlx", "pkg": "pkg-sqlx", "dep_kinds": [{"kind": None}]}],
                },
            ]
        },
    }
    good_violations = check_metadata(good_metadata)
    assert good_violations == [], f"expected zero violations for harmless workspace-only deps, got {good_violations}"
    print("self-test passed: indirect/renamed/dev fixture rejected; harmless workspace-only fixture accepted")


def load_workspace_metadata(manifest_path: Path | None) -> dict[str, Any]:
    cmd = ["cargo", "metadata", "--locked", "--format-version", "1"]
    if manifest_path is not None:
        cmd.extend(["--manifest-path", str(manifest_path)])
    proc = subprocess.run(cmd, check=True, capture_output=True, text=True)
    return json.loads(proc.stdout)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-path", type=Path, default=None)
    parser.add_argument("--self-test", action="store_true", help="Run fixture self-tests")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    metadata = load_workspace_metadata(args.manifest_path)
    packages_by_id = {pkg["id"]: pkg for pkg in metadata["packages"]}
    checked_names = sorted(
        packages_by_id[pid]["name"]
        for pid in metadata["workspace_members"]
        if packages_by_id[pid]["name"] not in MANAGER_PACKAGES
    )

    # Verify both `broker-core` and root `lake-stream` (which builds the `broker` binary) are present.
    for required in ("broker-core", "lake-stream", "common"):
        if required not in checked_names:
            print(f"ERROR: expected workspace package `{required}` not found", file=sys.stderr)
            return 2

    lake_stream_pkg = next(
        packages_by_id[pid]
        for pid in metadata["workspace_members"]
        if packages_by_id[pid]["name"] == "lake-stream"
    )
    bin_names = [t["name"] for t in lake_stream_pkg["targets"] if "bin" in t["kind"]]
    if "broker" not in bin_names:
        print(f"ERROR: expected `broker` binary in `lake-stream`, found {bin_names}", file=sys.stderr)
        return 2
    if "stream-manager" in bin_names:
        print("ERROR: `stream-manager` binary must not reside in `lake-stream`", file=sys.stderr)
        return 2

    violations = check_metadata(metadata)
    if violations:
        print("DEPENDENCY GRAPH ISOLATION FAILED:", file=sys.stderr)
        for pkg_name, chain in violations:
            print(f"  - {pkg_name}: {' -> '.join(chain)}", file=sys.stderr)
        return 1

    print(
        f"OK: {len(checked_names)} non-manager workspace packages "
        f"(including `broker-core`, `common`, and `lake-stream` bin `broker`) "
        f"have zero reachable manager/DB/Raft/RocksDB dependencies."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
