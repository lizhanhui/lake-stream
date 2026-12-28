#!/usr/bin/env bash
# Verify the unsafe memory primitives in extent-node and journal with Miri.
#
# `fastant` (via fastrace) and `quanta` use inline cpuid assembly for clock
# calibration, which Miri cannot execute. Local std::time-backed shims are
# patched in for Miri runs only, leaving normal builds and Cargo.lock untouched.
#
# io_uring / O_DIRECT / fallocate FFI paths in journal cannot be executed by
# Miri; only the Miri-compatible unit tests are selected below.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

MIRI_TOOLCHAIN="${MIRI_TOOLCHAIN:-nightly-2026-11-17}"
# Tokio's event loop needs syscall shims that isolation mode blocks.
export MIRIFLAGS="${MIRIFLAGS:--Zmiri-disable-isolation}"

PATCH_ARGS=(
  "--config=patch.crates-io.fastant.path=\"$ROOT/scripts/miri/fastant\""
  "--config=patch.crates-io.quanta.path=\"$ROOT/scripts/miri/quanta\""
)

# `--config patch.crates-io` resolves through the workspace Cargo.lock in place;
# restore it on exit so Miri runs never dirty the checkout.
LOCK_BACKUP="$(mktemp)"
cp "$ROOT/Cargo.lock" "$LOCK_BACKUP"
trap 'cp "$LOCK_BACKUP" "$ROOT/Cargo.lock"; rm -f "$LOCK_BACKUP"' EXIT

cargo "+$MIRI_TOOLCHAIN" miri test "${PATCH_ARGS[@]}" -p extent-node --lib -- \
  extent::arena::tests:: \
  extent::tests:: \
  ack_queue::tests:: \
  stream::pipeline::tests::

cargo "+$MIRI_TOOLCHAIN" miri test "${PATCH_ARGS[@]}" -p journal --lib -- \
  aligned_buf::tests:: \
  tests::format_superblock_and_batch_header_round_trip \
  tests::marker_relocation_waits_for_durability_and_orders_first_append \
  tests::retired_marker_cannot_be_resurrected_by_late_completion \
  tests::tracker_collect_reclaim_candidates_orders_by_first_lsn_and_respects_cooldown
