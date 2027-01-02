# ── Builder stage ─────────────────────────────────────────────────────────────
# Pin explicit base image versions instead of mutable `latest` tags.
# `rust-toolchain.toml` is installed in its own cached layer below so builds do
# not block when Docker Hub's official `rust:<ver>-trixie` image lags rustup.
ARG RUST_IMAGE=rust:1.100.1-trixie
ARG RUNTIME_IMAGE=debian:trixie-slim
ARG FLATC_VERSION=25.2.10
ARG BUILD_BENCHMARK=false

FROM ${RUST_IMAGE} AS builder

ARG FLATC_VERSION
ARG BUILD_BENCHMARK
ARG TARGETARCH

# Install flatc (exact version matching flatbuffers crate in Cargo.toml) and build deps.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl unzip pkg-config libssl-dev clang libclang-dev \
    && if [ "${TARGETARCH:-amd64}" = "amd64" ]; then \
        curl -fsSL "https://github.com/google/flatbuffers/releases/download/v${FLATC_VERSION}/Linux.flatc.binary.g++-13.zip" -o /tmp/flatc.zip \
        && unzip -o /tmp/flatc.zip -d /usr/local/bin \
        && rm -f /tmp/flatc.zip; \
       else \
        apt-get install -y --no-install-recommends cmake g++ make \
        && curl -fsSL "https://github.com/google/flatbuffers/archive/refs/tags/v${FLATC_VERSION}.tar.gz" -o /tmp/flatbuffers.tar.gz \
        && tar -xzf /tmp/flatbuffers.tar.gz -C /tmp \
        && cmake -S "/tmp/flatbuffers-${FLATC_VERSION}" -B /tmp/flatbuffers-build \
            -DCMAKE_BUILD_TYPE=Release -DFLATBUFFERS_BUILD_TESTS=OFF \
        && cmake --build /tmp/flatbuffers-build --target flatc -j "$(nproc)" \
        && install -m 0755 /tmp/flatbuffers-build/flatc /usr/local/bin/flatc \
        && rm -rf /tmp/flatbuffers.tar.gz "/tmp/flatbuffers-${FLATC_VERSION}" /tmp/flatbuffers-build; \
       fi \
    && chmod +x /usr/local/bin/flatc \
    && flatc --version \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Install the pinned Rust toolchain from rust-toolchain.toml in its own cached
# layer (no-op once RUST_IMAGE ships the same version).
COPY rust-toolchain.toml ./
RUN rustup toolchain install --profile minimal --no-self-update \
    && rustc -vV && cargo -vV

COPY . .

# Build release binaries (and optionally the cluster benchmark binary) with --locked.
RUN mkdir -p /out \
    && cargo build --release --locked -p lake-stream -p stream-manager -p partition-manager \
        --bin stream-manager --bin extent-node --bin lsctl --bin broker --bin partition-manager \
    && cp /build/target/release/stream-manager /out/stream-manager \
    && cp /build/target/release/extent-node /out/extent-node \
    && cp /build/target/release/lsctl /out/lsctl \
    && cp /build/target/release/broker /out/broker \
    && cp /build/target/release/partition-manager /out/partition-manager \
    && if [ "${BUILD_BENCHMARK}" = "true" ]; then \
        cargo build --release --locked --bench pipeline_append_cluster \
        && bench_bin="$(find /build/target/release -type f -executable -name 'pipeline_append_cluster-*' ! -name '*.d' | head -n 1)" \
        && test -n "${bench_bin}" \
        && cp "${bench_bin}" /out/pipeline_append_cluster; \
       fi

# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM ${RUNTIME_IMAGE}

# netcat-openbsd provides `nc` (init container probes) and `curl` supports
# dynamic Kubernetes Node topology discovery (`CARBON-010`).
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl libssl3 netcat-openbsd \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 --system lakestream \
    && useradd --uid 10001 --gid 10001 --system --create-home --shell /bin/bash lakestream

WORKDIR /app

COPY --from=builder --chown=10001:10001 /out/ /app/

USER 10001:10001

# Default entrypoint — overridden per container in Helm templates.
ENTRYPOINT ["/bin/bash"]
