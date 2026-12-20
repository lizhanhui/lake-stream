#!/bin/bash
set -euo pipefail

# Publish the runtime image to GHCR. Pass an explicit tag, or default to Chart.appVersion.
IMAGE_REPOSITORY="${IMAGE_REPOSITORY:-ghcr.io/lizhanhui/lake-stream}"
IMAGE_TAG="${1:-${IMAGE_TAG:-}}"

if [ -z "${IMAGE_TAG}" ]; then
  IMAGE_TAG="$(awk -F': ' '/^appVersion:/ { gsub(/"/, "", $2); print $2; exit }' deploy/helm/lake-stream/Chart.yaml)"
fi

if [ -z "${IMAGE_TAG}" ] || [ "${IMAGE_TAG}" = "latest" ]; then
  echo "usage: $0 <image-tag>" >&2
  echo "refusing to publish mutable latest; pass an explicit tag such as 0.26.0" >&2
  exit 1
fi

docker buildx build \
  --platform linux/amd64,linux/arm64 \
  -f deploy/Dockerfile \
  --build-arg BUILD_BENCHMARK=true \
  -t "${IMAGE_REPOSITORY}:${IMAGE_TAG}" \
  --push \
  .
