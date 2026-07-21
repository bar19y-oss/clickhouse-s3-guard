#!/usr/bin/env bash
# Build the ClickHouse S3 Guard image for linux/amd64 and export it as a .tar
# for air-gapped transfer. Run this on an internet-connected host.
#
# Usage: ./build.sh [version]
set -euo pipefail

VERSION="${1:-1.0.0}"
IMAGE="clickhouse-s3-guard:${VERSION}"
TAR="clickhouse-s3-guard-${VERSION}.tar"
PLATFORM="linux/amd64"   # OpenShift nodes are x86_64

cd "$(dirname "$0")"

echo ">> Building ${IMAGE} for ${PLATFORM}"
# --provenance=false keeps the output a single-arch image that `docker load`
# accepts cleanly on older daemons.
docker buildx build \
  --platform "${PLATFORM}" \
  --provenance=false \
  --tag "${IMAGE}" \
  --load \
  .

echo ">> Exporting to ${TAR}"
docker save "${IMAGE}" -o "${TAR}"

echo ">> Done."
echo "   Image:   ${IMAGE}"
echo "   Archive: ${TAR} ($(du -h "${TAR}" | cut -f1))"
echo
echo "Air-gapped install:"
echo "  docker load -i ${TAR}"
echo "  docker tag ${IMAGE} <artifactory>/<repo>/${IMAGE}"
echo "  docker push <artifactory>/<repo>/${IMAGE}"
