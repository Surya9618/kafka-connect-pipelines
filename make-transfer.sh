#!/usr/bin/env bash
# Bundle the repo (all branches + history) and build an x86_64 transfer image.
# Usage: ./make-transfer.sh <image:tag>    e.g. docker.io/surya0233/kafka-connect-pipelines:1.0
set -euo pipefail
IMAGE="${1:?usage: $0 <image:tag>}"
cd "$(dirname "$0")"

ENGINE=$(command -v podman || command -v docker) || { echo "need podman or docker"; exit 1; }

if [ -n "$(git status --porcelain)" ]; then
  echo "WARNING: uncommitted changes are NOT included in the bundle:"; git status --short
fi

rm -f kafka-connect-pipelines.bundle
git bundle create kafka-connect-pipelines.bundle --all
git bundle verify kafka-connect-pipelines.bundle >/dev/null
echo "Bundle OK: $(du -h kafka-connect-pipelines.bundle | cut -f1), HEAD $(git rev-parse --short HEAD)"

# linux/amd64: the RHEL server is x86_64 (this machine may be ARM). No RUN steps,
# so no emulation is needed.
"$ENGINE" build --platform linux/amd64 -t "$IMAGE" .

echo
echo "Built $IMAGE. Next:"
echo "  $(basename "$ENGINE") push $IMAGE"
