#!/bin/bash
set -e
IMAGE_NAME="<YOUR_REGISTRY>/<YOUR_PROJECT>/etl/etl-accounting-finance  # [SCRUBBED]"
TAG="${CI_COMMIT_BRANCH:-develop}"
IMAGE_TAG="${IMAGE_NAME}:${TAG}"

echo "Building: ${IMAGE_TAG}"
docker build -t "${IMAGE_TAG}" .
docker push "${IMAGE_TAG}"
echo "Done: ${IMAGE_TAG}"
