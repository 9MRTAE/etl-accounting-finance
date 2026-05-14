#!/bin/bash
set -e
IMAGE_NAME="<YOUR_REGISTRY>/<YOUR_PROJECT>/etl/etl-accounting-finance  # [SCRUBBED]"
TAG="${CI_COMMIT_BRANCH:-develop}"
IMAGE_TAG="${IMAGE_NAME}:${TAG}"

echo "Registering deployments from: ${IMAGE_TAG}"
docker run --rm \
  -e CI_COMMIT_BRANCH="${CI_COMMIT_BRANCH:-develop}" \
  -e IMAGE_TAG="${IMAGE_TAG}" \
  -e PREFECT_API_URL="${PREFECT_API_URL}" \
  -e JOB_YEAR="${JOB_YEAR:-None}" \
  -e JOB_MONTH="${JOB_MONTH:-None}" \
  -e JOB_DAY="${JOB_DAY:-None}" \
  -e JOB_FULL_DATA="${JOB_FULL_DATA:-0}" \
  "${IMAGE_TAG}" python deploy.py
echo "Done"
