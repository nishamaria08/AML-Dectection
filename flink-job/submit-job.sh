#!/bin/bash
# Submits the AML Flink job to a running Flink cluster via the REST API.
# This script runs inside the flink-job Docker container after the JAR
# has been built, and waits for the JobManager to be healthy before
# attempting submission.

set -euo pipefail

JOBMANAGER_HOST="${FLINK_JOBMANAGER_HOST:-jobmanager}"
JOBMANAGER_PORT="${FLINK_JOBMANAGER_PORT:-8081}"
JAR_PATH="/app/aml-flink-job.jar"
BASE_URL="http://${JOBMANAGER_HOST}:${JOBMANAGER_PORT}"

# ── Wait for JobManager ────────────────────────────────────────────────────
echo "[submit] Waiting for Flink JobManager at ${BASE_URL}..."
until curl -sf "${BASE_URL}/overview" > /dev/null 2>&1; do
    echo "[submit]   Not ready yet — retrying in 5s..."
    sleep 5
done
echo "[submit] JobManager is healthy."

# ── Upload JAR ─────────────────────────────────────────────────────────────
echo "[submit] Uploading ${JAR_PATH}..."
UPLOAD_RESPONSE=$(curl -sf -X POST \
    "${BASE_URL}/jars/upload" \
    -H "Expect:" \
    -F "jarfile=@${JAR_PATH}")

echo "[submit] Upload response: ${UPLOAD_RESPONSE}"

# Extract the JAR filename from the upload response JSON.
# Response format: {"filename":"/tmp/flink-web-upload/<uuid>_aml-flink-job.jar","status":"success"}
JAR_ID=$(echo "${UPLOAD_RESPONSE}" | \
    python3 -c "import sys, json; print(json.load(sys.stdin)['filename'].split('/')[-1])")

if [ -z "${JAR_ID}" ]; then
    echo "[submit] ERROR: Could not extract JAR ID from upload response."
    exit 1
fi
echo "[submit] JAR ID: ${JAR_ID}"

# ── Submit job ─────────────────────────────────────────────────────────────
echo "[submit] Submitting Flink job..."
RUN_RESPONSE=$(curl -sf -X POST \
    "${BASE_URL}/jars/${JAR_ID}/run" \
    -H "Content-Type: application/json" \
    -d "{
        \"entryClass\": \"com.aml.flink.AmlFlinkJob\",
        \"parallelism\": 1,
        \"programArgsList\": []
    }")

echo "[submit] Job submission response: ${RUN_RESPONSE}"
echo "[submit] AML detection job is running."
