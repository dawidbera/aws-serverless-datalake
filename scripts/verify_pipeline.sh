#!/usr/bin/env bash
set -euo pipefail

# End-to-end smoke verification for Ingestion (Spring Boot -> S3 Raw) and Glue Schema Discovery.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

export AWS_ENDPOINT_URL="${AWS_ENDPOINT_URL:-http://localhost:4566}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export S3_RAW_BUCKET="${S3_RAW_BUCKET:-audit-datalake-dev-data-lake-raw}"
export GLUE_DATABASE="${GLUE_DATABASE:-audit_analytics_db}"
export GLUE_CRAWLER_NAME="${GLUE_CRAWLER_NAME:-audit-datalake-dev-raw-crawler}"
export SERVER_PORT="${SERVER_PORT:-8085}"

APP_PID=""
cleanup() {
  if [[ -n "${APP_PID}" ]] && kill -0 "${APP_PID}" 2>/dev/null; then
    kill "${APP_PID}" 2>/dev/null || true
    wait "${APP_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

echo "[1/5] Ensuring LocalStack is running and healthy..."
docker compose -f "${PROJECT_DIR}/docker-compose.yml" up -d --wait
curl -sf "${AWS_ENDPOINT_URL}/_localstack/health" >/dev/null

echo "[2/5] Ensuring Terraform base infrastructure is applied..."
terraform -chdir="${PROJECT_DIR}/infra" apply -auto-approve -var-file=terraform.tfvars.example >/dev/null

echo "[3/5] Building and starting Spring Boot Audit Logger on port ${SERVER_PORT}..."
JAR_PATH="$(find "${PROJECT_DIR}/backend/target" -maxdepth 1 -name 'audit-logger-*.jar' ! -name '*.original' 2>/dev/null | head -n 1 || true)"
if [[ -z "${JAR_PATH}" ]]; then
  mvn -f "${PROJECT_DIR}/backend/pom.xml" package -DskipTests -q
  JAR_PATH="$(find "${PROJECT_DIR}/backend/target" -maxdepth 1 -name 'audit-logger-*.jar' ! -name '*.original' | head -n 1)"
fi

java -jar "${JAR_PATH}" >"${PROJECT_DIR}/backend-smoke.log" 2>&1 &
APP_PID=$!

for _ in $(seq 1 30); do
  if curl -sf "http://localhost:${SERVER_PORT}/api/v1/health" | grep -q '"s3Reachable":true'; then
    break
  fi
  sleep 1
done

curl -sf "http://localhost:${SERVER_PORT}/api/v1/health" | python3 -c "import json,sys; d=json.load(sys.stdin); assert d['status']=='UP' and d['s3Reachable'] is True, d"
echo "[3/5] Backend health check UP (S3 reachable)."

echo "[4/5] Ingesting baseline v1.0, evolved v2.0, and synthetic audit events..."
curl -sf -X POST "http://localhost:${SERVER_PORT}/api/v1/audit-logs" \
  -H "Content-Type: application/json" \
  -d '{"userId":"alice","action":"LOGIN","resource":"/api/auth","status":"SUCCESS","schemaVersion":"1.0","metadata":{"client":"cli"}}' >/dev/null

curl -sf -X POST "http://localhost:${SERVER_PORT}/api/v1/audit-logs/batch" \
  -H "Content-Type: application/json" \
  -d '[{"userId":"bob","action":"EXPORT_DATA","resource":"/api/reports/q4","status":"SUCCESS","schemaVersion":"2.0","correlationId":"corr-smoke-1","sourceIp":"10.0.2.15","durationMs":92,"metadata":{"format":"parquet"}}]' >/dev/null

GEN_RESP="$(curl -sf -X POST "http://localhost:${SERVER_PORT}/api/v1/audit-logs/generate?count=20")"
echo "[4/5] Synthetic generation response: ${GEN_RESP}"

echo "[5/5] Verifying Hive-partitioned NDJSON files in S3 and Glue Data Catalog..."
S3_KEYS="$(aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" s3api list-objects-v2 \
  --bucket "${S3_RAW_BUCKET}" --prefix "audit-logs/" --query 'Contents[].Key' --output text)"

if [[ -z "${S3_KEYS}" || "${S3_KEYS}" == "None" ]]; then
  echo "ERROR: No audit-logs objects found in s3://${S3_RAW_BUCKET}/audit-logs/" >&2
  exit 1
fi

echo "${S3_KEYS}" | tr '\t' '\n' | grep -E 'audit-logs/year=[0-9]{4}/month=[0-9]{2}/day=[0-9]{2}/audit-.*\.json$' >/dev/null
SAMPLE_KEY="$(echo "${S3_KEYS}" | tr '\t' '\n' | grep '\.json$' | head -n 1)"
SAMPLE_TMP="$(mktemp)"
trap 'rm -f "${SAMPLE_TMP}"; cleanup' EXIT

aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" s3 cp "s3://${S3_RAW_BUCKET}/${SAMPLE_KEY}" "${SAMPLE_TMP}" >/dev/null
python3 - "${SAMPLE_TMP}" <<'PY'
import json, sys
path = sys.argv[1]
with open(path, encoding="utf-8") as fh:
    lines = [line.strip() for line in fh if line.strip()]
assert len(lines) >= 1, "Expected at least 1 NDJSON line"
required = {"event_id", "timestamp", "user_id", "action", "resource", "status", "schema_version"}
for line in lines:
    rec = json.loads(line)
    missing = required - set(rec.keys())
    assert not missing, f"Missing required fields {missing} in {rec}"
print(f"Verified {len(lines)} valid NDJSON audit record(s) in {path}")
PY

# Attempt Glue Crawler if supported; otherwise document LocalStack Community behavior and run fallback script
if aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" glue get-crawler --name "${GLUE_CRAWLER_NAME}" >/dev/null 2>&1; then
  aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" glue start-crawler --name "${GLUE_CRAWLER_NAME}" || true
  sleep 3
  if ! aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" glue get-tables --database-name "${GLUE_DATABASE}" --query 'TableList[0].Name' --output text 2>/dev/null | grep -qv "None"; then
    bash "${SCRIPT_DIR}/register_glue_tables.sh"
  fi
  aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" glue get-tables --database-name "${GLUE_DATABASE}"
else
  bash "${SCRIPT_DIR}/register_glue_tables.sh"
fi

rm -f "${PROJECT_DIR}/backend-smoke.log"
echo "Pipeline smoke verification completed successfully."
