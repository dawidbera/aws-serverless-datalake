#!/usr/bin/env bash
set -euo pipefail

# Idempotent Glue Data Catalog table registration script for Raw JSON and Processed Parquet tiers.
# On real AWS or LocalStack Pro this registers tables directly via Glue APIs.
# On LocalStack Community (where Glue is Pro-only), it reports the limitation and validates the DDL JSON.

AWS_ENDPOINT_URL="${AWS_ENDPOINT_URL:-http://localhost:4566}"
AWS_REGION="${AWS_REGION:-us-east-1}"
GLUE_DATABASE="${GLUE_DATABASE:-audit_analytics_db}"
S3_RAW_BUCKET="${S3_RAW_BUCKET:-audit-datalake-dev-data-lake-raw}"
S3_PROCESSED_BUCKET="${S3_PROCESSED_BUCKET:-audit-datalake-dev-data-lake-processed}"
USE_LOCALSTACK="${USE_LOCALSTACK:-true}"

aws_cmd() {
  if [[ "${USE_LOCALSTACK}" == "true" ]]; then
    aws --endpoint-url="${AWS_ENDPOINT_URL}" --region "${AWS_REGION}" "$@"
  else
    aws --region "${AWS_REGION}" "$@"
  fi
}

build_raw_table_json() {
  cat <<JSON
{
  "Name": "raw_audit_logs",
  "Description": "Partitioned raw NDJSON audit events ingested by Spring Boot",
  "TableType": "EXTERNAL_TABLE",
  "Parameters": {
    "classification": "json",
    "EXTERNAL": "TRUE"
  },
  "PartitionKeys": [
    {"Name": "year", "Type": "string"},
    {"Name": "month", "Type": "string"},
    {"Name": "day", "Type": "string"}
  ],
  "StorageDescriptor": {
    "Location": "s3://${S3_RAW_BUCKET}/audit-logs/",
    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
    "SerdeInfo": {
      "SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe",
      "Parameters": {"ignore.malformed.json": "true"}
    },
    "Columns": [
      {"Name": "event_id", "Type": "string"},
      {"Name": "timestamp", "Type": "string"},
      {"Name": "user_id", "Type": "string"},
      {"Name": "action", "Type": "string"},
      {"Name": "resource", "Type": "string"},
      {"Name": "status", "Type": "string"},
      {"Name": "schema_version", "Type": "string"},
      {"Name": "correlation_id", "Type": "string"},
      {"Name": "source_ip", "Type": "string"},
      {"Name": "duration_ms", "Type": "bigint"},
      {"Name": "metadata", "Type": "map<string,string>"}
    ]
  }
}
JSON
}

build_processed_table_json() {
  cat <<JSON
{
  "Name": "processed_audit_logs",
  "Description": "Partitioned SNAPPY-compressed Apache Parquet audit events",
  "TableType": "EXTERNAL_TABLE",
  "Parameters": {
    "classification": "parquet",
    "parquet.compression": "SNAPPY",
    "EXTERNAL": "TRUE"
  },
  "PartitionKeys": [
    {"Name": "year", "Type": "string"},
    {"Name": "month", "Type": "string"},
    {"Name": "day", "Type": "string"}
  ],
  "StorageDescriptor": {
    "Location": "s3://${S3_PROCESSED_BUCKET}/audit-logs/",
    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
    "SerdeInfo": {
      "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
      "Parameters": {"serialization.format": "1"}
    },
    "Columns": [
      {"Name": "event_id", "Type": "string"},
      {"Name": "timestamp", "Type": "string"},
      {"Name": "user_id", "Type": "string"},
      {"Name": "action", "Type": "string"},
      {"Name": "resource", "Type": "string"},
      {"Name": "status", "Type": "string"},
      {"Name": "schema_version", "Type": "string"},
      {"Name": "correlation_id", "Type": "string"},
      {"Name": "source_ip", "Type": "string"},
      {"Name": "duration_ms", "Type": "bigint"},
      {"Name": "metadata", "Type": "map<string,string>"}
    ]
  }
}
JSON
}

register_table() {
  local table_name="$1"
  local table_json="$2"
  if aws_cmd glue get-table --database-name "${GLUE_DATABASE}" --name "${table_name}" >/dev/null 2>&1; then
    aws_cmd glue update-table --database-name "${GLUE_DATABASE}" --table-input "${table_json}" >/dev/null
    echo "[glue] Updated table ${GLUE_DATABASE}.${table_name}"
  else
    aws_cmd glue create-table --database-name "${GLUE_DATABASE}" --table-input "${table_json}" >/dev/null
    echo "[glue] Created table ${GLUE_DATABASE}.${table_name}"
  fi
}

main() {
  local raw_json processed_json
  raw_json="$(build_raw_table_json)"
  processed_json="$(build_processed_table_json)"

  # Validate JSON structure locally regardless of Glue API availability
  python3 -c "import json,sys; json.loads(sys.argv[1]); json.loads(sys.argv[2])" "${raw_json}" "${processed_json}"

  local probe_err=""
  if ! probe_err="$(aws_cmd glue get-databases 2>&1)"; then
    if echo "${probe_err}" | grep -qiE "pro feature|not yet implemented|InternalFailure"; then
      echo "[glue] LocalStack Community detected: Glue API is Pro-only. Validated Glue table definitions locally (raw_audit_logs, processed_audit_logs)."
      return 0
    fi
    echo "[glue] Unexpected error probing Glue API: ${probe_err}" >&2
    return 1
  fi

  if ! aws_cmd glue get-database --name "${GLUE_DATABASE}" >/dev/null 2>&1; then
    aws_cmd glue create-database --database-input "{\"Name\":\"${GLUE_DATABASE}\",\"Description\":\"Audit Data Lake catalog\"}" >/dev/null
    echo "[glue] Created database ${GLUE_DATABASE}"
  fi

  register_table "raw_audit_logs" "${raw_json}"
  register_table "processed_audit_logs" "${processed_json}"

  aws_cmd glue get-tables --database-name "${GLUE_DATABASE}" --query 'TableList[].{Name:Name,Columns:length(StorageDescriptor.Columns)}' --output table
}

main "$@"
