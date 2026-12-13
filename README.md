# Serverless Data Lake & Analytics

A multi-tier serverless Data Lake and analytics platform built with Terraform, AWS S3, AWS Glue Data Catalog & Crawlers, AWS Athena, Java Spring Boot, AWS Lambda (Java 21 + Avro/Parquet), and Python analytics tooling, with full LocalStack development support.

> [!NOTE]
> LocalStack Community Edition (`3.8.x`) natively emulates S3, IAM, Lambda, CloudWatch Logs, and STS. AWS Glue Data Catalog/Crawlers and AWS Athena require LocalStack Pro or a live AWS account. For full local testing, Terraform provides `enable_glue` and `enable_athena` toggles (`false` in `infra/terraform.tfvars.example`), `scripts/register_glue_tables.sh` validates Glue DDL locally, and `analytics/run_queries.py --local-duckdb` executes analytical queries offline over generated JSON/Parquet datasets.

## Demo

![Serverless Data Lake & Analytics Demo](docs/assets/demo.gif)

Regenerate the terminal demo from `project/`:

```bash
vhs docs/vhs/demo.tape
```

## Architecture

Data progresses across three isolated S3 storage tiers with lifecycle policies, server-side AES-256 encryption, versioning, and public access blocks:

1. **Raw Tier (`audit-datalake-dev-data-lake-raw`)**: Immutable landing zone receiving Hive-partitioned (`year=YYYY/month=MM/day=DD/`) newline-delimited JSON (NDJSON) audit events from the Spring Boot Audit Logger.
2. **Processed Tier (`audit-datalake-dev-data-lake-processed`)**: SNAPPY-compressed Apache Parquet files produced automatically by the `json-to-parquet` AWS Lambda function triggered on `s3:ObjectCreated:*` events.
3. **Analytical Tier (`audit-datalake-dev-data-lake-analytical`)**: Output bucket for AWS Athena workgroup query results and curated BI extracts.

```mermaid
flowchart LR
    Client["Client / Synthetic Generator"] -->|POST /api/v1/audit-logs| Boot["Spring Boot Audit Logger"]
    Boot -->|NDJSON Partitioned PutObject| S3Raw["S3 Raw Tier (JSON)"]
    S3Raw -->|s3:ObjectCreated:*.json| Lambda["Java 21 Lambda (Avro -> Parquet SNAPPY)"]
    Lambda -->|Parquet PutObject| S3Proc["S3 Processed Tier (Parquet)"]
    S3Raw -->|Scheduled Scan| Glue["AWS Glue Crawler & Data Catalog"]
    S3Proc -->|Scheduled Scan| Glue
    Glue -->|Table Metadata| Athena["AWS Athena Workgroup"]
    Runner["Python Analytics Runner"] -->|StartQueryExecution| Athena
    Athena -->|Query Results| S3Ana["S3 Analytical Tier"]
    Runner -.->|--local-duckdb Offline Mode| S3Raw
```

## Runtime Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant C as Caller / Smoke Script
    participant API as Spring Boot Audit Logger
    participant Raw as S3 Raw Bucket
    participant Lmb as Java Lambda ETL
    participant Proc as S3 Processed Bucket
    participant Glue as Glue Crawler / Catalog
    participant Ath as Athena / Local Engine

    C->>API: POST /api/v1/audit-logs/generate?count=20
    API->>API: Normalize v1.0 & v2.0 events, group by UTC date
    API->>Raw: PutObject audit-logs/year=YYYY/month=MM/day=DD/*.json
    API-->>C: 201 Created (bucket, keys, eventCount)
    Raw-->>Lmb: S3 ObjectCreated notification (.json)
    Lmb->>Raw: GetObject NDJSON stream
    Lmb->>Lmb: Map to Avro GenericRecord & write SNAPPY Parquet
    Lmb->>Proc: PutObject audit-logs/year=YYYY/month=MM/day=DD/*.parquet
    Glue->>Raw: Crawl raw JSON schema & partitions
    Glue->>Proc: Crawl processed Parquet schema & partitions
    C->>Ath: Run analytics/queries/*.sql
    Ath-->>C: Aggregated user activity, error rates, schema insights
```

## Data Model & Glue Catalog Schema

```mermaid
erDiagram
    GLUE_DATABASE ||--o{ RAW_AUDIT_LOGS : contains
    GLUE_DATABASE ||--o{ PROCESSED_AUDIT_LOGS : contains

    GLUE_DATABASE {
        string name "audit_analytics_db"
    }

    RAW_AUDIT_LOGS {
        string event_id
        string timestamp
        string user_id
        string action
        string resource
        string status
        string schema_version "1.0 or 2.0"
        string correlation_id "nullable v2.0+"
        string source_ip "nullable v2.0+"
        bigint duration_ms "nullable v2.0+"
        map metadata "map<string,string>"
        string year "partition key"
        string month "partition key"
        string day "partition key"
    }

    PROCESSED_AUDIT_LOGS {
        string event_id
        string timestamp
        string user_id
        string action
        string resource
        string status
        string schema_version "1.0 or 2.0"
        string correlation_id "nullable v2.0+"
        string source_ip "nullable v2.0+"
        bigint duration_ms "nullable v2.0+"
        map metadata "map<string,string>"
        string year "partition key"
        string month "partition key"
        string day "partition key"
    }
```

## Repository Layout

| Path | Purpose |
| :--- | :--- |
| `infra/` | Terraform IaC for S3 tiers, IAM roles, Glue Catalog/Crawlers, Athena Workgroup, and Lambda trigger |
| `backend/` | Spring Boot 3 (Java 21) REST service writing partitioned NDJSON events to S3 |
| `lambda/` | AWS Lambda (Java 21 + Avro + Parquet-Hadoop) converting raw NDJSON to SNAPPY Parquet |
| `analytics/` | Versioned Athena SQL queries, Python runner (`run_queries.py`), and `unittest` suite |
| `scripts/` | End-to-end smoke verification (`verify_pipeline.sh`) and Glue DDL registration (`register_glue_tables.sh`) |
| `docs/vhs/` | Reproducible VHS tape and rendered terminal demo GIF |

## REST API Contract (`backend/`)

Default local port is `8085` (configurable via `SERVER_PORT`). All `POST` endpoints accept both camelCase (`userId`, `schemaVersion`) and snake_case (`user_id`, `schema_version`) fields and write lowercase snake_case NDJSON to S3.

| Method | Path | Description | Success Status |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/audit-logs` | Ingest a single validated `AuditEvent` | `201 Created` |
| `POST` | `/api/v1/audit-logs/batch` | Ingest a non-empty JSON array of `AuditEvent` records | `201 Created` |
| `POST` | `/api/v1/audit-logs/generate?count=N` | Generate `N` (`1..5000`, default `25`) synthetic v1.0 & v2.0 events | `201 Created` |
| `GET` | `/api/v1/health` | Check service and S3 bucket reachability (`HeadBucket`) | `200 OK` / `503` |

Example request (`POST /api/v1/audit-logs`):

```json
{
  "userId": "alice",
  "action": "EXPORT_DATA",
  "resource": "/api/reports/q4",
  "status": "SUCCESS",
  "schemaVersion": "2.0",
  "correlationId": "corr-9821a",
  "sourceIp": "10.0.2.15",
  "durationMs": 142,
  "metadata": {
    "region": "us-east-1",
    "format": "parquet"
  }
}
```

Example response (`201 Created`):

```json
{
  "bucket": "audit-datalake-dev-data-lake-raw",
  "keys": [
    "audit-logs/year=2026/month=12/day=13/audit-20261213T135553Z-95a7626d.json"
  ],
  "eventCount": 1,
  "eventIds": [
    "b6cfc18a-c64f-4510-8316-9b0999c205d2"
  ]
}
```

Validation errors (`@NotBlank` / `@Min` / `@Max`) return HTTP `400 Bad Request` via Spring Boot's standard `ProblemDetail` / JSON error payload.

## Terraform Reference (`infra/`)

### Key Input Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `project_prefix` | `audit-datalake` | Resource naming prefix |
| `environment` | `dev` | Deployment environment |
| `aws_region` | `us-east-1` | Target AWS region |
| `use_localstack` | `true` | Enable LocalStack custom endpoints and S3 path-style access |
| `localstack_endpoint` | `http://localhost:4566` | LocalStack gateway URL |
| `enable_glue` | `true` | Provision Glue database, crawlers, and table (`false` in `terraform.tfvars.example` for LocalStack Community) |
| `enable_athena` | `true` | Provision Athena workgroup (`false` in `terraform.tfvars.example` for LocalStack Community) |
| `lambda_jar_path` | `../lambda/target/json-to-parquet-lambda-0.1.0.jar` | Shaded Lambda JAR path relative to `infra/` |

### Outputs

- `raw_bucket_name` / `raw_bucket_arn`
- `processed_bucket_name` / `processed_bucket_arn`
- `analytical_bucket_name` / `analytical_bucket_arn`
- `glue_role_arn` / `glue_database_name` / `glue_crawler_name` / `processed_crawler_name`
- `athena_workgroup_name` / `athena_output_location`
- `lambda_function_name`

## Athena SQL Analytics (`analytics/`)

Versioned SQL files under `analytics/queries/`:

1. `01_most_active_users_24h.sql`: Top active users in the last 24 hours by event count and distinct actions.
2. `02_event_volume_and_errors_by_action.sql`: Daily/action breakdown of volume, success vs. failure counts, and error rate percentage.
3. `03_schema_evolution_metadata_insights.sql`: Compares v1.0 baseline vs. v2.0 enriched events (`correlation_id`, `duration_ms`, `metadata` map extraction).
4. `04_msck_repair_and_partition_audit.sql`: Runs `MSCK REPAIR TABLE` for raw & processed tables and audits per-partition record counts.

Run queries locally or against AWS Athena:

```bash
# Validate SQL files without calling AWS
python3 analytics/run_queries.py --dry-run

# Execute analytical queries locally against LocalStack S3 data
AWS_ENDPOINT_URL=http://localhost:4566 python3 analytics/run_queries.py --local-duckdb

# Execute against live AWS Athena
python3 analytics/run_queries.py --database audit_analytics_db --workgroup audit-datalake-dev-workgroup
```

## Quick Start & Verification

```bash
# 1. Start LocalStack and provision base infrastructure
make up
make tf-init
make tf-apply

# 2. Run end-to-end ingestion and catalog verification
bash scripts/verify_pipeline.sh

# 3. Run all unit tests and linters (Terraform, Backend, Lambda, Python Analytics)
make test
```
