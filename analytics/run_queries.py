#!/usr/bin/env python3
"""Athena SQL analytics runner with dry-run validation and local execution modes.

Supports:
1. Live AWS Athena execution against the Terraform-provisioned workgroup and Glue database.
2. --dry-run validation of SQL query files without calling AWS APIs.
3. --local-duckdb local execution against Hive-partitioned JSON/Parquet data (uses DuckDB
   when installed, with an automatic SQLite stdlib analytical fallback for offline testing).
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from typing import Any, Iterable

try:
    import boto3
except ImportError:  # pragma: no cover - handled gracefully when running stdlib-only
    boto3 = None


DEFAULT_QUERIES_DIR = Path(__file__).resolve().parent / "queries"
PARTITION_PATTERN = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})")
ALLOWED_SQL_PREFIXES = ("SELECT", "WITH", "MSCK", "SHOW", "CREATE", "DESCRIBE")


@dataclass(frozen=True)
class QueryFile:
    """Loaded SQL query file with stripped comment lines and individual statements."""

    name: str
    path: Path
    sql: str
    statements: tuple[str, ...]


def split_sql_statements(sql_text: str) -> tuple[str, ...]:
    """Split a SQL script into non-empty statements, stripping line comments."""
    cleaned_lines = [
        line for line in sql_text.splitlines() if not line.strip().startswith("--")
    ]
    joined = "\n".join(cleaned_lines)
    return tuple(stmt.strip() for stmt in joined.split(";") if stmt.strip())


def load_queries(queries_dir: Path, selected: list[str] | None = None) -> list[QueryFile]:
    """Load and validate SQL query files ordered by filename."""
    if not queries_dir.is_dir():
        raise FileNotFoundError(f"Queries directory not found: {queries_dir}")

    files = sorted(queries_dir.glob("*.sql"))
    if selected:
        wanted = set(selected)
        files = [f for f in files if f.name in wanted or f.stem in wanted]

    if not files:
        raise ValueError(f"No matching .sql query files found in {queries_dir}")

    loaded: list[QueryFile] = []
    for path in files:
        raw_sql = path.read_text(encoding="utf-8")
        statements = split_sql_statements(raw_sql)
        if not statements:
            raise ValueError(f"SQL file contains no executable statements: {path}")
        for stmt in statements:
            first_word = stmt.split(None, 1)[0].upper()
            if first_word not in ALLOWED_SQL_PREFIXES:
                raise ValueError(
                    f"Unsupported SQL statement prefix '{first_word}' in {path.name}"
                )
        loaded.append(QueryFile(name=path.name, path=path, sql=raw_sql, statements=statements))
    return loaded


class AthenaQueryRunner:
    """Executes SQL statements via AWS Athena and polls until completion."""

    def __init__(
        self,
        athena_client: Any,
        database: str,
        workgroup: str,
        output_location: str,
        poll_interval_seconds: float = 1.0,
        max_polls: int = 120,
    ) -> None:
        self.athena = athena_client
        self.database = database
        self.workgroup = workgroup
        self.output_location = output_location
        self.poll_interval_seconds = poll_interval_seconds
        self.max_polls = max_polls

    def execute_statement(self, sql: str) -> list[dict[str, str | None]]:
        """Start an Athena query execution, poll to completion, and return parsed rows."""
        start_resp = self.athena.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": self.database},
            WorkGroup=self.workgroup,
            ResultConfiguration={"OutputLocation": self.output_location},
        )
        execution_id = start_resp["QueryExecutionId"]

        state = "QUEUED"
        for _ in range(self.max_polls):
            status_resp = self.athena.get_query_execution(QueryExecutionId=execution_id)
            status = status_resp["QueryExecution"]["Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                break
            if state in {"FAILED", "CANCELLED"}:
                reason = status.get("StateChangeReason", "Unknown Athena error")
                raise RuntimeError(
                    f"Athena query {execution_id} ended in state {state}: {reason}"
                )
            time.sleep(self.poll_interval_seconds)
        else:
            raise TimeoutError(
                f"Athena query {execution_id} timed out in state {state}"
            )

        return self._fetch_results(execution_id)

    def _fetch_results(self, execution_id: str) -> list[dict[str, str | None]]:
        rows: list[dict[str, str | None]] = []
        headers: list[str] | None = None
        next_token: str | None = None

        while True:
            kwargs: dict[str, Any] = {"QueryExecutionId": execution_id}
            if next_token:
                kwargs["NextToken"] = next_token
            page = self.athena.get_query_results(**kwargs)
            result_rows = page.get("ResultSet", {}).get("Rows", [])

            for idx, row in enumerate(result_rows):
                values = [col.get("VarCharValue") for col in row.get("Data", [])]
                if headers is None and idx == 0:
                    headers = [val or f"col_{i}" for i, val in enumerate(values)]
                    continue
                if headers is not None:
                    rows.append(dict(zip(headers, values)))

            next_token = page.get("NextToken")
            if not next_token:
                break
        return rows


def load_local_ndjson_records(data_dir: Path) -> list[dict[str, Any]]:
    """Recursively read NDJSON audit records from local Hive-partitioned directories."""
    records: list[dict[str, Any]] = []
    if not data_dir.exists():
        return records

    for json_file in sorted(data_dir.rglob("*.json")):
        match = PARTITION_PATTERN.search(json_file.as_posix())
        year, month, day = match.groups() if match else ("1970", "01", "01")
        for line in json_file.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            item = json.loads(stripped)
            if not match and item.get("timestamp"):
                ts_prefix = str(item["timestamp"])[:10].split("-")
                if len(ts_prefix) == 3:
                    year, month, day = ts_prefix
            item["_year"] = year
            item["_month"] = month
            item["_day"] = day
            records.append(item)
    return records


def download_s3_prefix_to_dir(
    s3_client: Any, bucket: str, prefix: str, target_dir: Path
) -> int:
    """Download matching objects from S3 (e.g. LocalStack) into a local directory."""
    paginator = s3_client.get_paginator("list_objects_v2")
    downloaded = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not (key.endswith(".json") or key.endswith(".parquet")):
                continue
            dest = target_dir / key
            dest.parent.mkdir(parents=True, exist_ok=True)
            s3_client.download_file(bucket, key, str(dest))
            downloaded += 1
    return downloaded


class LocalAnalyticsEngine:
    """Runs local analytical queries over NDJSON/Parquet data via DuckDB or SQLite fallback."""

    def __init__(self, data_dir: Path, reference_now: datetime | None = None) -> None:
        self.data_dir = data_dir
        self.reference_now = reference_now or datetime.now(timezone.utc)
        self.has_duckdb = importlib.util.find_spec("duckdb") is not None

    def run_all(self, queries: list[QueryFile]) -> dict[str, list[dict[str, Any]]]:
        """Execute each query file locally and return results keyed by query filename."""
        parquet_files = list(self.data_dir.rglob("*.parquet"))
        if self.has_duckdb and parquet_files:
            return self._run_with_duckdb(queries)
        return self._run_with_sqlite(queries)

    def _run_with_duckdb(
        self, queries: list[QueryFile]
    ) -> dict[str, list[dict[str, Any]]]:  # pragma: no cover - optional dependency path
        import duckdb

        conn = duckdb.connect(database=":memory:")
        parquet_glob = str(self.data_dir / "**" / "*.parquet")
        conn.execute(
            f"CREATE VIEW processed_audit_logs AS SELECT * FROM read_parquet('{parquet_glob}', hive_partitioning=true)"
        )
        json_files = list(self.data_dir.rglob("*.json"))
        if json_files:
            json_glob = str(self.data_dir / "**" / "*.json")
            conn.execute(
                f"CREATE VIEW raw_audit_logs AS SELECT * FROM read_json_auto('{json_glob}', hive_partitioning=true)"
            )
        else:
            conn.execute("CREATE VIEW raw_audit_logs AS SELECT * FROM processed_audit_logs")

        results: dict[str, list[dict[str, Any]]] = {}
        for qf in queries:
            last_rows: list[dict[str, Any]] = []
            for stmt in qf.statements:
                if stmt.upper().startswith("MSCK"):
                    continue
                adapted = (
                    stmt.replace("from_iso8601_timestamp(timestamp)", "CAST(timestamp AS TIMESTAMPTZ)")
                    .replace("current_timestamp - INTERVAL '24' HOUR", "NOW() - INTERVAL '24 hours'")
                    .replace("element_at(metadata, 'region')", "metadata['region']")
                    .replace("element_at(metadata, 'error_code')", "metadata['error_code']")
                )
                cursor = conn.execute(adapted)
                cols = [desc[0] for desc in cursor.description]
                last_rows = [dict(zip(cols, row)) for row in cursor.fetchall()]
            results[qf.name] = last_rows
        return results

    def _run_with_sqlite(self, queries: list[QueryFile]) -> dict[str, list[dict[str, Any]]]:
        records = load_local_ndjson_records(self.data_dir)
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.execute(
            """
            CREATE TABLE audit_events (
                event_id TEXT,
                timestamp TEXT,
                user_id TEXT,
                action TEXT,
                resource TEXT,
                status TEXT,
                schema_version TEXT,
                correlation_id TEXT,
                source_ip TEXT,
                duration_ms INTEGER,
                region TEXT,
                error_code TEXT,
                year TEXT,
                month TEXT,
                day TEXT
            )
            """
        )

        for rec in records:
            meta = rec.get("metadata") or {}
            conn.execute(
                """
                INSERT INTO audit_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec.get("event_id"),
                    rec.get("timestamp"),
                    rec.get("user_id"),
                    rec.get("action"),
                    rec.get("resource"),
                    rec.get("status"),
                    rec.get("schema_version") or "1.0",
                    rec.get("correlation_id"),
                    rec.get("source_ip"),
                    rec.get("duration_ms"),
                    meta.get("region"),
                    meta.get("error_code"),
                    rec.get("_year"),
                    rec.get("_month"),
                    rec.get("_day"),
                ),
            )

        cutoff_iso = (self.reference_now - timedelta(hours=24)).isoformat()
        results: dict[str, list[dict[str, Any]]] = {}

        local_sql_map = {
            "01_most_active_users_24h.sql": (
                """
                SELECT
                    user_id,
                    COUNT(*) AS total_events,
                    COUNT(DISTINCT action) AS distinct_actions,
                    SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) AS failed_events,
                    MAX(timestamp) AS last_seen_utc
                FROM audit_events
                WHERE timestamp >= ?
                GROUP BY user_id
                ORDER BY total_events DESC, distinct_actions DESC
                LIMIT 20
                """,
                (cutoff_iso,),
            ),
            "02_event_volume_and_errors_by_action.sql": (
                """
                SELECT
                    year,
                    month,
                    day,
                    action,
                    COUNT(*) AS event_count,
                    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS success_count,
                    SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) AS failure_count,
                    ROUND(100.0 * SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) / COUNT(*), 2) AS error_rate_pct
                FROM audit_events
                GROUP BY year, month, day, action
                ORDER BY year DESC, month DESC, day DESC, event_count DESC
                """,
                (),
            ),
            "03_schema_evolution_metadata_insights.sql": (
                """
                SELECT
                    COALESCE(schema_version, '1.0') AS schema_version,
                    COUNT(*) AS event_count,
                    COUNT(correlation_id) AS events_with_correlation_id,
                    ROUND(AVG(CAST(duration_ms AS REAL)), 2) AS avg_duration_ms,
                    COUNT(DISTINCT region) AS distinct_regions,
                    SUM(CASE WHEN error_code IS NOT NULL THEN 1 ELSE 0 END) AS events_with_error_code
                FROM audit_events
                GROUP BY COALESCE(schema_version, '1.0')
                ORDER BY schema_version ASC
                """,
                (),
            ),
            "04_msck_repair_and_partition_audit.sql": (
                """
                SELECT
                    'raw_json' AS storage_tier,
                    year,
                    month,
                    day,
                    COUNT(*) AS record_count
                FROM audit_events
                GROUP BY year, month, day
                ORDER BY year DESC, month DESC, day DESC
                """,
                (),
            ),
        }

        for qf in queries:
            if qf.name in local_sql_map:
                sql, params = local_sql_map[qf.name]
                rows = [dict(row) for row in conn.execute(sql, params).fetchall()]
            else:
                # Execute generic single-statement fallback for custom queries
                rows = [
                    dict(row)
                    for row in conn.execute(
                        qf.statements[-1].replace("processed_audit_logs", "audit_events")
                    ).fetchall()
                ]
            results[qf.name] = rows

        conn.close()
        return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute or validate Athena Data Lake analytics SQL queries."
    )
    parser.add_argument(
        "--queries-dir",
        type=Path,
        default=DEFAULT_QUERIES_DIR,
        help="Directory containing ordered .sql files.",
    )
    parser.add_argument(
        "--query",
        action="append",
        dest="selected_queries",
        help="Optional query filename/stem filter (repeatable).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate SQL files and print execution plan without calling AWS.",
    )
    parser.add_argument(
        "--local-duckdb",
        action="store_true",
        help="Run analytical queries locally against S3/local JSON and Parquet datasets.",
    )
    parser.add_argument(
        "--sample-dir",
        type=Path,
        help="Local directory containing Hive-partitioned JSON/Parquet files (skips S3 download).",
    )
    parser.add_argument(
        "--database",
        default=os.getenv("GLUE_DATABASE", "audit_analytics_db"),
        help="Glue Catalog database name.",
    )
    parser.add_argument(
        "--workgroup",
        default=os.getenv("ATHENA_WORKGROUP", "audit-datalake-dev-workgroup"),
        help="Athena workgroup name.",
    )
    parser.add_argument(
        "--output-location",
        default=f"s3://{os.getenv('S3_ANALYTICAL_BUCKET', 'audit-datalake-dev-data-lake-analytical')}/query-results/",
        help="S3 output URI for Athena query results.",
    )
    return parser


def main(argv: Iterable[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    queries = load_queries(args.queries_dir, args.selected_queries)

    if args.dry_run:
        summary = {
            "mode": "dry-run",
            "database": args.database,
            "workgroup": args.workgroup,
            "outputLocation": args.output_location,
            "queries": [
                {"name": q.name, "statementCount": len(q.statements)} for q in queries
            ],
        }
        print(json.dumps(summary, indent=2))
        return 0

    if args.local_duckdb:
        if args.sample_dir is not None:
            data_dir = args.sample_dir
        else:
            if boto3 is None:
                raise RuntimeError("boto3 is required to fetch objects from S3/LocalStack")
            endpoint_url = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
            region = os.getenv("AWS_REGION", "us-east-1")
            s3 = boto3.client("s3", endpoint_url=endpoint_url or None, region_name=region)
            raw_bucket = os.getenv("S3_RAW_BUCKET", "audit-datalake-dev-data-lake-raw")
            data_dir = Path("/tmp/datalake-local-analytics")
            download_s3_prefix_to_dir(s3, raw_bucket, "audit-logs/", data_dir)

        engine = LocalAnalyticsEngine(data_dir=data_dir)
        results = engine.run_all(queries)
        print(json.dumps({"mode": "local", "results": results}, indent=2, default=str))
        return 0

    if boto3 is None:
        raise RuntimeError("boto3 is required for live AWS Athena execution")

    endpoint_url = os.getenv("AWS_ENDPOINT_URL") or None
    region = os.getenv("AWS_REGION", "us-east-1")
    athena_client = boto3.client("athena", endpoint_url=endpoint_url, region_name=region)
    runner = AthenaQueryRunner(
        athena_client=athena_client,
        database=args.database,
        workgroup=args.workgroup,
        output_location=args.output_location,
    )

    all_results: dict[str, list[dict[str, str | None]]] = {}
    for qf in queries:
        rows: list[dict[str, str | None]] = []
        for stmt in qf.statements:
            rows = runner.execute_statement(stmt)
        all_results[qf.name] = rows

    print(json.dumps({"mode": "athena", "results": all_results}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
