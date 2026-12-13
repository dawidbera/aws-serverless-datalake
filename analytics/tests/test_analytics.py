from datetime import datetime, timezone
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

ANALYTICS_DIR = Path(__file__).resolve().parents[1]
if str(ANALYTICS_DIR) not in sys.path:
    sys.path.insert(0, str(ANALYTICS_DIR))

import run_queries  # noqa: E402


class AnalyticsRunnerTests(unittest.TestCase):
    def test_load_queries_validates_all_sql_files(self) -> None:
        queries = run_queries.load_queries(ANALYTICS_DIR / "queries")
        names = [q.name for q in queries]
        self.assertEqual(
            names,
            [
                "01_most_active_users_24h.sql",
                "02_event_volume_and_errors_by_action.sql",
                "03_schema_evolution_metadata_insights.sql",
                "04_msck_repair_and_partition_audit.sql",
            ],
        )
        # Verify 04_msck_repair_and_partition_audit.sql contains 2 MSCK + 1 SELECT
        self.assertEqual(len(queries[3].statements), 3)

    def test_dry_run_cli_outputs_valid_json_plan(self) -> None:
        buf = io.StringIO()
        with patch("sys.stdout", buf):
            rc = run_queries.main(["--dry-run"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["mode"], "dry-run")
        self.assertEqual(len(payload["queries"]), 4)

    def test_athena_runner_polls_and_parses_paginated_results(self) -> None:
        mock_athena = MagicMock()
        mock_athena.start_query_execution.return_value = {"QueryExecutionId": "exec-42"}
        mock_athena.get_query_execution.side_effect = [
            {"QueryExecution": {"Status": {"State": "RUNNING"}}},
            {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}},
        ]
        mock_athena.get_query_results.side_effect = [
            {
                "ResultSet": {
                    "Rows": [
                        {"Data": [{"VarCharValue": "user_id"}, {"VarCharValue": "total_events"}]},
                        {"Data": [{"VarCharValue": "alice"}, {"VarCharValue": "12"}]},
                    ]
                },
                "NextToken": "page-2",
            },
            {
                "ResultSet": {
                    "Rows": [
                        {"Data": [{"VarCharValue": "bob"}, {"VarCharValue": "7"}]},
                    ]
                }
            },
        ]

        runner = run_queries.AthenaQueryRunner(
            athena_client=mock_athena,
            database="audit_analytics_db",
            workgroup="audit-datalake-dev-workgroup",
            output_location="s3://analytical/query-results/",
            poll_interval_seconds=0.0,
        )
        rows = runner.execute_statement("SELECT user_id, COUNT(*) FROM processed_audit_logs GROUP BY 1")
        self.assertEqual(
            rows,
            [
                {"user_id": "alice", "total_events": "12"},
                {"user_id": "bob", "total_events": "7"},
            ],
        )

    def test_athena_runner_raises_on_failed_query(self) -> None:
        mock_athena = MagicMock()
        mock_athena.start_query_execution.return_value = {"QueryExecutionId": "exec-err"}
        mock_athena.get_query_execution.return_value = {
            "QueryExecution": {
                "Status": {"State": "FAILED", "StateChangeReason": "SYNTAX_ERROR"}
            }
        }
        runner = run_queries.AthenaQueryRunner(
            athena_client=mock_athena,
            database="audit_analytics_db",
            workgroup="wg",
            output_location="s3://analytical/query-results/",
            poll_interval_seconds=0.0,
        )
        with self.assertRaisesRegex(RuntimeError, "SYNTAX_ERROR"):
            runner.execute_statement("SELECT * FROM missing_table")

    def test_local_engine_executes_all_queries_against_partitioned_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            part_dir = Path(tmp) / "audit-logs" / "year=2026" / "month=12" / "day=13"
            part_dir.mkdir(parents=True)
            sample_records = [
                {
                    "event_id": "e1",
                    "timestamp": "2026-12-13T11:00:00Z",
                    "user_id": "alice",
                    "action": "LOGIN",
                    "resource": "/auth",
                    "status": "SUCCESS",
                    "schema_version": "1.0",
                    "metadata": {"region": "us-east-1"},
                },
                {
                    "event_id": "e2",
                    "timestamp": "2026-12-13T12:00:00Z",
                    "user_id": "alice",
                    "action": "EXPORT_DATA",
                    "resource": "/reports",
                    "status": "FAILURE",
                    "schema_version": "2.0",
                    "correlation_id": "corr-1",
                    "source_ip": "10.0.1.8",
                    "duration_ms": 120,
                    "metadata": {"region": "us-east-1", "error_code": "AUTH_403"},
                },
                {
                    "event_id": "e3",
                    "timestamp": "2026-12-13T12:30:00Z",
                    "user_id": "bob",
                    "action": "LOGIN",
                    "resource": "/auth",
                    "status": "SUCCESS",
                    "schema_version": "2.0",
                    "correlation_id": "corr-2",
                    "source_ip": "10.0.1.9",
                    "duration_ms": 80,
                    "metadata": {"region": "us-east-1"},
                },
            ]
            (part_dir / "audit-sample.json").write_text(
                "\n".join(json.dumps(r) for r in sample_records) + "\n",
                encoding="utf-8",
            )

            queries = run_queries.load_queries(ANALYTICS_DIR / "queries")
            engine = run_queries.LocalAnalyticsEngine(
                data_dir=Path(tmp),
                reference_now=datetime(2026, 12, 13, 13, 0, 0, tzinfo=timezone.utc),
            )
            results = engine.run_all(queries)

            top_users = results["01_most_active_users_24h.sql"]
            self.assertEqual(top_users[0]["user_id"], "alice")
            self.assertEqual(top_users[0]["total_events"], 2)
            self.assertEqual(top_users[0]["distinct_actions"], 2)

            action_stats = results["02_event_volume_and_errors_by_action.sql"]
            export_row = next(r for r in action_stats if r["action"] == "EXPORT_DATA")
            self.assertEqual(export_row["error_rate_pct"], 100.0)

            schema_rows = results["03_schema_evolution_metadata_insights.sql"]
            self.assertEqual([r["schema_version"] for r in schema_rows], ["1.0", "2.0"])
            self.assertEqual(schema_rows[1]["events_with_correlation_id"], 2)
            self.assertEqual(schema_rows[1]["avg_duration_ms"], 100.0)

            partition_rows = results["04_msck_repair_and_partition_audit.sql"]
            self.assertEqual(partition_rows[0]["record_count"], 3)


if __name__ == "__main__":
    unittest.main()
