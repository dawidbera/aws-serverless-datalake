-- Top active users in the last 24 hours by event volume and distinct action count.
-- Targets the processed Parquet table when available (or raw_audit_logs for immediate ingestion checks).
SELECT
    user_id,
    COUNT(*) AS total_events,
    COUNT(DISTINCT action) AS distinct_actions,
    SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) AS failed_events,
    MAX(timestamp) AS last_seen_utc
FROM processed_audit_logs
WHERE from_iso8601_timestamp(timestamp) >= current_timestamp - INTERVAL '24' HOUR
GROUP BY user_id
ORDER BY total_events DESC, distinct_actions DESC
LIMIT 20;
