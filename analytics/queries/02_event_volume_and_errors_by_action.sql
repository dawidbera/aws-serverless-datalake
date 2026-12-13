-- Daily and action-level breakdown of audit volume, success/failure counts, and error rate.
SELECT
    year,
    month,
    day,
    action,
    COUNT(*) AS event_count,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS success_count,
    SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) AS failure_count,
    ROUND(100.0 * SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) / COUNT(*), 2) AS error_rate_pct
FROM processed_audit_logs
GROUP BY year, month, day, action
ORDER BY year DESC, month DESC, day DESC, event_count DESC;
