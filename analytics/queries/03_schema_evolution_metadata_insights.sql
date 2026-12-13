-- Demonstrates schema evolution across v1.0 baseline and v2.0+ enriched events,
-- comparing raw JSON vs. processed Parquet tiers and extracting map metadata attributes.
SELECT
    COALESCE(schema_version, '1.0') AS schema_version,
    COUNT(*) AS event_count,
    COUNT(correlation_id) AS events_with_correlation_id,
    ROUND(AVG(CAST(duration_ms AS DOUBLE)), 2) AS avg_duration_ms,
    COUNT(DISTINCT element_at(metadata, 'region')) AS distinct_regions,
    SUM(CASE WHEN element_at(metadata, 'error_code') IS NOT NULL THEN 1 ELSE 0 END) AS events_with_error_code
FROM processed_audit_logs
GROUP BY COALESCE(schema_version, '1.0')
ORDER BY schema_version ASC;
