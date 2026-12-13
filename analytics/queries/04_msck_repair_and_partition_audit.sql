-- Repairs Hive partition metadata in Glue Data Catalog and summarizes partitioned record distribution.
MSCK REPAIR TABLE raw_audit_logs;
MSCK REPAIR TABLE processed_audit_logs;

SELECT
    'raw_json' AS storage_tier,
    year,
    month,
    day,
    COUNT(*) AS record_count
FROM raw_audit_logs
GROUP BY year, month, day
UNION ALL
SELECT
    'processed_parquet' AS storage_tier,
    year,
    month,
    day,
    COUNT(*) AS record_count
FROM processed_audit_logs
GROUP BY year, month, day
ORDER BY storage_tier, year DESC, month DESC, day DESC;
