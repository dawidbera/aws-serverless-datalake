# Reproducible VHS terminal demo for Serverless Data Lake & Analytics
# Run from project/: vhs docs/vhs/demo.tape

Output docs/assets/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1100
Set Height 640
Set Padding 18
Set Theme "Catppuccin Mocha"
Set TypingSpeed 35ms

Type "# Serverless Data Lake & Analytics (S3 + Glue + Lambda Parquet + Athena)"
Enter
Sleep 600ms

Type "awslocal s3 ls"
Enter
Sleep 2s

Type "awslocal s3 ls s3://audit-datalake-dev-data-lake-raw/audit-logs/ --recursive | head -n 5"
Enter
Sleep 2500ms

Type "python3 analytics/run_queries.py --dry-run"
Enter
Sleep 2s

Type "AWS_ENDPOINT_URL=http://localhost:4566 python3 analytics/run_queries.py --local-duckdb --query 01_most_active_users_24h --query 03_schema_evolution_metadata_insights"
Enter
Sleep 3s
