CREATE TABLE IF NOT EXISTS duplicates_log (
    table_name String,
    duplicate_count UInt64,
    total_count UInt64,
    duplicate_percentage Float32,
    check_time DateTime DEFAULT now(),
    alert_sent UInt8 DEFAULT 0
) ENGINE = MergeTree()
ORDER BY (check_time, table_name)
PARTITION BY toYYYYMM(check_time);