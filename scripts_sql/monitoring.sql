USE pickcha_raw;

-- Лог дубликатов (используется alerts.py)
CREATE TABLE IF NOT EXISTS duplicates_log (
    table_name        String,
    duplicate_count   UInt64,
    total_count       UInt64,
    duplicate_percentage Float32,
    check_time        DateTime DEFAULT now(),
    alert_sent        UInt8 DEFAULT 0
) ENGINE = MergeTree()
ORDER BY (check_time, table_name)
PARTITION BY toYYYYMM(check_time);

-- Лог каждого сообщения из Kafka — для дашборда в Grafana
CREATE TABLE IF NOT EXISTS kafka_message_log (
    topic         String,
    partition     Int32,
    offset        Int64,
    status        Enum8('received' = 1, 'processed' = 2, 'failed' = 3) DEFAULT 'processed',
    error_message String DEFAULT '',
    message_key   String DEFAULT '',
    processed_at  DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (processed_at, topic)
PARTITION BY toYYYYMM(processed_at);
