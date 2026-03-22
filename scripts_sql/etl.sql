-- =====================================================
-- ETL ПАЙПЛАЙН: Очистка данных из RAW в MART
-- =====================================================

-- Использует Materialized Views для автоматической обработки

USE pickcha_mart;

-- =====================================================
-- MV: Очистка данных магазинов
-- =====================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS stores_cleaning_mv
TO pickcha_mart.stores_mart
AS
SELECT
    DISTINCT  -- Удаляем дубликаты
    lower(store_id) AS store_id,
    lower(store_name) AS store_name,
    lower(store_network) AS store_network,
    store_type_description,
    type,
    categories,
    lower(manager_name) AS manager_name,
    lower(location_city) AS location_city,
    lower(location_street) AS location_street,
    location_latitude,
    location_longitude,
    accepts_online_orders,
    delivery_available,
    now() AS processed_at
FROM pickcha_raw.stores_raw
WHERE
    -- Проверка пустых строк
    store_id != '' AND
    store_name != '' AND
    location_city != '' AND
    -- Проверка NULL
    store_id IS NOT NULL AND
    store_name IS NOT NULL AND
    location_city IS NOT NULL AND
    location_latitude != 0 AND
    location_longitude != 0;


-- =====================================================
-- MV: Очистка данных товаров
-- =====================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS products_cleaning_mv
TO pickcha_mart.products_mart
AS
SELECT
    DISTINCT
    lower(product_id) AS product_id,
    lower(name) AS name,
    lower(group_name) AS category,
    price,
    is_organic,
    calories,
    protein,
    CASE WHEN price > 0 THEN 1 ELSE 0 END AS is_available,
    now() AS processed_at
FROM pickcha_raw.products_raw
WHERE
    product_id != '' AND
    name != '' AND
    product_id IS NOT NULL AND
    name IS NOT NULL AND
    price IS NOT NULL AND
    price > 0;


-- =====================================================
-- MV: Очистка данных покупателей
-- =====================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS customers_cleaning_mv
TO pickcha_mart.customers_mart
AS
SELECT
    DISTINCT
    lower(customer_id) AS customer_id,
    lower(first_name) AS first_name,
    lower(last_name) AS last_name,
    lower(delivery_address_city) AS city,
    parseDateTime(birth_date, '%Y-%m-%d') AS birth_date,
    lower(gender) AS gender,
    parseDateTime(registration_date, '%Y-%m-%d') AS registration_date,
    is_loyalty_member,
    now() AS processed_at
FROM pickcha_raw.customers_raw
WHERE
    customer_id != '' AND
    first_name != '' AND
    last_name != '' AND
    customer_id IS NOT NULL AND
    first_name IS NOT NULL AND
    last_name IS NOT NULL AND
    -- Дата рождения не должна быть в будущем
    parseDateTime(birth_date, '%Y-%m-%d') <= today() AND
    -- Дата регистрации не должна быть в будущем
    parseDateTime(registration_date, '%Y-%m-%d') <= today();


-- =====================================================
-- MV: Очистка данных покупок
-- =====================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS purchases_cleaning_mv
TO pickcha_mart.purchases_mart
AS
SELECT
    DISTINCT
    lower(purchase_id) AS purchase_id,
    lower(customer_id) AS customer_id,
    lower(store_id) AS store_id,
    total_amount,
    lower(payment_method) AS payment_method,
    is_delivery,
    toDate(parseDateTime(purchase_datetime, '%Y-%m-%dT%H:%M:%SZ')) AS purchase_date,
    toHour(parseDateTime(purchase_datetime, '%Y-%m-%dT%H:%M:%SZ')) AS purchase_hour,
    1 AS items_count,  -- Упрощено, в реальности парсить JSON
    now() AS processed_at
FROM pickcha_raw.purchases_raw
WHERE
    purchase_id != '' AND
    customer_id != '' AND
    store_id != '' AND
    purchase_id IS NOT NULL AND
    customer_id IS NOT NULL AND
    store_id IS NOT NULL AND
    total_amount IS NOT NULL AND
    total_amount > 0 AND
    -- Дата покупки не должна быть в будущем
    parseDateTime(purchase_datetime, '%Y-%m-%dT%H:%M:%SZ') <= now();


-- =====================================================
-- Процедура проверки дубликатов
-- =====================================================

CREATE TABLE IF NOT EXISTS duplicate_check_log (
    table_name String,
    check_time DateTime,
    total_records UInt64,
    unique_records UInt64,
    duplicate_count UInt64,
    duplicate_percentage Float32
) ENGINE = MergeTree()
ORDER BY (check_time, table_name);

-- Проверка дубликатов в RAW таблицах
INSERT INTO duplicate_check_log
SELECT
    'stores_raw' AS table_name,
    now() AS check_time,
    COUNT(*) AS total_records,
    COUNT(DISTINCT store_id) AS unique_records,
    COUNT(*) - COUNT(DISTINCT store_id) AS duplicate_count,
    (COUNT(*) - COUNT(DISTINCT store_id)) / COUNT(*) * 100 AS duplicate_percentage
FROM pickcha_raw.stores_raw;

INSERT INTO duplicate_check_log
SELECT
    'products_raw' AS table_name,
    now() AS check_time,
    COUNT(*) AS total_records,
    COUNT(DISTINCT product_id) AS unique_records,
    COUNT(*) - COUNT(DISTINCT product_id) AS duplicate_count,
    (COUNT(*) - COUNT(DISTINCT product_id)) / COUNT(*) * 100 AS duplicate_percentage
FROM pickcha_raw.products_raw;

INSERT INTO duplicate_check_log
SELECT
    'customers_raw' AS table_name,
    now() AS check_time,
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_records,
    COUNT(*) - COUNT(DISTINCT customer_id) AS duplicate_count,
    (COUNT(*) - COUNT(DISTINCT customer_id)) / COUNT(*) * 100 AS duplicate_percentage
FROM pickcha_raw.customers_raw;

INSERT INTO duplicate_check_log
SELECT
    'purchases_raw' AS table_name,
    now() AS check_time,
    COUNT(*) AS total_records,
    COUNT(DISTINCT purchase_id) AS unique_records,
    COUNT(*) - COUNT(DISTINCT purchase_id) AS duplicate_count,
    (COUNT(*) - COUNT(DISTINCT purchase_id)) / COUNT(*) * 100 AS duplicate_percentage
FROM pickcha_raw.purchases_raw;
