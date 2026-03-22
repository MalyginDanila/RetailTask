CREATE DATABASE IF NOT EXISTS pickcha_mart;
USE pickcha_mart;

-- Таблица магазинов после очистки
CREATE TABLE IF NOT EXISTS stores_mart (
    store_id String,
    store_name String,
    store_network String,
    store_type_description String,
    type String,
    categories Array(String),
    manager_name String,
    location_city String,
    location_street String,
    location_latitude Float64,
    location_longitude Float64,
    accepts_online_orders UInt8,
    delivery_available UInt8,
    processed_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (store_id)
PARTITION BY toYYYYMM(processed_at);

-- Таблица товаров после очистки
CREATE TABLE IF NOT EXISTS products_mart (
    product_id String,
    name String,
    category String,
    price Float32,
    is_organic UInt8,
    calories UInt16,
    protein Float32,
    is_available UInt8,
    processed_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (product_id)
PARTITION BY toYYYYMM(processed_at);

-- Таблица покупателей после очистки
CREATE TABLE IF NOT EXISTS customers_mart (
    customer_id String,
    first_name String,
    last_name String,
    city String,
    birth_date Date,
    gender String,
    registration_date Date,
    is_loyalty_member UInt8,
    processed_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (customer_id)
PARTITION BY toYYYYMM(processed_at);

-- Таблица покупок после очистки
CREATE TABLE IF NOT EXISTS purchases_mart (
    purchase_id String,
    customer_id String,
    store_id String,
    total_amount Float32,
    payment_method String,
    is_delivery UInt8,
    purchase_date Date,
    purchase_hour UInt8,
    items_count UInt8,
    processed_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, purchase_date)
PARTITION BY toYYYYMM(processed_at);