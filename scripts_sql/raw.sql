CREATE DATABASE IF NOT EXISTS pickcha_raw;
CREATE DATABASE IF NOT EXISTS pickcha_mart;
USE pickcha_raw;

-- RAW таблица: Магазины
CREATE TABLE IF NOT EXISTS stores_raw (
    store_id String,
    store_name String,
    store_network String,
    store_type_description String,
    type String,
    categories Array(String),
    manager_name String,
    manager_phone String,
    manager_email String,
    location_country String,
    location_city String,
    location_street String,
    location_house String,
    location_postal_code String,
    location_latitude Float64,
    location_longitude Float64,
    opening_hours_mon_fri String,
    opening_hours_sat String,
    opening_hours_sun String,
    accepts_online_orders UInt8,
    delivery_available UInt8,
    warehouse_connected UInt8,
    last_inventory_date String,
    loaded_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (store_id)
PARTITION BY toYYYYMM(loaded_at);

-- RAW таблица: Товары
CREATE TABLE IF NOT EXISTS products_raw (
    product_id String,
    name String,
    group_name String,
    description String,
    calories UInt16,
    protein Float32,
    fat Float32,
    carbohydrates Float32,
    price Float32,
    unit String,
    origin_country String,
    expiry_days UInt16,
    is_organic UInt8,
    barcode String,
    manufacturer_name String,
    manufacturer_country String,
    manufacturer_website String,
    manufacturer_inn String,
    loaded_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (product_id)
PARTITION BY toYYYYMM(loaded_at);

-- RAW таблица: Покупатели
CREATE TABLE IF NOT EXISTS customers_raw (
    customer_id String,
    first_name String,
    last_name String,
    email String,  -- Зашифрован
    phone String,  -- Зашифрован
    birth_date String,
    gender String,
    registration_date String,
    is_loyalty_member UInt8,
    loyalty_card_number String,
    purchase_location_store_id String,
    purchase_location_city String,
    delivery_address_city String,
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    preferred_language String,
    preferred_payment_method String,
    receive_promotions UInt8,
    loaded_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (customer_id)
PARTITION BY toYYYYMM(loaded_at);

-- RAW таблица: Покупки
CREATE TABLE IF NOT EXISTS purchases_raw (
    purchase_id String,
    customer_id String,
    store_id String,
    items_json String,  -- JSON с товарами
    total_amount Float32,
    payment_method String,
    is_delivery UInt8,
    purchase_datetime String,
    loaded_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, customer_id)
PARTITION BY toYYYYMM(loaded_at);