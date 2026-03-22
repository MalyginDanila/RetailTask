#!/usr/bin/env python3
"""
Kafka Consumer — читает сообщения из топиков MongoDB и записывает в ClickHouse RAW слой.
Логирует каждое сообщение в kafka_message_log для мониторинга в Grafana.
"""

import json
import logging
import os
from datetime import datetime

from clickhouse_driver import Client
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

logging.basicConfig(
    level=getattr(logging, os.getenv('LOG_LEVEL', 'INFO')),
    format='%(asctime)s [%(levelname)s] %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 9000))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD', 'password')

TOPICS = ['mongo_customers', 'mongo_products', 'mongo_purchases', 'mongo_stores']


# --------------------------------------------------------------------------- #
# Flatten helpers                                                               #
# --------------------------------------------------------------------------- #

def flatten_customer(doc: dict) -> dict:
    pl = doc.get('purchase_location') or {}
    da = doc.get('delivery_address') or {}
    pr = doc.get('preferences') or {}
    return {
        'customer_id':              str(doc.get('customer_id', '')),
        'first_name':               str(doc.get('first_name', '')),
        'last_name':                str(doc.get('last_name', '')),
        'email':                    str(doc.get('email', '')),
        'phone':                    str(doc.get('phone', '')),
        'birth_date':               str(doc.get('birth_date', '')),
        'gender':                   str(doc.get('gender', '')),
        'registration_date':        str(doc.get('registration_date', '')),
        'is_loyalty_member':        int(bool(doc.get('is_loyalty_member', False))),
        'loyalty_card_number':      str(doc.get('loyalty_card_number', '')),
        'purchase_location_store_id': str(pl.get('store_id', '')),
        'purchase_location_city':   str(pl.get('city', '')),
        'delivery_address_city':    str(da.get('city', '')),
        'delivery_address_street':  str(da.get('street', '')),
        'delivery_address_house':   str(da.get('house', '')),
        'delivery_address_apartment': str(da.get('apartment', '')),
        'preferred_language':       str(pr.get('preferred_language', '')),
        'preferred_payment_method': str(pr.get('preferred_payment_method', '')),
        'receive_promotions':       int(bool(pr.get('receive_promotions', False))),
    }


def flatten_product(doc: dict) -> dict:
    kbju = doc.get('kbju') or {}
    mfr  = doc.get('manufacturer') or {}
    # MongoDB raw doc может содержать поле 'id' или 'product_id'
    product_id = doc.get('product_id') or doc.get('id', '')
    return {
        'product_id':           str(product_id),
        'name':                 str(doc.get('name', '')),
        'group_name':           str(doc.get('group_name') or doc.get('group', '')),
        'description':          str(doc.get('description', '')),
        'calories':             int(kbju.get('calories') or doc.get('calories') or 0),
        'protein':              float(kbju.get('protein') or doc.get('protein') or 0),
        'fat':                  float(kbju.get('fat') or doc.get('fat') or 0),
        'carbohydrates':        float(kbju.get('carbohydrates') or doc.get('carbohydrates') or 0),
        'price':                float(doc.get('price') or 0),
        'unit':                 str(doc.get('unit', '')),
        'origin_country':       str(doc.get('origin_country', '')),
        'expiry_days':          int(doc.get('expiry_days') or 0),
        'is_organic':           int(bool(doc.get('is_organic', False))),
        'barcode':              str(doc.get('barcode', '')),
        'manufacturer_name':    str(mfr.get('name', '')),
        'manufacturer_country': str(mfr.get('country', '')),
        'manufacturer_website': str(mfr.get('website', '')),
        'manufacturer_inn':     str(mfr.get('inn', '')),
    }


def flatten_store(doc: dict) -> dict:
    mgr  = doc.get('manager') or {}
    loc  = doc.get('location') or {}
    coord = loc.get('coordinates') or {}
    oh   = doc.get('opening_hours') or {}
    return {
        'store_id':               str(doc.get('store_id', '')),
        'store_name':             str(doc.get('store_name', '')),
        'store_network':          str(doc.get('store_network', '')),
        'store_type_description': str(doc.get('store_type_description', '')),
        'type':                   str(doc.get('type', '')),
        'categories':             doc.get('categories') or [],
        'manager_name':           str(mgr.get('name', '')),
        'manager_phone':          str(mgr.get('phone', '')),
        'manager_email':          str(mgr.get('email', '')),
        'location_country':       str(loc.get('country', '')),
        'location_city':          str(loc.get('city', '')),
        'location_street':        str(loc.get('street', '')),
        'location_house':         str(loc.get('house', '')),
        'location_postal_code':   str(loc.get('postal_code', '')),
        'location_latitude':      float(coord.get('latitude') or 0),
        'location_longitude':     float(coord.get('longitude') or 0),
        'opening_hours_mon_fri':  str(oh.get('mon_fri', '')),
        'opening_hours_sat':      str(oh.get('sat', '')),
        'opening_hours_sun':      str(oh.get('sun', '')),
        'accepts_online_orders':  int(bool(doc.get('accepts_online_orders', False))),
        'delivery_available':     int(bool(doc.get('delivery_available', False))),
        'warehouse_connected':    int(bool(doc.get('warehouse_connected', False))),
        'last_inventory_date':    str(doc.get('last_inventory_date', '')),
    }


def flatten_purchase(doc: dict) -> dict:
    customer = doc.get('customer') or {}
    store    = doc.get('store') or {}
    items    = doc.get('items') or []
    return {
        'purchase_id':      str(doc.get('purchase_id', '')),
        'customer_id':      str(customer.get('customer_id') or doc.get('customer_id', '')),
        'store_id':         str(store.get('store_id') or doc.get('store_id', '')),
        'items_json':       json.dumps(items, ensure_ascii=False),
        'total_amount':     float(doc.get('total_amount') or 0),
        'payment_method':   str(doc.get('payment_method', '')),
        'is_delivery':      int(bool(doc.get('is_delivery', False))),
        'purchase_datetime': str(doc.get('purchase_datetime', '')),
    }


# --------------------------------------------------------------------------- #
# ClickHouse inserts                                                            #
# --------------------------------------------------------------------------- #

INSERT_SQL = {
    'mongo_customers': (
        'INSERT INTO pickcha_raw.customers_raw '
        '(customer_id, first_name, last_name, email, phone, birth_date, gender, '
        'registration_date, is_loyalty_member, loyalty_card_number, '
        'purchase_location_store_id, purchase_location_city, '
        'delivery_address_city, delivery_address_street, delivery_address_house, '
        'delivery_address_apartment, preferred_language, preferred_payment_method, '
        'receive_promotions) VALUES',
        flatten_customer,
    ),
    'mongo_products': (
        'INSERT INTO pickcha_raw.products_raw '
        '(product_id, name, group_name, description, calories, protein, fat, '
        'carbohydrates, price, unit, origin_country, expiry_days, is_organic, '
        'barcode, manufacturer_name, manufacturer_country, manufacturer_website, '
        'manufacturer_inn) VALUES',
        flatten_product,
    ),
    'mongo_stores': (
        'INSERT INTO pickcha_raw.stores_raw '
        '(store_id, store_name, store_network, store_type_description, type, '
        'categories, manager_name, manager_phone, manager_email, '
        'location_country, location_city, location_street, location_house, '
        'location_postal_code, location_latitude, location_longitude, '
        'opening_hours_mon_fri, opening_hours_sat, opening_hours_sun, '
        'accepts_online_orders, delivery_available, warehouse_connected, '
        'last_inventory_date) VALUES',
        flatten_store,
    ),
    'mongo_purchases': (
        'INSERT INTO pickcha_raw.purchases_raw '
        '(purchase_id, customer_id, store_id, items_json, total_amount, '
        'payment_method, is_delivery, purchase_datetime) VALUES',
        flatten_purchase,
    ),
}

LOG_INSERT = (
    'INSERT INTO pickcha_raw.kafka_message_log '
    '(topic, partition, offset, status, error_message, message_key) VALUES'
)


def insert_batch(client: Client, topic: str, rows: list, log_rows: list):
    sql, _ = INSERT_SQL[topic]
    if rows:
        client.execute(sql, rows)
    if log_rows:
        client.execute(LOG_INSERT, log_rows)


# --------------------------------------------------------------------------- #
# Main loop                                                                    #
# --------------------------------------------------------------------------- #

def main():
    ch = Client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='clickhouse_raw_loader',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    )

    logger.info('Consumer started. Topics: %s', TOPICS)

    BATCH_SIZE = 500
    batches: dict[str, list] = {t: [] for t in TOPICS}
    log_batches: dict[str, list] = {t: [] for t in TOPICS}

    for message in consumer:
        topic = message.topic
        _, flatten_fn = INSERT_SQL[topic]

        status = 'processed'
        error_msg = ''
        row = None

        try:
            row = flatten_fn(message.value)
            batches[topic].append(tuple(row.values()))
        except Exception as exc:
            status = 'failed'
            error_msg = str(exc)[:500]
            logger.error('[%s] flatten error: %s', topic, exc)

        log_batches[topic].append((
            topic,
            message.partition,
            message.offset,
            status,
            error_msg,
            str(message.key or ''),
        ))

        if len(batches[topic]) >= BATCH_SIZE or len(log_batches[topic]) >= BATCH_SIZE:
            try:
                insert_batch(ch, topic, batches[topic], log_batches[topic])
                logger.info('[%s] flushed %d rows', topic, len(batches[topic]))
            except Exception as exc:
                logger.error('[%s] insert error: %s', topic, exc)
            finally:
                batches[topic] = []
                log_batches[topic] = []


if __name__ == '__main__':
    main()
