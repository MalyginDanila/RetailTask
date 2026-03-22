#!/usr/bin/env python3
"""
PySpark ETL — матрица признаков клиентов (Task 3).

Читает данные из ClickHouse MART + RAW, вычисляет 15 признаков покупательского
поведения для каждого клиента и сохраняет результат в S3 как CSV.

Запуск:
    spark-submit scripts/spark_etl.py
    # или через Airflow BashOperator
"""

import datetime
import json
import logging
import os

import boto3
import pandas as pd
from clickhouse_driver import Client
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, FloatType, IntegerType, StringType, StructField, StructType,
)

load_dotenv()

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Config                                                                        #
# --------------------------------------------------------------------------- #

CLICKHOUSE_HOST     = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT     = int(os.getenv('CLICKHOUSE_PORT', 9000))
CLICKHOUSE_USER     = os.getenv('CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD', 'password')

S3_ENDPOINT   = os.getenv('ENDPOINT', 'https://s3.ru-7.storage.selcloud.ru')
S3_ACCESS_KEY = os.getenv('ACCESS_KEY_ID', '')
S3_SECRET_KEY = os.getenv('SECRET_ACCESS_KEY', '')
S3_BUCKET     = os.getenv('BUCKET', 'data-engineer-s3')

TODAY = datetime.date.today()

# Категории продуктов (подстроки в нижнем регистре)
CAT_MILK    = ('молочные',)
CAT_FRUITS  = ('фрукты', 'ягоды')
CAT_VEGGIES = ('овощи', 'зелень')
CAT_BAKERY  = ('зерновые', 'хлебобулочные')
CAT_MEAT    = ('мясо', 'рыба', 'яйца', 'бобовые')


# --------------------------------------------------------------------------- #
# Helpers                                                                       #
# --------------------------------------------------------------------------- #

def ch_client() -> Client:
    return Client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )


def ch_to_df(client: Client, query: str) -> pd.DataFrame:
    """Выполнить запрос и вернуть pandas DataFrame."""
    rows, cols_meta = client.execute(query, with_column_types=True)
    cols = [c[0] for c in cols_meta]
    return pd.DataFrame(rows, columns=cols)


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RetailFeatureMatrix")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def upload_to_s3(local_path: str, s3_key: str):
    s3 = boto3.client(
        's3',
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )
    s3.upload_file(local_path, S3_BUCKET, s3_key)
    logger.info('Uploaded %s → s3://%s/%s', local_path, S3_BUCKET, s3_key)


# --------------------------------------------------------------------------- #
# Data loading                                                                  #
# --------------------------------------------------------------------------- #

def load_data(client: Client) -> dict:
    logger.info('Loading data from ClickHouse...')

    purchases = ch_to_df(client, """
        SELECT purchase_id, customer_id, store_id,
               total_amount, is_delivery, purchase_date, purchase_hour
        FROM pickcha_mart.purchases_mart
    """)

    purchases_items = ch_to_df(client, """
        SELECT purchase_id, customer_id, items_json
        FROM pickcha_raw.purchases_raw
    """)

    customers = ch_to_df(client, """
        SELECT customer_id, registration_date, is_loyalty_member
        FROM pickcha_mart.customers_mart
    """)

    stores = ch_to_df(client, """
        SELECT store_id, location_city
        FROM pickcha_mart.stores_mart
    """)

    products = ch_to_df(client, """
        SELECT product_id, is_organic
        FROM pickcha_mart.products_mart
    """)

    logger.info(
        'Loaded: purchases=%d, items=%d, customers=%d, stores=%d, products=%d',
        len(purchases), len(purchases_items), len(customers), len(stores), len(products),
    )
    return dict(
        purchases=purchases,
        purchases_items=purchases_items,
        customers=customers,
        stores=stores,
        products=products,
    )


# --------------------------------------------------------------------------- #
# Feature computation (PySpark)                                                 #
# --------------------------------------------------------------------------- #

ITEM_SCHEMA = ArrayType(StructType([
    StructField('product_id', StringType()),
    StructField('name',       StringType()),
    StructField('category',   StringType()),
    StructField('quantity',   IntegerType()),
    StructField('price_per_unit', FloatType()),
    StructField('total_price', FloatType()),
]))


def build_features(spark: SparkSession, data: dict) -> pd.DataFrame:
    # ------------------------------------------------------------------ #
    # Spark DataFrames                                                      #
    # ------------------------------------------------------------------ #
    sdf_purch  = spark.createDataFrame(data['purchases'])
    sdf_items  = spark.createDataFrame(data['purchases_items'])
    sdf_cust   = spark.createDataFrame(data['customers'])
    sdf_stores = spark.createDataFrame(data['stores'])
    sdf_prod   = spark.createDataFrame(data['products'])

    # Приведём типы дат
    sdf_purch = sdf_purch.withColumn('purchase_date', F.to_date('purchase_date'))
    sdf_cust  = sdf_cust.withColumn('registration_date', F.to_date('registration_date'))

    today_lit = F.lit(str(TODAY))

    # ------------------------------------------------------------------ #
    # Разбираем items_json → строки (product_id, category)                #
    # ------------------------------------------------------------------ #
    sdf_exploded = (
        sdf_items
        .withColumn('items', F.from_json(F.col('items_json'), ITEM_SCHEMA))
        .withColumn('item', F.explode_outer('items'))
        .select(
            'customer_id',
            'purchase_id',
            F.lower(F.col('item.product_id')).alias('product_id'),
            F.lower(F.col('item.category')).alias('category'),
        )
    )

    # Объединяем с покупками для получения purchase_date
    sdf_items_full = sdf_exploded.join(
        sdf_purch.select('purchase_id', 'purchase_date'),
        'purchase_id', 'left',
    )

    # Добавляем is_organic из products_mart
    sdf_items_organic = sdf_items_full.join(
        sdf_prod.select(F.lower('product_id').alias('product_id'), 'is_organic'),
        'product_id', 'left',
    )

    # ------------------------------------------------------------------ #
    # Агрегаты по клиенту на основе items                                  #
    # ------------------------------------------------------------------ #
    def days_ago(n: int):
        return F.date_sub(F.to_date(today_lit), n)

    def cat_contains(*keywords):
        cond = F.lit(False)
        for kw in keywords:
            cond = cond | F.col('category').contains(kw)
        return cond

    items_agg = sdf_items_organic.groupBy('customer_id').agg(
        # Молочные за 30 дней
        F.max(
            F.when(cat_contains(*CAT_MILK) & (F.col('purchase_date') >= days_ago(30)), 1).otherwise(0)
        ).alias('bought_milk_last_30d'),

        # Фрукты/ягоды за 14 дней
        F.max(
            F.when(cat_contains(*CAT_FRUITS) & (F.col('purchase_date') >= days_ago(14)), 1).otherwise(0)
        ).alias('bought_fruits_last_14d'),

        # Не покупал овощи/зелень за 14 дней (1 = не покупал)
        F.max(
            F.when(cat_contains(*CAT_VEGGIES) & (F.col('purchase_date') >= days_ago(14)), 1).otherwise(0)
        ).alias('_bought_veggies_14d'),

        # Хлеб/выпечка хотя бы раз
        F.max(
            F.when(cat_contains(*CAT_BAKERY), 1).otherwise(0)
        ).alias('buys_bakery'),

        # Мясо/рыба/яйца за последнюю неделю
        F.max(
            F.when(cat_contains(*CAT_MEAT) & (F.col('purchase_date') >= days_ago(7)), 1).otherwise(0)
        ).alias('bought_meat_last_week'),

        # Органические продукты хотя бы раз
        F.max(F.coalesce(F.col('is_organic'), F.lit(0))).alias('organic_preference'),
    ).withColumn('not_bought_veggies_14d', (F.col('_bought_veggies_14d') == 0).cast('int')) \
     .drop('_bought_veggies_14d')

    # ------------------------------------------------------------------ #
    # Агрегаты по клиенту на основе покупок                               #
    # ------------------------------------------------------------------ #
    # Присоединяем города магазинов
    sdf_purch_city = sdf_purch.join(
        sdf_stores.select('store_id', 'location_city'),
        'store_id', 'left',
    )

    purch_agg = sdf_purch_city.groupBy('customer_id').agg(
        # Количество покупок за 30 дней
        F.count(
            F.when(F.col('purchase_date') >= days_ago(30), 1)
        ).alias('purchases_30d'),

        # Последняя дата покупки
        F.max('purchase_date').alias('last_purchase_date'),

        # Доставка хотя бы раз
        F.max('is_delivery').alias('delivery_user'),

        # Средняя сумма корзины
        F.avg('total_amount').alias('avg_basket'),

        # Покупки после 20:00
        F.max(F.when(F.col('purchase_hour') >= 20, 1).otherwise(0)).alias('night_shopper'),

        # Всего покупок
        F.count('purchase_id').alias('total_purchases'),

        # Покупки в разных городах
        F.countDistinct('location_city').alias('distinct_cities'),
    )

    purch_features = purch_agg.withColumn(
        'recurrent_buyer',
        (F.col('purchases_30d') > 2).cast('int'),
    ).withColumn(
        'inactive_14_30',
        (
            (F.datediff(F.to_date(today_lit), F.col('last_purchase_date')) >= 14) &
            (F.datediff(F.to_date(today_lit), F.col('last_purchase_date')) <= 30)
        ).cast('int'),
    ).withColumn(
        'bulk_buyer',
        (F.col('avg_basket') > 1000).cast('int'),
    ).withColumn(
        'low_cost_buyer',
        (F.col('avg_basket') < 200).cast('int'),
    ).withColumn(
        'multicity_buyer',
        (F.col('distinct_cities') > 1).cast('int'),
    ).select(
        'customer_id', 'recurrent_buyer', 'inactive_14_30',
        'delivery_user', 'bulk_buyer', 'low_cost_buyer',
        'night_shopper', 'multicity_buyer', 'total_purchases',
    )

    # ------------------------------------------------------------------ #
    # Признаки из профиля клиента                                          #
    # ------------------------------------------------------------------ #
    cust_features = sdf_cust.withColumn(
        'new_customer',
        (F.datediff(F.to_date(today_lit), F.col('registration_date')) < 30).cast('int'),
    ).select('customer_id', 'new_customer', 'is_loyalty_member')

    # ------------------------------------------------------------------ #
    # Итоговая витрина                                                     #
    # ------------------------------------------------------------------ #
    result = (
        cust_features
        .join(purch_features, 'customer_id', 'left')
        .join(items_agg,      'customer_id', 'left')
        .withColumn(
            'loyal_customer',
            (
                (F.col('is_loyalty_member') == 1) &
                (F.coalesce(F.col('total_purchases'), F.lit(0)) >= 3)
            ).cast('int'),
        )
        .select(
            'customer_id',
            'bought_milk_last_30d',
            'bought_fruits_last_14d',
            'not_bought_veggies_14d',
            'recurrent_buyer',
            'inactive_14_30',
            'new_customer',
            'delivery_user',
            'organic_preference',
            'bulk_buyer',
            'low_cost_buyer',
            'buys_bakery',
            'loyal_customer',
            'multicity_buyer',
            'bought_meat_last_week',
            'night_shopper',
        )
        # Заполнить NULL → 0 для бинарных признаков
        .fillna(0)
    )

    return result.toPandas()


# --------------------------------------------------------------------------- #
# Entry point                                                                   #
# --------------------------------------------------------------------------- #

def main():
    client = ch_client()
    data = load_data(client)
    client.disconnect()

    spark = get_spark()
    try:
        logger.info('Computing feature matrix...')
        result_df = build_features(spark, data)
        logger.info('Feature matrix shape: %s', result_df.shape)
    finally:
        spark.stop()

    # Сохранить локально и загрузить в S3
    filename = f'analytic_result_{TODAY}.csv'
    local_path = f'/tmp/{filename}'
    result_df.to_csv(local_path, index=False, encoding='utf-8')
    logger.info('Saved locally: %s (%d rows)', local_path, len(result_df))

    upload_to_s3(local_path, filename)
    logger.info('Done.')


if __name__ == '__main__':
    main()
