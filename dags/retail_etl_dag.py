"""
Airflow DAG: retail_feature_matrix_etl
Расписание: ежедневно в 10:00.

Шаги:
  1. health_check       — проверить доступность ClickHouse
  2. run_spark_etl      — запустить spark_etl.py (BashOperator / spark-submit)
  3. notify_telegram    — отправить результат в Telegram
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# --------------------------------------------------------------------------- #
# Config                                                                        #
# --------------------------------------------------------------------------- #

CLICKHOUSE_HOST     = os.getenv('CLICKHOUSE_HOST', 'clickhouse')
CLICKHOUSE_PORT     = os.getenv('CLICKHOUSE_PORT', '8123')
TELEGRAM_TOKEN      = os.getenv('TELEGRAM_BOT_TOKEN', '')
TELEGRAM_CHAT_ID    = os.getenv('TELEGRAM_CHAT_ID', '')

# Путь к скрипту внутри контейнера / воркера Airflow
SPARK_ETL_SCRIPT = '/opt/airflow/scripts/spark_etl.py'


# --------------------------------------------------------------------------- #
# Task functions                                                                 #
# --------------------------------------------------------------------------- #

def check_clickhouse(**context):
    """Проверяет, что ClickHouse отвечает на HTTP ping."""
    import urllib.request

    url = f'http://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/ping'
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            body = resp.read().decode()
            if 'Ok' not in body:
                raise RuntimeError(f'Unexpected response: {body}')
    except Exception as exc:
        raise RuntimeError(f'ClickHouse unavailable at {url}: {exc}') from exc


def send_telegram(message: str):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    url = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage'
    requests.post(url, json={
        'chat_id': TELEGRAM_CHAT_ID,
        'text': message,
        'parse_mode': 'HTML',
    }, timeout=10)


def notify_success(**context):
    run_date = context['ds']
    send_telegram(
        f'✅ <b>retail_feature_matrix_etl</b>\n'
        f'Дата: {run_date}\n'
        f'Матрица признаков клиентов успешно сохранена в S3: '
        f'<code>analytic_result_{run_date}.csv</code>'
    )


def notify_failure(context):
    run_date = context['ds']
    task_id = context['task_instance'].task_id
    exception = context.get('exception', 'unknown error')
    send_telegram(
        f'🚨 <b>retail_feature_matrix_etl — ОШИБКА</b>\n'
        f'Дата: {run_date}\n'
        f'Задача: {task_id}\n'
        f'Ошибка: {exception}'
    )


# --------------------------------------------------------------------------- #
# DAG                                                                           #
# --------------------------------------------------------------------------- #

default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': notify_failure,
}

with DAG(
    dag_id='retail_feature_matrix_etl',
    description='PySpark ETL: матрица признаков клиентов → S3',
    schedule='0 10 * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['retail', 'spark', 'etl'],
) as dag:

    health_check = PythonOperator(
        task_id='health_check',
        python_callable=check_clickhouse,
    )

    run_spark_etl = BashOperator(
        task_id='run_spark_etl',
        bash_command=(
            'spark-submit '
            '--master local[*] '
            '--driver-memory 2g '
            f'{SPARK_ETL_SCRIPT}'
        ),
        env={
            'CLICKHOUSE_HOST':   CLICKHOUSE_HOST,
            'CLICKHOUSE_PORT':   os.getenv('CLICKHOUSE_PORT', '9000'),
            'CLICKHOUSE_USER':   os.getenv('CLICKHOUSE_USER', 'default'),
            'CLICKHOUSE_PASSWORD': os.getenv('CLICKHOUSE_PASSWORD', 'password'),
            'ENDPOINT':          os.getenv('ENDPOINT', ''),
            'ACCESS_KEY_ID':     os.getenv('ACCESS_KEY_ID', ''),
            'SECRET_ACCESS_KEY': os.getenv('SECRET_ACCESS_KEY', ''),
            'BUCKET':            os.getenv('BUCKET', 'data-engineer-s3'),
        },
    )

    notify = PythonOperator(
        task_id='notify_telegram',
        python_callable=notify_success,
    )

    health_check >> run_spark_etl >> notify
