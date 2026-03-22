# RetailTask — Retail Data Analytics Pipeline

Проект представляет собой платформу потоковой аналитики розничных данных: от хранилища заказчика (MongoDB) через брокер сообщений (Kafka) до собственного DWH (ClickHouse) с визуализацией в Grafana и батчевым ETL на PySpark под управлением Airflow.

---

## Архитектура решения

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Хранилище заказчика                              │
│  JSON-файлы (/data/)  ──►  MongoDB (4 коллекции)                        │
│  updateMongo.py                                                         │
└────────────────────────────┬────────────────────────────────────────────┘
                             │ kafkaProducer.py
                             ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                          Kafka (стриминг)                               │
│  mongo_customers │ mongo_products │ mongo_purchases │ mongo_stores      │
└────────────────────────────┬────────────────────────────────────────────┘
                             │ kafkaConsumer.py
                             ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    ClickHouse DWH (два слоя)                            │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  pickcha_raw  (RAW слой — данные «как есть»)                    │    │
│  │  stores_raw │ products_raw │ customers_raw │ purchases_raw      │    │
│  │  kafka_message_log │ duplicate_check_log                        │    │
│  └───────────────────────────┬─────────────────────────────────────┘    │
│                              │  Materialized Views (etl.sql)            │
│                              ▼                                          │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  pickcha_mart  (MART слой — очищенные данные)                   │    │
│  │  stores_mart │ products_mart │ customers_mart │ purchases_mart  │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└───────────┬───────────────────────────────────────┬─────────────────────┘
            │ alerts.py                             │ spark_etl.py
            ▼                                       ▼
┌─────────────────┐                    ┌───────────────────────────────┐
│    Telegram     │                    │  PySpark (Airflow, 10:00)     │
│  (дубликаты     │                    │  Матрица признаков клиентов   │
│   > 50%)        │                    │  analytic_result_YYYY-MM-DD   │
└─────────────────┘                    └──────────────┬────────────────┘
                                                      ▼
┌─────────────────┐                          ┌─────────────┐
│     Grafana     │                          │  S3 Storage │
│  - Kafka msgs   │                          │  (CSV файл) │
│  - Дубликаты    │                          └─────────────┘
└─────────────────┘
```

### Слои данных в ClickHouse

| Слой | БД | Назначение |
|---|---|---|
| RAW | `pickcha_raw` | Данные «как есть» из Kafka без трансформаций, полная история |
| MART | `pickcha_mart` | Очищенные данные: дедупликация, нижний регистр, валидация NULL и пустых строк |

Переход RAW → MART происходит автоматически через **Materialized Views** (etl.sql) в момент вставки новых записей в RAW таблицы.

---

## Быстрый старт

### Локальная разработка (Docker Compose)

```bash
# 1. Поднять инфраструктуру
docker-compose up -d

# 2. Применить SQL схемы (строго в таком порядке)
cat scripts_sql/raw.sql        | curl -s -u default:password http://localhost:8123/ --data-binary @-
cat scripts_sql/mart.sql       | curl -s -u default:password http://localhost:8123/ --data-binary @-
cat scripts_sql/etl.sql        | curl -s -u default:password http://localhost:8123/ --data-binary @-
cat scripts_sql/monitoring.sql | curl -s -u default:password http://localhost:8123/ --data-binary @-

# 3. Установить Python-зависимости
pip install -r requirements.txt

# 4. Загрузить тестовые данные в MongoDB
python scripts/updateMongo.py

# 5. Запустить Kafka Producer (MongoDB → Kafka)
python scripts/kafkaProducer.py

# 6. Запустить Kafka Consumer в отдельном терминале (Kafka → ClickHouse RAW)
python scripts/kafkaConsumer.py

# 7. Запустить PySpark ETL вручную (MART → матрица признаков → S3)
python scripts/spark_etl.py
```

**Адреса сервисов после `docker-compose up`:**

| Сервис | Адрес | Логин |
|---|---|---|
| Grafana | http://localhost:3000 | admin / admin |
| ClickHouse HTTP | http://localhost:8123 | default / password |
| MongoDB | localhost:27017 | — |
| Kafka | localhost:9092 | — |

### Развёртывание в Kubernetes

```bash
# Порядок важен: сначала базовые сервисы, потом зависимые
kubectl apply -f Infrastucture/Clickhouse/
kubectl apply -f Infrastucture/Kafka/
kubectl apply -f Infrastucture/Grafana/
kubectl apply -f Infrastucture/Spark/
kubectl apply -f Infrastucture/Airflow/
```

**NodePort адреса в кластере:**

| Сервис | NodePort |
|---|---|
| Grafana | 30300 |
| Airflow Webserver | 30808 |
| Spark Jupyter | 30001 |
| ClickHouse HTTP | — (ClusterIP, доступен внутри кластера) |

---

## Структура проекта

```
RetailTask/
│
├── data/                          # Тестовые данные хранилища заказчика
│   ├── customers/                 # JSON-файлы покупателей (cus-XXXX.json)
│   ├── products/                  # JSON-файлы товаров (prd-XXXX.json)
│   ├── purchases/                 # JSON-файлы заказов (ord-XXXXX.json)
│   └── stores/                    # JSON-файлы магазинов (store-XXX.json)
│
├── scripts/                       # Python-скрипты пайплайна
│   ├── updateMongo.py             # Загрузка JSON из data/ в MongoDB
│   ├── kafkaProducer.py           # MongoDB → Kafka топики (LZ4, батчи по 1000)
│   ├── kafkaConsumer.py           # Kafka → ClickHouse RAW (flatten JSON, батчи по 500)
│   ├── alerts.py                  # Проверка дубликатов → Telegram-алерт при > 50%
│   └── spark_etl.py               # PySpark ETL: MART → матрица признаков → S3
│
├── scripts_sql/                   # SQL схемы и трансформации ClickHouse
│   ├── raw.sql                    # DDL: база pickcha_raw, 4 RAW таблицы
│   ├── mart.sql                   # DDL: база pickcha_mart, 4 MART таблицы
│   ├── etl.sql                    # Materialized Views RAW→MART + duplicate_check_log
│   └── monitoring.sql             # Таблицы kafka_message_log и duplicates_log
│
├── dags/                          # Airflow DAG-и
│   └── retail_etl_dag.py          # DAG retail_feature_matrix_etl (ежедневно в 10:00)
│
├── config/                        # Конфиги Grafana (provisioning)
│   ├── grafana_datasource.yml     # DataSource — ClickHouse
│   ├── grafana_dashboards.yml     # Провижининг пути к дашбордам
│   └── dashboards/
│       └── kafka_monitoring.json  # Дашборд мониторинга Kafka-сообщений
│
├── Infrastucture/                 # Kubernetes манифесты
│   ├── Clickhouse/                # Namespace, Deployment, Service, PVC, Secret, ConfigMap
│   ├── Kafka/                     # Namespace, Zookeeper, Kafka (Deployment + Service)
│   ├── Grafana/                   # Namespace, Deployment, Service, ConfigMap
│   ├── Spark/                     # Deployment + Service (Jupyter/PySpark, NodePort 30001)
│   └── Airflow/                   # Namespace, Deployment, Service, PVC, ConfigMap, Secret
│
├── docker-compose.yml             # Локальная инфраструктура (MongoDB, Kafka, ClickHouse, Grafana)
├── requirements.txt               # Python-зависимости
└── .env                           # Переменные окружения (Kafka, ClickHouse, S3, Telegram)
```

---

## Описание компонентов

### updateMongo.py
Генератор тестовых данных. Читает JSON-файлы из `data/` и вставляет документы в MongoDB (коллекции `customers`, `products`, `purchases`, `stores`). Поддерживает одиночные JSON-объекты, массивы и NDJSON.

### kafkaProducer.py
Экспортирует данные из MongoDB в Kafka. Для каждой коллекции создаёт топик `mongo_<collection>`. Использует LZ4-сжатие и асинхронную отправку; каждые 1000 сообщений выводит прогресс в лог.

### kafkaConsumer.py
Подписывается на все 4 топика. Для каждого входящего документа:
1. Разворачивает вложенную JSON-структуру в плоскую (nested → flat)
2. Вставляет в соответствующую RAW таблицу ClickHouse батчами по 500 записей
3. Записывает статус обработки (`processed` / `failed`) в `kafka_message_log` для Grafana

### alerts.py
Запрашивает `duplicate_check_log` в ClickHouse. Если доля дубликатов в любой RAW таблице превышает 50% — отправляет форматированный алерт в Telegram.

### spark_etl.py
PySpark ETL для построения аналитической витрины клиентов. Читает данные из ClickHouse через `clickhouse-driver`, создаёт Spark DataFrames, вычисляет 15 бинарных признаков покупательского поведения (парсинг `items_json`, временные окна, категорийные фильтры) и сохраняет результат в S3 через boto3.

### retail_etl_dag.py
Airflow DAG с расписанием `0 10 * * *`. Цепочка задач:
```
health_check  →  run_spark_etl  →  notify_telegram
```
При ошибке любой задачи автоматически отправляется Telegram-уведомление.

### scripts_sql/etl.sql
Materialized Views для автоматической трансформации RAW → MART при каждой вставке. Применяемые правила:
- `DISTINCT` — дедупликация строк
- `lower()` — приведение строк к нижнему регистру
- `!= '' AND IS NOT NULL` — отсев пустых и NULL значений
- Логические фильтры: цена > 0, сумма > 0, дата не в будущем

---

## Матрица признаков клиентов

Результат `spark_etl.py` — файл `analytic_result_YYYY-MM-DD.csv` в S3, одна строка на клиента, все признаки бинарные (0 / 1):

| # | Признак | Временное окно |
|---|---|---|
| 1 | `bought_milk_last_30d` | 30 дней |
| 2 | `bought_fruits_last_14d` | 14 дней |
| 3 | `not_bought_veggies_14d` | 14 дней |
| 4 | `recurrent_buyer` | > 2 покупок за 30 дней |
| 5 | `inactive_14_30` | Последняя покупка 14–30 дней назад |
| 6 | `new_customer` | Регистрация < 30 дней назад |
| 7 | `delivery_user` | Хотя бы 1 доставка за всё время |
| 8 | `organic_preference` | Хотя бы 1 органический продукт |
| 9 | `bulk_buyer` | Средняя корзина > 1000 ₽ |
| 10 | `low_cost_buyer` | Средняя корзина < 200 ₽ |
| 11 | `buys_bakery` | Хлеб/выпечка за всё время |
| 12 | `loyal_customer` | Карта лояльности + ≥ 3 покупки |
| 13 | `multicity_buyer` | Покупки в магазинах разных городов |
| 14 | `bought_meat_last_week` | Мясо/рыба/яйца за 7 дней |
| 15 | `night_shopper` | Покупки после 20:00 |

---

## Переменные окружения (.env)

| Переменная | Описание |
|---|---|
| `MONGO_URI` | URI подключения к MongoDB (`mongodb://host:27017/`) |
| `MONGO_DB` | Имя базы данных MongoDB |
| `KAFKA_BOOTSTRAP` | Адрес Kafka брокера (`host:9092`) |
| `CLICKHOUSE_HOST` | Хост ClickHouse |
| `CLICKHOUSE_PORT` | Порт ClickHouse native-протокол (9000) |
| `CLICKHOUSE_USER` | Пользователь ClickHouse |
| `CLICKHOUSE_PASSWORD` | Пароль ClickHouse |
| `TELEGRAM_BOT_TOKEN` | Токен Telegram-бота для алертов |
| `TELEGRAM_CHAT_ID` | ID чата/канала для алертов |
| `ENDPOINT` | URL S3-совместимого хранилища |
| `ACCESS_KEY_ID` | S3 Access Key |
| `SECRET_ACCESS_KEY` | S3 Secret Key |
| `BUCKET` | Имя S3-бакета для результатов ETL |
