# Проверка работоспособности пайплайна

Полный путь данных: JSON → MongoDB → Kafka → ClickHouse RAW → ClickHouse MART → Grafana + Telegram

---

## Шаг 0. Подготовка

### 0.1 Настроить `.env`

Открыть файл `.env` и убедиться, что заполнены:

```
KAFKA_BOOTSTRAP=kafka:9092
CLICKHOUSE_HOST=clickhouse
CLICKHOUSE_PORT=9000
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=password
TELEGRAM_BOT_TOKEN=<токен бота>   # получить у @BotFather
TELEGRAM_CHAT_ID=<id чата>        # получить через @userinfobot
DATA_DIR=./data
```

> Если Telegram не нужен — оставить заглушки, `alerts.py` просто залогирует ошибку отправки.

### 0.2 Установить Python-зависимости

```bash
pip install pymongo kafka-python clickhouse-driver requests python-dotenv
```

> `requirements.txt` пустой — устанавливать вручную.

---

## Шаг 1. Поднять инфраструктуру

```bash
docker-compose up -d
```

Дождаться, пока все сервисы станут `healthy` (занимает ~30–60 секунд):

```bash
docker-compose ps
```

Ожидаемый результат — у всех сервисов статус `healthy` или `running`:

| Сервис | Порт |
|--------|------|
| mongo_db | localhost:27017 |
| kafka | localhost:9092 |
| pickcha_clickhouse | localhost:8123 (HTTP), 9000 (native) |
| retail_grafana | localhost:3000 |

**Проверить доступность ClickHouse:**

```bash
curl http://localhost:8123/ping
```

Ожидаемый ответ: `Ok.`

**Проверить доступность MongoDB:**

```bash
docker exec mongo_db mongosh --eval "db.runCommand('ping')"
```

Ожидаемый ответ: `{ ok: 1 }`

---

## Шаг 2. Загрузить данные в MongoDB

```bash
python scripts/updateMongo.py
```

Ожидаемый вывод: сообщения об успешной вставке документов в коллекции `customers`, `products`, `purchases`, `stores`.

**Проверить данные в MongoDB:**

```bash
docker exec mongo_db mongosh --eval "
  db = db.getSiblingDB('admin');
  ['customers','products','purchases','stores'].forEach(c => {
    print(c + ': ' + db[c].countDocuments() + ' docs')
  })
"
```

Все счётчики должны быть > 0.

---

## Шаг 3. Применить SQL-схемы в ClickHouse

Выполнять строго в указанном порядке через HTTP API.

### 3.1 RAW-слой

```bash
curl -u default:password http://localhost:8123/ --data-binary @scripts_sql/raw.sql
```

### 3.2 MART-слой

```bash
curl -u default:password http://localhost:8123/ --data-binary @scripts_sql/mart.sql
```

### 3.3 ETL (materialized views + таблица duplicate_check_log)

```bash
curl -u default:password http://localhost:8123/ --data-binary @scripts_sql/etl.sql
```

### 3.4 Monitoring-таблицы

```bash
curl -u default:password http://localhost:8123/ --data-binary @scripts_sql/monitoring.sql
```

**Проверить, что базы и таблицы созданы:**

```bash
curl -u default:password "http://localhost:8123/?query=SHOW+DATABASES"
```

Ожидаемый вывод включает: `pickcha_raw`, `pickcha_mart`.

```bash
curl -u default:password "http://localhost:8123/?query=SHOW+TABLES+FROM+pickcha_raw"
curl -u default:password "http://localhost:8123/?query=SHOW+TABLES+FROM+pickcha_mart"
```

`pickcha_raw` должен содержать: `stores_raw`, `products_raw`, `customers_raw`, `purchases_raw`, `kafka_message_log`, `duplicates_log`

`pickcha_mart` должен содержать: `stores_mart`, `products_mart`, `customers_mart`, `purchases_mart`, `duplicate_check_log` + 4 materialized view (`*_cleaning_mv`)

---

## Шаг 4. Запустить Kafka Producer

Читает MongoDB и отправляет данные в топики `mongo_customers`, `mongo_products`, `mongo_purchases`, `mongo_stores`.

```bash
python scripts/kafkaProducer.py
```

Ожидаемый вывод:

```
Processing collection: customers
[customers] Done, total sent: XXXX
Processing collection: products
...
All collections processed in X.XXs
```

**Проверить, что топики созданы и содержат сообщения:**

```bash
docker exec $(docker ps -qf "name=kafka") kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

Должны быть топики: `mongo_customers`, `mongo_products`, `mongo_purchases`, `mongo_stores`.

---

## Шаг 5. Запустить Kafka Consumer

Читает сообщения из Kafka и вставляет в `pickcha_raw.*`. Процесс долгоживущий — запускается в отдельном терминале.

```bash
python scripts/kafkaConsumer.py
```

Ожидаемый вывод в логах:

```
Consumer started. Topics: ['mongo_customers', 'mongo_products', 'mongo_purchases', 'mongo_stores']
[mongo_stores] flushed 500 rows
...
```

Дождаться, пока в логах прекратятся сообщения о flushed rows (~1–2 минуты). После этого Consumer можно остановить (`Ctrl+C`) — все данные уже в ClickHouse.

**Проверить, что данные попали в RAW:**

```bash
curl -u default:password "http://localhost:8123/?query=SELECT+table,+count()+FROM+system.parts+WHERE+database='pickcha_raw'+GROUP+BY+table"
```

Или поштучно:

```bash
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_raw.customers_raw"
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_raw.products_raw"
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_raw.purchases_raw"
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_raw.stores_raw"
```

Все счётчики должны быть > 0.

---

## Шаг 6. Проверить ETL (MART-слой)

Materialized views в `etl.sql` срабатывают автоматически при вставке в RAW. После шага 5 данные уже должны быть в MART.

```bash
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_mart.customers_mart"
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_mart.products_mart"
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_mart.purchases_mart"
curl -u default:password "http://localhost:8123/?query=SELECT+count()+FROM+pickcha_mart.stores_mart"
```

Счётчики MART будут меньше RAW — это норма: materialized views отфильтровывают невалидные и дублирующие записи.

**Проверить duplicate_check_log (заполняется при выполнении etl.sql):**

```bash
curl -u default:password "http://localhost:8123/?query=SELECT+*+FROM+pickcha_mart.duplicate_check_log+ORDER+BY+check_time+DESC+LIMIT+8"
```

---

## Шаг 7. Запустить мониторинг и Telegram-алерты

```bash
python scripts/alerts.py
```

Скрипт проверяет `pickcha_mart.duplicate_check_log` — если в каком-либо из RAW-срезов дублей > 50%, отправляет сообщение в Telegram.

Ожидаемый вывод (если дублей нет):

```
INFO - ✓ Дубликатов не найдено или они < 50%
```

Если Telegram настроен и есть дубли — придёт сообщение в чат.

---

## Шаг 8. Открыть Grafana

1. Перейти в браузере: [http://localhost:3000](http://localhost:3000)
2. Логин: `admin`, пароль: `admin`
3. Перейти в **Connections → Data sources** — убедиться, что источник ClickHouse подключён и показывает `Data source connected`
4. Перейти в **Dashboards** — открыть дашборды и убедиться, что отображаются данные из `pickcha_mart`

---

## Быстрая сводная проверка

```bash
# Количество записей на каждом слое
curl -u default:password "http://localhost:8123/?query=
SELECT 'customers_raw' AS t, count() FROM pickcha_raw.customers_raw
UNION ALL SELECT 'customers_mart', count() FROM pickcha_mart.customers_mart
UNION ALL SELECT 'products_raw',   count() FROM pickcha_raw.products_raw
UNION ALL SELECT 'products_mart',  count() FROM pickcha_mart.products_mart
UNION ALL SELECT 'stores_raw',     count() FROM pickcha_raw.stores_raw
UNION ALL SELECT 'stores_mart',    count() FROM pickcha_mart.stores_mart
UNION ALL SELECT 'purchases_raw',  count() FROM pickcha_raw.purchases_raw
UNION ALL SELECT 'purchases_mart', count() FROM pickcha_mart.purchases_mart
"
```

---

## Что делать при ошибках

| Проблема | Решение |
|----------|---------|
| `kafka: [Errno 111] Connection refused` | Kafka ещё не готова — подождать, повторить |
| `ClickHouse: Connection refused` | `docker-compose up -d clickhouse`, подождать `healthy` |
| `MongoClient connection error` | `docker-compose up -d mongo`, подождать `healthy` |
| MART таблицы пустые после Consumer | Materialized views должны быть созданы **до** вставки в RAW — пересоздать схему и запустить Consumer заново |
| `TELEGRAM_BOT_TOKEN` ошибка | Нормально если токен-заглушка, данные всё равно записаны в ClickHouse |
