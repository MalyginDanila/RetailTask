from pymongo import MongoClient
from kafka import KafkaProducer
from dotenv import load_dotenv
import json
import time
import os

load_dotenv()

# Настройки
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017/')
DB_NAME = os.getenv('MONGO_DB', 'admin')
COLLECTIONS = ["customers", "products", "purchases", "stores"]
KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
TOPIC_PREFIX = "mongo_"

# Kafka producer — сериализуем JSON, конвертируем ObjectId/datetime в строку
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    acks='all',
    compression_type='lz4',
    linger_ms=5,
    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8') if k is not None else None
)

# MongoDB клиент
client = MongoClient(MONGO_URI)
db = client[DB_NAME]

def send_collection(col_name):
    col = db[col_name]
    topic = TOPIC_PREFIX + col_name

    # Сортировка по _id для детерминированного экспорта
    cursor = col.find({}, no_cursor_timeout=True).sort("_id", 1)
    try:
        count = 0
        for doc in cursor:
            key = str(doc.get("_id")) if "_id" in doc else None
            # Отправляем асинхронно; не делаем future.get() на каждую запись (медленно)
            producer.send(topic, key=key, value=doc)
            count += 1
            if count % 1000 == 0:
                print(f"[{col_name}] Sent {count} messages...")
        print(f"[{col_name}] Done, total sent: {count}")
    finally:
        cursor.close()

def main():
    start = time.time()
    for col_name in COLLECTIONS:
        print("Processing collection:", col_name)
        send_collection(col_name)
    # Убедиться, что все сообщения отправлены
    producer.flush()
    producer.close()
    print("All collections processed in {:.2f}s".format(time.time() - start))

if __name__ == "__main__":
    main()
