from pymongo import MongoClient
from pathlib import Path
import json
import sys

client = MongoClient("mongodb://localhost:27017/")
# Используйте вашу БД, а не "admin", если нужно
db = client["admin"]

DATA_ROOT = Path("data")
COLLECTIONS = ("customers", "products", "purchases", "stores")

for name in COLLECTIONS:
    folder = DATA_ROOT / name
    if not folder.exists():
        print(f"Folder not found: {folder}")
        continue

    files = sorted(folder.glob("*.json"))
    if not files:
        print(f"No json files in {folder}")
        continue

    for fp in files:
        try:
            text = fp.read_text(encoding="utf-8").strip()
            if not text:
                print(f"Empty file {fp}")
                continue

            # Попытка считать как JSON (массив или объект)
            try:
                data = json.loads(text)
            except json.JSONDecodeError:
                # Попробуем ndjson (один JSON-объект на строку)
                docs = []
                for line in text.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    docs.append(json.loads(line))
                if docs:
                    res = db[name].insert_many(docs)
                    print(f"Inserted {len(res.inserted_ids)} docs from (ndjson) {fp} -> {name}")
                else:
                    print(f"Can't decode JSON in {fp}")
                continue

            # Если json.loads вернул dict -> insert_one
            if isinstance(data, dict):
                res = db[name].insert_one(data)
                print(f"Inserted 1 doc from {fp} -> {name}")
            elif isinstance(data, list):
                if not data:
                    print(f"No documents in list in {fp}")
                    continue
                res = db[name].insert_many(data)
                print(f"Inserted {len(res.inserted_ids)} docs from {fp} -> {name}")
            else:
                print(f"Unexpected JSON top-level type {type(data)} in {fp}")

        except Exception as e:
            print(f"Error processing {fp}: {e}", file=sys.stderr)



