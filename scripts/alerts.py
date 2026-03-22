#!/usr/bin/env python3
"""
Telegram Alert - отправка уведомлений о дубликатах в Telegram
"""

import os
import logging
from datetime import datetime
from clickhouse_driver import Client
import requests

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'clickhouse')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 9000))
TELEGRAM_TOKEN = os.getenv('TELEGRAM_BOT_TOKEN', 'YOUR_BOT_TOKEN')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID', 'YOUR_CHAT_ID')

class TelegramAlerter:
    def __init__(self, token, chat_id):
        self.token = token
        self.chat_id = chat_id
        self.base_url = f"https://api.telegram.org/bot{token}"

    def send_message(self, text):
        """Отправить сообщение в Telegram"""
        url = f"{self.base_url}/sendMessage"
        data = {
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": "HTML"
        }
        try:
            response = requests.post(url, json=data)
            if response.status_code == 200:
                logger.info("✓ Сообщение отправлено в Telegram")
                return True
            else:
                logger.error(f"✗ Ошибка отправки: {response.text}")
                return False
        except Exception as e:
            logger.error(f"✗ Ошибка: {e}")
            return False

class DuplicateMonitor:
    def __init__(self, clickhouse_host, clickhouse_port):
        self.client = Client(clickhouse_host, port=clickhouse_port)
        self.alerter = TelegramAlerter(TELEGRAM_TOKEN, TELEGRAM_CHAT_ID)

    def check_duplicates(self):
        """Проверить дубликаты в таблицах"""
        query = """
        SELECT
            table_name,
            total_records,
            duplicate_count,
            duplicate_percentage,
            check_time
        FROM pickcha_mart.duplicate_check_log
        WHERE duplicate_percentage > 50
        ORDER BY check_time DESC
        LIMIT 10
        """

        try:
            results = self.client.execute(query)

            if results:
                # Отправляем алерт
                message = "🚨 <b>Алерт: Обнаружены дубликаты в данных!</b>\n\n"

                for row in results:
                    table_name, total, duplicates, percentage, check_time = row
                    message += f"📊 <b>{table_name}</b>\n"
                    message += f"  • Всего записей: {total}\n"
                    message += f"  • Дубликатов: {duplicates}\n"
                    message += f"  • Процент: {percentage:.2f}%\n"
                    message += f"  • Время проверки: {check_time}\n\n"

                self.alerter.send_message(message)
                logger.warning(f"Найдены дубликаты > 50% в {len(results)} таблицах")
            else:
                logger.info("✓ Дубликатов не найдено или они < 50%")

        except Exception as e:
            logger.error(f"✗ Ошибка проверки дубликатов: {e}")

    def close(self):
        self.client.disconnect()

def main():
    monitor = DuplicateMonitor(CLICKHOUSE_HOST, CLICKHOUSE_PORT)
    monitor.check_duplicates()
    monitor.close()

if __name__ == "__main__":
    main()
