"""
SQL schema validation tests.
These run without a database — they check the SQL files themselves.
"""

import os
import re

import pytest

SQL_DIR = os.path.join(os.path.dirname(__file__), "..", "scripts_sql")


def read_sql(filename: str) -> str:
    path = os.path.join(SQL_DIR, filename)
    assert os.path.exists(path), f"SQL file not found: {path}"
    content = open(path, encoding="utf-8").read()
    assert content.strip(), f"SQL file is empty: {filename}"
    return content.upper()


# ─────────────────────────────────────────────────
# raw.sql
# ─────────────────────────────────────────────────

class TestRawSQL:
    def setup_method(self):
        self.sql = read_sql("raw.sql")

    def test_creates_pickcha_raw_database(self):
        assert "PICKCHA_RAW" in self.sql

    def test_creates_all_four_raw_tables(self):
        for table in ("STORES_RAW", "PRODUCTS_RAW", "CUSTOMERS_RAW", "PURCHASES_RAW"):
            assert table in self.sql, f"Expected table '{table}' not found in raw.sql"

    def test_uses_mergetree_engine(self):
        assert "MERGETREE" in self.sql

    def test_has_loaded_at_column(self):
        assert "LOADED_AT" in self.sql

    def test_partitioned_by_month(self):
        assert "TOYYYYMM" in self.sql


# ─────────────────────────────────────────────────
# mart.sql
# ─────────────────────────────────────────────────

class TestMartSQL:
    def setup_method(self):
        self.sql = read_sql("mart.sql")

    def test_creates_pickcha_mart_database(self):
        # Guard against the known typo "pickha_mart" (CLAUDE.md known issue)
        assert "PICKCHA_MART" in self.sql, (
            "mart.sql must create 'pickcha_mart' database (check for typo 'pickha_mart')"
        )

    def test_no_typo_pickha_mart(self):
        assert "PICKHA_MART" not in self.sql, (
            "Typo 'pickha_mart' found in mart.sql — should be 'pickcha_mart'"
        )

    def test_creates_all_four_mart_tables(self):
        for table in ("STORES_MART", "PRODUCTS_MART", "CUSTOMERS_MART", "PURCHASES_MART"):
            assert table in self.sql, f"Expected table '{table}' not found in mart.sql"

    def test_has_processed_at_column(self):
        assert "PROCESSED_AT" in self.sql


# ─────────────────────────────────────────────────
# etl.sql
# ─────────────────────────────────────────────────

class TestETLSQL:
    def setup_method(self):
        self.sql = read_sql("etl.sql")

    def test_creates_materialized_views(self):
        assert "MATERIALIZED VIEW" in self.sql

    def test_all_four_mv_present(self):
        for mv in (
            "STORES_CLEANING_MV",
            "PRODUCTS_CLEANING_MV",
            "CUSTOMERS_CLEANING_MV",
            "PURCHASES_CLEANING_MV",
        ):
            assert mv in self.sql, f"Expected materialized view '{mv}' not found in etl.sql"

    def test_reads_from_raw(self):
        assert "PICKCHA_RAW" in self.sql

    def test_writes_to_mart(self):
        assert "PICKCHA_MART" in self.sql

    def test_deduplication_with_distinct(self):
        assert "DISTINCT" in self.sql

    def test_creates_duplicate_check_log(self):
        assert "DUPLICATE_CHECK_LOG" in self.sql

    def test_price_validation(self):
        assert "PRICE > 0" in self.sql

    def test_future_date_rejection(self):
        assert "TODAY()" in self.sql or "NOW()" in self.sql


# ─────────────────────────────────────────────────
# monitoring.sql
# ─────────────────────────────────────────────────

class TestMonitoringSQL:
    def setup_method(self):
        self.sql = read_sql("monitoring.sql")

    def test_creates_kafka_message_log(self):
        assert "KAFKA_MESSAGE_LOG" in self.sql

    def test_kafka_log_has_status_field(self):
        assert "STATUS" in self.sql

    def test_kafka_log_has_topic_field(self):
        assert "TOPIC" in self.sql

    def test_uses_mergetree_engine(self):
        assert "MERGETREE" in self.sql
