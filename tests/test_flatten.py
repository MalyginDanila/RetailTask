"""
Unit tests for the flatten helper functions in kafkaConsumer.py.
Each function must:
  - Accept a raw MongoDB document (dict with nested objects)
  - Return a flat dict with correct types (str / int / float / list)
  - Handle missing or None fields gracefully (no KeyError / TypeError)
"""

import json

import pytest

from kafkaConsumer import (
    flatten_customer,
    flatten_product,
    flatten_purchase,
    flatten_store,
)


# ─────────────────────────────────────────────────
# flatten_customer
# ─────────────────────────────────────────────────

FULL_CUSTOMER = {
    "customer_id": "C001",
    "first_name": "Ivan",
    "last_name": "Petrov",
    "email": "ivan@example.com",
    "phone": "+79990001122",
    "birth_date": "1990-05-20",
    "gender": "male",
    "registration_date": "2021-01-15",
    "is_loyalty_member": True,
    "loyalty_card_number": "LC-9999",
    "purchase_location": {"store_id": "S10", "city": "Moscow"},
    "delivery_address": {
        "city": "Moscow",
        "street": "Lenina",
        "house": "12",
        "apartment": "3",
    },
    "preferences": {
        "preferred_language": "ru",
        "preferred_payment_method": "card",
        "receive_promotions": True,
    },
}


class TestFlattenCustomer:
    def test_all_fields_present(self):
        r = flatten_customer(FULL_CUSTOMER)
        assert r["customer_id"] == "C001"
        assert r["first_name"] == "Ivan"
        assert r["last_name"] == "Petrov"
        assert r["email"] == "ivan@example.com"
        assert r["birth_date"] == "1990-05-20"
        assert r["gender"] == "male"

    def test_bool_converted_to_int(self):
        r = flatten_customer(FULL_CUSTOMER)
        assert r["is_loyalty_member"] == 1
        assert r["receive_promotions"] == 1

    def test_nested_purchase_location(self):
        r = flatten_customer(FULL_CUSTOMER)
        assert r["purchase_location_store_id"] == "S10"
        assert r["purchase_location_city"] == "Moscow"

    def test_nested_delivery_address(self):
        r = flatten_customer(FULL_CUSTOMER)
        assert r["delivery_address_city"] == "Moscow"
        assert r["delivery_address_street"] == "Lenina"
        assert r["delivery_address_house"] == "12"
        assert r["delivery_address_apartment"] == "3"

    def test_nested_preferences(self):
        r = flatten_customer(FULL_CUSTOMER)
        assert r["preferred_language"] == "ru"
        assert r["preferred_payment_method"] == "card"

    def test_missing_nested_objects_use_defaults(self):
        doc = {"customer_id": "C002", "first_name": "Anna", "last_name": "Ivanova"}
        r = flatten_customer(doc)
        assert r["purchase_location_store_id"] == ""
        assert r["delivery_address_city"] == ""
        assert r["preferred_language"] == ""
        assert r["is_loyalty_member"] == 0
        assert r["receive_promotions"] == 0

    def test_output_is_dict_of_scalars(self):
        r = flatten_customer(FULL_CUSTOMER)
        for key, value in r.items():
            assert isinstance(value, (str, int, float)), (
                f"Field '{key}' has unexpected type {type(value)}"
            )

    def test_all_expected_keys_present(self):
        r = flatten_customer(FULL_CUSTOMER)
        expected_keys = {
            "customer_id", "first_name", "last_name", "email", "phone",
            "birth_date", "gender", "registration_date", "is_loyalty_member",
            "loyalty_card_number", "purchase_location_store_id",
            "purchase_location_city", "delivery_address_city",
            "delivery_address_street", "delivery_address_house",
            "delivery_address_apartment", "preferred_language",
            "preferred_payment_method", "receive_promotions",
        }
        assert expected_keys == set(r.keys())


# ─────────────────────────────────────────────────
# flatten_product
# ─────────────────────────────────────────────────

FULL_PRODUCT = {
    "product_id": "P1001",
    "name": "Молоко 3.2%",
    "group_name": "Молочные",
    "description": "Пастеризованное молоко",
    "kbju": {"calories": 60, "protein": 3.2, "fat": 3.2, "carbohydrates": 4.8},
    "price": 89.90,
    "unit": "л",
    "origin_country": "Россия",
    "expiry_days": 7,
    "is_organic": False,
    "barcode": "4601001234567",
    "manufacturer": {
        "name": "МолПром",
        "country": "Россия",
        "website": "molprom.ru",
        "inn": "7700000001",
    },
}


class TestFlattenProduct:
    def test_basic_fields(self):
        r = flatten_product(FULL_PRODUCT)
        assert r["product_id"] == "P1001"
        assert r["name"] == "Молоко 3.2%"
        assert r["group_name"] == "Молочные"
        assert r["barcode"] == "4601001234567"

    def test_kbju_extracted(self):
        r = flatten_product(FULL_PRODUCT)
        assert r["calories"] == 60
        assert abs(r["protein"] - 3.2) < 0.01
        assert abs(r["fat"] - 3.2) < 0.01
        assert abs(r["carbohydrates"] - 4.8) < 0.01

    def test_price_is_float(self):
        r = flatten_product(FULL_PRODUCT)
        assert isinstance(r["price"], float)
        assert r["price"] > 0

    def test_bool_is_int(self):
        r = flatten_product(FULL_PRODUCT)
        assert r["is_organic"] == 0

    def test_manufacturer_nested(self):
        r = flatten_product(FULL_PRODUCT)
        assert r["manufacturer_name"] == "МолПром"
        assert r["manufacturer_country"] == "Россия"
        assert r["manufacturer_inn"] == "7700000001"

    def test_missing_kbju_defaults_to_zero(self):
        doc = {"product_id": "P2", "name": "Хлеб", "price": 50.0}
        r = flatten_product(doc)
        assert r["calories"] == 0
        assert r["protein"] == 0.0

    def test_product_id_fallback_to_id_field(self):
        doc = {"id": "P999", "name": "Тест", "price": 10.0}
        r = flatten_product(doc)
        assert r["product_id"] == "P999"

    def test_all_expected_keys_present(self):
        r = flatten_product(FULL_PRODUCT)
        expected_keys = {
            "product_id", "name", "group_name", "description", "calories",
            "protein", "fat", "carbohydrates", "price", "unit", "origin_country",
            "expiry_days", "is_organic", "barcode", "manufacturer_name",
            "manufacturer_country", "manufacturer_website", "manufacturer_inn",
        }
        assert expected_keys == set(r.keys())


# ─────────────────────────────────────────────────
# flatten_store
# ─────────────────────────────────────────────────

FULL_STORE = {
    "store_id": "S001",
    "store_name": "Пятёрочка Ленина",
    "store_network": "Пятёрочка",
    "store_type_description": "Супермаркет",
    "type": "supermarket",
    "categories": ["овощи", "молочные", "мясо"],
    "manager": {"name": "Сидоров А.А.", "phone": "+79991234567", "email": "mgr@store.ru"},
    "location": {
        "country": "Россия",
        "city": "Москва",
        "street": "Ленина",
        "house": "5",
        "postal_code": "101000",
        "coordinates": {"latitude": 55.75, "longitude": 37.61},
    },
    "opening_hours": {"mon_fri": "08:00-22:00", "sat": "09:00-21:00", "sun": "10:00-20:00"},
    "accepts_online_orders": True,
    "delivery_available": True,
    "warehouse_connected": False,
    "last_inventory_date": "2024-12-01",
}


class TestFlattenStore:
    def test_basic_fields(self):
        r = flatten_store(FULL_STORE)
        assert r["store_id"] == "S001"
        assert r["store_name"] == "Пятёрочка Ленина"
        assert r["store_network"] == "Пятёрочка"

    def test_categories_is_list(self):
        r = flatten_store(FULL_STORE)
        assert isinstance(r["categories"], list)
        assert "овощи" in r["categories"]

    def test_manager_nested(self):
        r = flatten_store(FULL_STORE)
        assert r["manager_name"] == "Сидоров А.А."
        assert r["manager_email"] == "mgr@store.ru"

    def test_location_nested(self):
        r = flatten_store(FULL_STORE)
        assert r["location_city"] == "Москва"
        assert r["location_postal_code"] == "101000"
        assert abs(r["location_latitude"] - 55.75) < 0.001
        assert abs(r["location_longitude"] - 37.61) < 0.001

    def test_opening_hours_nested(self):
        r = flatten_store(FULL_STORE)
        assert r["opening_hours_mon_fri"] == "08:00-22:00"
        assert r["opening_hours_sat"] == "09:00-21:00"

    def test_bool_flags_converted_to_int(self):
        r = flatten_store(FULL_STORE)
        assert r["accepts_online_orders"] == 1
        assert r["delivery_available"] == 1
        assert r["warehouse_connected"] == 0

    def test_missing_coordinates_default_to_zero(self):
        doc = {"store_id": "S99", "location": {"city": "Казань"}}
        r = flatten_store(doc)
        assert r["location_latitude"] == 0.0
        assert r["location_longitude"] == 0.0

    def test_all_expected_keys_present(self):
        r = flatten_store(FULL_STORE)
        expected_keys = {
            "store_id", "store_name", "store_network", "store_type_description",
            "type", "categories", "manager_name", "manager_phone", "manager_email",
            "location_country", "location_city", "location_street", "location_house",
            "location_postal_code", "location_latitude", "location_longitude",
            "opening_hours_mon_fri", "opening_hours_sat", "opening_hours_sun",
            "accepts_online_orders", "delivery_available", "warehouse_connected",
            "last_inventory_date",
        }
        assert expected_keys == set(r.keys())


# ─────────────────────────────────────────────────
# flatten_purchase
# ─────────────────────────────────────────────────

FULL_PURCHASE = {
    "purchase_id": "PUR-001",
    "customer": {"customer_id": "C001"},
    "store": {"store_id": "S001"},
    "items": [
        {"product_id": "P1001", "name": "Молоко", "quantity": 2, "price_per_unit": 89.9, "total_price": 179.8},
        {"product_id": "P1002", "name": "Хлеб", "quantity": 1, "price_per_unit": 45.0, "total_price": 45.0},
    ],
    "total_amount": 224.8,
    "payment_method": "card",
    "is_delivery": False,
    "purchase_datetime": "2024-03-15T14:30:00Z",
}


class TestFlattenPurchase:
    def test_basic_fields(self):
        r = flatten_purchase(FULL_PURCHASE)
        assert r["purchase_id"] == "PUR-001"
        assert r["payment_method"] == "card"
        assert abs(r["total_amount"] - 224.8) < 0.01

    def test_customer_id_from_nested(self):
        r = flatten_purchase(FULL_PURCHASE)
        assert r["customer_id"] == "C001"

    def test_store_id_from_nested(self):
        r = flatten_purchase(FULL_PURCHASE)
        assert r["store_id"] == "S001"

    def test_items_serialized_to_json_string(self):
        r = flatten_purchase(FULL_PURCHASE)
        assert isinstance(r["items_json"], str)
        items = json.loads(r["items_json"])
        assert isinstance(items, list)
        assert len(items) == 2
        assert items[0]["product_id"] == "P1001"

    def test_bool_is_delivery_converted_to_int(self):
        r = flatten_purchase(FULL_PURCHASE)
        assert r["is_delivery"] == 0

    def test_customer_id_fallback_to_top_level(self):
        doc = {
            "purchase_id": "PUR-999",
            "customer_id": "C_DIRECT",  # no nested customer object
            "store_id": "S_DIRECT",
            "total_amount": 100.0,
        }
        r = flatten_purchase(doc)
        assert r["customer_id"] == "C_DIRECT"
        assert r["store_id"] == "S_DIRECT"

    def test_empty_items_serializes_to_empty_list(self):
        doc = {**FULL_PURCHASE, "items": []}
        r = flatten_purchase(doc)
        assert r["items_json"] == "[]"

    def test_all_expected_keys_present(self):
        r = flatten_purchase(FULL_PURCHASE)
        expected_keys = {
            "purchase_id", "customer_id", "store_id", "items_json",
            "total_amount", "payment_method", "is_delivery", "purchase_datetime",
        }
        assert expected_keys == set(r.keys())


# ─────────────────────────────────────────────────
# Cross-cutting: tuple conversion (used in consumer batch)
# ─────────────────────────────────────────────────

class TestTupleConversion:
    """
    kafkaConsumer.py appends `tuple(row.values())` to batches.
    Verify this does not raise for any flatten function.
    """

    def test_customer_to_tuple(self):
        row = flatten_customer(FULL_CUSTOMER)
        t = tuple(row.values())
        assert len(t) == 19

    def test_product_to_tuple(self):
        row = flatten_product(FULL_PRODUCT)
        t = tuple(row.values())
        assert len(t) == 18

    def test_store_to_tuple(self):
        row = flatten_store(FULL_STORE)
        t = tuple(row.values())
        assert len(t) == 23

    def test_purchase_to_tuple(self):
        row = flatten_purchase(FULL_PURCHASE)
        t = tuple(row.values())
        assert len(t) == 8
