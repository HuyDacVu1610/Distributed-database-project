"""Shared test fixtures for Distributed Hash Join tests."""

import pytest


@pytest.fixture
def sample_parts_data() -> list[dict]:
    """Small sample of Parts records for unit testing."""
    return [
        {"part_id": 1, "part_name": "Bolt M8", "supplier_id": 101, "category": "Fastener", "price": 0.50},
        {"part_id": 2, "part_name": "Nut M8", "supplier_id": 101, "category": "Fastener", "price": 0.30},
        {"part_id": 3, "part_name": "Washer M8", "supplier_id": 102, "category": "Fastener", "price": 0.10},
        {"part_id": 4, "part_name": "Bearing 6205", "supplier_id": 201, "category": "Bearing", "price": 12.50},
        {"part_id": 5, "part_name": "Gear 32T", "supplier_id": 301, "category": "Gear", "price": 45.00},
    ]


@pytest.fixture
def sample_inventory_data() -> list[dict]:
    """Small sample of Inventory records for unit testing."""
    return [
        {"inventory_id": 1, "part_id": 1, "warehouse_id": 1, "quantity": 500, "location": "Aisle A"},
        {"inventory_id": 2, "part_id": 1, "warehouse_id": 2, "quantity": 300, "location": "Aisle B"},
        {"inventory_id": 3, "part_id": 2, "warehouse_id": 1, "quantity": 1000, "location": "Aisle A"},
        {"inventory_id": 4, "part_id": 3, "warehouse_id": 1, "quantity": 2000, "location": "Aisle C"},
        {"inventory_id": 5, "part_id": 4, "warehouse_id": 2, "quantity": 50, "location": "Aisle D"},
        {"inventory_id": 6, "part_id": 5, "warehouse_id": 1, "quantity": 20, "location": "Aisle E"},
        {"inventory_id": 7, "part_id": 1, "warehouse_id": 3, "quantity": 150, "location": "Aisle A"},
    ]
