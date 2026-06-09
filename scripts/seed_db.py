"""
Usage:
    # Seed with default data (data/parts.csv, data/inventory.csv)
    python scripts/seed_db.py

    # Seed with skewed data
    python scripts/seed_db.py --data-dir=data/skewed/zipf_f2.0

    # Seed with specific connection (local dev without Docker)
    python scripts/seed_db.py --site1-url="mysql+pymysql://root:pass@localhost:3307/parts_db" \
                              --site2-url="mysql+pymysql://root:pass@localhost:3308/inventory_db"
"""

import argparse
import csv
import os
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from src.common.models import Base, Inventory, Part


def get_default_url(site: str) -> str:
    """Build default MySQL URL from environment variables."""
    if site == "site1":
        host = os.getenv("MYSQL_SITE1_HOST", "localhost")
        port = os.getenv("MYSQL_SITE1_PORT", "3307")
        user = os.getenv("MYSQL_SITE1_USER", "site1_user")
        password = os.getenv("MYSQL_SITE1_PASSWORD", "site1_pass_2024")
        database = os.getenv("MYSQL_SITE1_DATABASE", "parts_db")
    else:
        host = os.getenv("MYSQL_SITE2_HOST", "localhost")
        port = os.getenv("MYSQL_SITE2_PORT", "3308")
        user = os.getenv("MYSQL_SITE2_USER", "site2_user")
        password = os.getenv("MYSQL_SITE2_PASSWORD", "site2_pass_2024")
        database = os.getenv("MYSQL_SITE2_DATABASE", "inventory_db")

    return f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}"


def seed_parts(engine, csv_path: str) -> int:
    """Load parts data from CSV into the database.

    Args:
        engine: SQLAlchemy engine connected to Site 1's database.
        csv_path: Path to parts.csv file.

    Returns:
        Number of records inserted.
    """
    # Create tables
    Base.metadata.create_all(engine)

    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        records = list(reader)

    with Session(engine) as session:
        # Clear existing data
        session.execute(text("DELETE FROM parts"))
        session.commit()

        # Insert in batches
        batch_size = 1000
        for i in range(0, len(records), batch_size):
            batch = records[i : i + batch_size]
            parts = [
                Part(
                    part_id=int(r["part_id"]),
                    part_name=r["part_name"],
                    supplier_id=int(r["supplier_id"]),
                    category=r["category"],
                    price=float(r["price"]),
                    weight=float(r["weight"]) if r.get("weight") else None,
                )
                for r in batch
            ]
            session.add_all(parts)
            session.commit()
            print(f"  Parts: inserted {min(i + batch_size, len(records))}/{len(records)}")

    return len(records)


def seed_inventory(engine, csv_path: str) -> int:
    """Load inventory data from CSV into the database.

    Args:
        engine: SQLAlchemy engine connected to Site 2's database.
        csv_path: Path to inventory.csv file.

    Returns:
        Number of records inserted.
    """
    Base.metadata.create_all(engine)

    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        records = list(reader)

    with Session(engine) as session:
        # Clear existing data
        session.execute(text("DELETE FROM inventory"))
        session.commit()

        batch_size = 1000
        for i in range(0, len(records), batch_size):
            batch = records[i : i + batch_size]
            items = [
                Inventory(
                    inventory_id=int(r["inventory_id"]),
                    part_id=int(r["part_id"]),
                    warehouse_id=int(r["warehouse_id"]),
                    quantity=int(r["quantity"]),
                    location=r.get("location", ""),
                )
                for r in batch
            ]
            session.add_all(items)
            session.commit()
            print(f"  Inventory: inserted {min(i + batch_size, len(records))}/{len(records)}")

    return len(records)


def main() -> None:
    """Main entry point for database seeding."""
    parser = argparse.ArgumentParser(description="Seed MySQL databases with CSV data")
    parser.add_argument("--data-dir", type=str, default="data",
                        help="Directory containing parts.csv and inventory.csv")
    parser.add_argument("--site1-url", type=str, default=None,
                        help="SQLAlchemy URL for Site 1 database")
    parser.add_argument("--site2-url", type=str, default=None,
                        help="SQLAlchemy URL for Site 2 database")

    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    parts_csv = data_dir / "parts.csv"
    inventory_csv = data_dir / "inventory.csv"

    if not parts_csv.exists():
        print(f"Error: {parts_csv} not found. Run generate_data.py first.")
        sys.exit(1)
    if not inventory_csv.exists():
        print(f"Error: {inventory_csv} not found. Run generate_data.py first.")
        sys.exit(1)

    print("=== Database Seeding ===")

    # Site 1: Parts
    site1_url = args.site1_url or get_default_url("site1")
    print(f"\nSeeding Site 1 (Parts)...")
    print(f"  URL: {site1_url.split('@')[1] if '@' in site1_url else site1_url}")
    engine1 = create_engine(site1_url)
    count1 = seed_parts(engine1, str(parts_csv))
    print(f"  ✅ {count1} parts records loaded")

    # Site 2: Inventory
    site2_url = args.site2_url or get_default_url("site2")
    print(f"\nSeeding Site 2 (Inventory)...")
    print(f"  URL: {site2_url.split('@')[1] if '@' in site2_url else site2_url}")
    engine2 = create_engine(site2_url)
    count2 = seed_inventory(engine2, str(inventory_csv))
    print(f"  ✅ {count2} inventory records loaded")

    print(f"\nDone! Total: {count1 + count2} records across 2 sites")


if __name__ == "__main__":
    main()
