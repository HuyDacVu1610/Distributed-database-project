"""
Usage:
    python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=uniform
    python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=zipf --skew-factor=2.0
    python scripts/generate_data.py --parts=10000 --inventory=50000 --skew=hotspot --hot-ratio=10
"""

import argparse
import csv
import os
import sys
from pathlib import Path

import numpy as np
from faker import Faker

fake = Faker()
Faker.seed(42)
np.random.seed(42)

# Categories and their weight ranges
CATEGORIES = [
    ("Fastener", 0.01, 2.0),
    ("Bearing", 0.5, 15.0),
    ("Gear", 1.0, 50.0),
    ("Seal", 0.05, 5.0),
    ("Spring", 0.1, 10.0),
    ("Valve", 2.0, 80.0),
    ("Pump", 5.0, 200.0),
    ("Motor", 10.0, 500.0),
    ("Sensor", 0.02, 3.0),
    ("Filter", 0.1, 8.0),
]

WAREHOUSES = [
    (1, "Warehouse A — Ho Chi Minh City"),
    (2, "Warehouse B — Ha Noi"),
    (3, "Warehouse C — Da Nang"),
    (4, "Warehouse D — Can Tho"),
    (5, "Warehouse E — Hai Phong"),
]


def generate_parts(num_parts: int) -> list[dict]:
    parts = []
    supplier_ids = list(range(101, 201))  # 100 suppliers

    for part_id in range(1, num_parts + 1):
        category, min_weight, max_weight = CATEGORIES[part_id % len(CATEGORIES)]
        parts.append({
            "part_id": part_id,
            "part_name": f"{category}-{fake.bothify('??##??').upper()}",
            "supplier_id": np.random.choice(supplier_ids),
            "category": category,
            "price": round(np.random.uniform(0.10, 500.00), 2),
            "weight": round(np.random.uniform(min_weight, max_weight), 2),
        })

    return parts


def _generate_part_id_distribution(
    num_parts: int,
    num_inventory: int,
    skew: str,
    skew_factor: float,
    hot_ratio: float,
) -> list[int]:
    if skew == "uniform":
        # Each part_id equally likely
        return np.random.randint(1, num_parts + 1, size=num_inventory).tolist()

    elif skew == "zipf":
        # Zipf distribution: P(k) ∝ 1/k^s
        # Higher skew_factor = more concentrated on low-rank part_ids
        ranks = np.arange(1, num_parts + 1)
        weights = 1.0 / np.power(ranks, skew_factor)
        weights /= weights.sum()
        return np.random.choice(ranks, size=num_inventory, p=weights).tolist()

    elif skew == "hotspot":
        # Make the hot key get a significant chunk of the inventory
        # e.g., hot_ratio=10.0 gives 50% of the dataset to the hotspot key
        hot_key = num_parts // 2  # Pick middle part_id as hotspot
        hot_count = int(num_inventory * (hot_ratio / 20.0))
        # Cap it at 90% of the inventory to ensure we still have remaining records
        hot_count = min(hot_count, int(num_inventory * 0.9))
        remaining = num_inventory - hot_count

        hot_records = [hot_key] * hot_count
        other_records = np.random.randint(1, num_parts + 1, size=remaining).tolist()

        result = hot_records + other_records
        np.random.shuffle(result)
        return result

    else:
        raise ValueError(f"Unknown skew type: {skew}. Use 'uniform', 'zipf', or 'hotspot'.")


def generate_inventory(
    num_parts: int,
    num_inventory: int,
    skew: str = "uniform",
    skew_factor: float = 1.0,
    hot_ratio: float = 10.0,
) -> list[dict]:
    part_ids = _generate_part_id_distribution(
        num_parts, num_inventory, skew, skew_factor, hot_ratio
    )

    inventory = []
    for i, part_id in enumerate(part_ids, start=1):
        wh_id, wh_location = WAREHOUSES[i % len(WAREHOUSES)]
        inventory.append({
            "inventory_id": i,
            "part_id": int(part_id),
            "warehouse_id": wh_id,
            "quantity": int(np.random.randint(1, 10000)),
            "location": f"Aisle {chr(65 + (i % 26))}-Rack {i % 50 + 1}",
        })

    return inventory


def save_to_csv(records: list[dict], filepath: str) -> None:
    """Save records to CSV file."""
    if not records:
        return

    path = Path(filepath)
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)

    print(f"  Saved {len(records)} records to {filepath}")


def main() -> None:
    """Main entry point for data generation."""
    parser = argparse.ArgumentParser(description="Generate synthetic data for Distributed Hash Join")
    parser.add_argument("--parts", type=int, default=10000, help="Number of parts records")
    parser.add_argument("--inventory", type=int, default=50000, help="Number of inventory records")
    parser.add_argument("--skew", type=str, default="uniform",
                        choices=["uniform", "zipf", "hotspot"],
                        help="Distribution type for inventory part_id references")
    parser.add_argument("--skew-factor", type=float, default=2.0,
                        help="Zipf exponent (higher = more skew)")
    parser.add_argument("--hot-ratio", type=float, default=10.0,
                        help="Hotspot ratio (hot key gets this many times more records)")
    parser.add_argument("--output-dir", type=str, default="data",
                        help="Output directory for CSV files")

    args = parser.parse_args()

    # Determine output directory
    base_dir = Path(args.output_dir)
    if args.skew != "uniform":
        base_dir = base_dir / "skewed" / f"{args.skew}_f{args.skew_factor}"

    print(f"=== Data Generation ===")
    print(f"Parts: {args.parts}, Inventory: {args.inventory}")
    print(f"Distribution: {args.skew}" +
          (f" (factor={args.skew_factor})" if args.skew == "zipf" else "") +
          (f" (ratio={args.hot_ratio})" if args.skew == "hotspot" else ""))
    print(f"Output: {base_dir}/")
    print()

    # Generate Parts
    print("Generating Parts...")
    parts = generate_parts(args.parts)
    save_to_csv(parts, str(base_dir / "parts.csv"))

    # Generate Inventory
    print("Generating Inventory...")
    inventory = generate_inventory(
        num_parts=args.parts,
        num_inventory=args.inventory,
        skew=args.skew,
        skew_factor=args.skew_factor,
        hot_ratio=args.hot_ratio,
    )
    save_to_csv(inventory, str(base_dir / "inventory.csv"))

    # Print distribution summary
    from collections import Counter
    part_id_counts = Counter(r["part_id"] for r in inventory)
    top_10 = part_id_counts.most_common(10)
    print(f"\nTop 10 most referenced part_ids:")
    for pid, count in top_10:
        print(f"  part_id={pid}: {count} inventory records ({count/len(inventory)*100:.1f}%)")

    print(f"\nTotal unique part_ids referenced: {len(part_id_counts)}")
    print("Done!")


if __name__ == "__main__":
    main()
