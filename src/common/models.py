from datetime import datetime

from sqlalchemy import (
    Column,
    DateTime,
    Float,
    Integer,
    String,
    func,
)
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Base class for all SQLAlchemy models."""
    pass


class Part(Base):
    """Parts relation — stored at Site 1.

    Represents the catalog of parts available from suppliers.
    Join column: part_id (used in hash join with Inventory).
    """

    __tablename__ = "parts"

    part_id = Column(Integer, primary_key=True, autoincrement=False)
    part_name = Column(String(100), nullable=False)
    supplier_id = Column(Integer, nullable=False)
    category = Column(String(50), nullable=False)
    price = Column(Float, nullable=False)
    weight = Column(Float, nullable=True)
    created_at = Column(DateTime, default=func.now())

    def to_dict(self) -> dict:
        """Convert to dictionary for serialization and bucket shipping."""
        return {
            "part_id": self.part_id,
            "part_name": self.part_name,
            "supplier_id": self.supplier_id,
            "category": self.category,
            "price": self.price,
            "weight": self.weight,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class Inventory(Base):
    """Inventory relation — stored at Site 2.

    Represents the stock of parts across warehouses.
    Join column: part_id (references Parts.part_id).
    Multiple inventory records can exist for the same part_id
    (different warehouses) — this is what creates natural skew.
    """

    __tablename__ = "inventory"

    inventory_id = Column(Integer, primary_key=True, autoincrement=True)
    part_id = Column(Integer, nullable=False, index=True)
    warehouse_id = Column(Integer, nullable=False)
    quantity = Column(Integer, nullable=False, default=0)
    location = Column(String(100), nullable=True)
    last_updated = Column(DateTime, default=func.now(), onupdate=func.now())

    def to_dict(self) -> dict:
        """Convert to dictionary for serialization and bucket shipping."""
        return {
            "inventory_id": self.inventory_id,
            "part_id": self.part_id,
            "warehouse_id": self.warehouse_id,
            "quantity": self.quantity,
            "location": self.location,
            "last_updated": self.last_updated.isoformat() if self.last_updated else None,
        }
