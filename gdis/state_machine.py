
"""Deterministic inventory state machine."""

import hashlib
import json

from . import messages


class StateMachine:
    def __init__(self):
        self.stock: dict[str, int] = {}
        self.orders: dict[str, dict] = {}
        self.requests: dict[str, dict] = {}

    def apply(self, entry: dict) -> dict:
        """Apply a committed log entry to the inventory."""

        cmd = entry["cmd"]

        if cmd == messages.CMD_BUY:
            return self._buy(entry)

        if cmd == messages.CMD_CANCEL:
            return self._cancel(entry)

        if cmd == messages.CMD_ADD_STOCK:
            return self._add_stock(entry)

        if cmd in (messages.CMD_NOOP, messages.CMD_CONFIG):
            return {"status": messages.STATUS_OK}

        raise ValueError(f"Unknown command: {cmd}")

    @staticmethod
    def _validate_qty(qty: int) -> None:
        if type(qty) is not int or qty < 1:
            raise ValueError("Quantity must be a positive integer")

    def _buy(self, entry: dict) -> dict:
        """Purchase stock, at most once per order ID."""

        order_id = entry["order_id"]
        sku = entry["sku"]
        qty = entry["qty"]

        self._validate_qty(qty)

        # [DESIGN:DEDUP]
        if order_id in self.orders:
            return {
                "status": self.orders[order_id]["buy_status"],
                "duplicate": True,
            }

        available = self.stock.get(sku, 0)

        # [DESIGN:INVENTORY_CONSISTENCY]
        if available >= qty:
            self.stock[sku] = available - qty
            status = messages.STATUS_OK
            order_status = "CONFIRMED"
        else:
            status = messages.STATUS_OUT_OF_STOCK
            order_status = "REJECTED"

        self.orders[order_id] = {
            "sku": sku,
            "qty": qty,
            "status": order_status,
            "buy_status": status,
        }

        return {
            "status": status,
            "duplicate": False,
        }

    def _cancel(self, entry: dict) -> dict:
        """Restore stock for a confirmed order exactly once."""

        order_id = entry["order_id"]
        order = self.orders.get(order_id)

        if order is None or order["status"] == "REJECTED":
            return {"status": messages.STATUS_NOT_FOUND}

        # [DESIGN:CANCEL]
        if order["status"] == "CANCELLED":
            return {"status": messages.STATUS_ALREADY_CANCELLED}

        sku = order["sku"]
        qty = order["qty"]

        self.stock[sku] = self.stock.get(sku, 0) + qty
        order["status"] = "CANCELLED"

        return {"status": messages.STATUS_OK}

    def _add_stock(self, entry: dict) -> dict:
        """Add stock, at most once per request ID."""

        request_id = entry["request_id"]
        sku = entry["sku"]
        qty = entry["qty"]

        self._validate_qty(qty)

        # [DESIGN:DEDUP]
        if request_id in self.requests:
            return {
                "status": self.requests[request_id]["status"],
                "duplicate": True,
            }

        self.stock[sku] = self.stock.get(sku, 0) + qty

        self.requests[request_id] = {
            "sku": sku,
            "qty": qty,
            "status": messages.STATUS_OK,
        }

        return {
            "status": messages.STATUS_OK,
            "duplicate": False,
        }

    def get(self, sku: str) -> int | None:
        """Return the current stock of a product."""

        return self.stock.get(sku)

    def state_hash(self) -> str:
        """Return a deterministic hash of the complete state."""

        # [DESIGN:STATE_HASH]
        state = {
            "stock": self.stock,
            "orders": self.orders,
            "requests": self.requests,
        }

        serialized = json.dumps(
            state,
            sort_keys=True,
            separators=(",", ":"),
        )

        return hashlib.sha256(
            serialized.encode("utf-8")
        ).hexdigest()
