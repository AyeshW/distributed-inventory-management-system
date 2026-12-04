
import pytest

from gdis.state_machine import StateMachine


@pytest.fixture
def sm():
    return StateMachine()


def add_stock(sm, request_id="r1", sku="X", qty=10):
    return sm.apply({
        "cmd": "ADD_STOCK",
        "request_id": request_id,
        "sku": sku,
        "qty": qty,
    })


def buy(sm, order_id="o1", sku="X", qty=1):
    return sm.apply({
        "cmd": "BUY",
        "order_id": order_id,
        "sku": sku,
        "qty": qty,
    })


def cancel(sm, order_id="o1"):
    return sm.apply({
        "cmd": "CANCEL",
        "order_id": order_id,
    })


def test_initial_state(sm):
    assert sm.stock == {}
    assert sm.orders == {}
    assert sm.requests == {}


def test_add_stock(sm):
    result = add_stock(sm)
    assert result["status"] == "OK"
    assert result["duplicate"] is False
    assert sm.get("X") == 10


def test_add_stock_duplicate(sm):
    add_stock(sm)
    result = add_stock(sm)

    assert result["status"] == "OK"
    assert result["duplicate"] is True
    assert sm.get("X") == 10


def test_multiple_stock_additions(sm):
    add_stock(sm, request_id="r1", qty=10)
    add_stock(sm, request_id="r2", qty=5)

    assert sm.get("X") == 15


def test_successful_buy(sm):
    add_stock(sm)
    result = buy(sm, qty=3)

    assert result["status"] == "OK"
    assert result["duplicate"] is False
    assert sm.get("X") == 7


def test_insufficient_stock(sm):
    add_stock(sm)
    result = buy(sm, qty=11)

    assert result["status"] == "OUT_OF_STOCK"
    assert sm.get("X") == 10


def test_buy_unknown_product(sm):
    result = buy(sm, sku="UNKNOWN")

    assert result["status"] == "OUT_OF_STOCK"


def test_duplicate_buy(sm):
    add_stock(sm)
    buy(sm, qty=3)
    result = buy(sm, qty=3)

    assert result["status"] == "OK"
    assert result["duplicate"] is True
    assert sm.get("X") == 7


def test_duplicate_failed_buy(sm):
    add_stock(sm, qty=2)
    buy(sm, qty=5)

    add_stock(sm, request_id="r2", qty=10)
    result = buy(sm, qty=5)

    assert result["status"] == "OUT_OF_STOCK"
    assert result["duplicate"] is True
    assert sm.get("X") == 12


def test_cancel_successful_order(sm):
    add_stock(sm)
    buy(sm, qty=4)

    result = cancel(sm)

    assert result["status"] == "OK"
    assert sm.get("X") == 10


def test_duplicate_cancel(sm):
    add_stock(sm)
    buy(sm, qty=4)
    cancel(sm)

    result = cancel(sm)

    assert result["status"] == "ALREADY_CANCELLED"
    assert sm.get("X") == 10


def test_cancel_unknown_order(sm):
    result = cancel(sm, order_id="unknown")

    assert result["status"] == "NOT_FOUND"


def test_cancel_rejected_order(sm):
    add_stock(sm)
    buy(sm, qty=20)

    result = cancel(sm)

    assert result["status"] == "NOT_FOUND"
    assert sm.get("X") == 10


def test_buy_retry_after_cancellation(sm):
    add_stock(sm)
    buy(sm, qty=4)
    cancel(sm)

    result = buy(sm, qty=4)

    assert result["status"] == "OK"
    assert result["duplicate"] is True
    assert sm.get("X") == 10


def test_no_overselling(sm):
    # [DESIGN:INVENTORY_CONSISTENCY]
    add_stock(sm, qty=10)

    results = [
        buy(sm, order_id=f"order-{i}")
        for i in range(50)
    ]

    successful = sum(
        r["status"] == "OK" for r in results
    )

    rejected = sum(
        r["status"] == "OUT_OF_STOCK" for r in results
    )

    assert successful == 10
    assert rejected == 40
    assert sm.get("X") == 0


def test_independent_products(sm):
    add_stock(sm, request_id="r1", sku="X", qty=10)
    add_stock(sm, request_id="r2", sku="Y", qty=20)

    buy(sm, sku="X", qty=3)

    assert sm.get("X") == 7
    assert sm.get("Y") == 20


@pytest.mark.parametrize("qty", [0, -1, -10, True, 1.5])
def test_invalid_buy_quantity(sm, qty):
    add_stock(sm)

    with pytest.raises(ValueError):
        buy(sm, qty=qty)

    assert sm.get("X") == 10


@pytest.mark.parametrize("qty", [0, -1, -10, True, 1.5])
def test_invalid_add_stock_quantity(sm, qty):
    with pytest.raises(ValueError):
        add_stock(sm, qty=qty)

    assert sm.stock == {}


def test_noop_does_not_change_state(sm):
    add_stock(sm)
    before = sm.state_hash()

    result = sm.apply({"cmd": "NOOP"})

    assert result["status"] == "OK"
    assert sm.state_hash() == before


def test_config_does_not_change_state(sm):
    add_stock(sm)
    before = sm.state_hash()

    result = sm.apply({
        "cmd": "CONFIG",
        "voters": [],
    })

    assert result["status"] == "OK"
    assert sm.state_hash() == before


def test_deterministic_state_hash():
    node1 = StateMachine()
    node2 = StateMachine()

    for node in (node1, node2):
        add_stock(node)
        buy(node, qty=3)
        cancel(node)

    assert node1.state_hash() == node2.state_hash()


def test_state_hash_changes(sm):
    before = sm.state_hash()
    add_stock(sm)

    assert sm.state_hash() != before


def test_hash_independent_of_dictionary_order():
    node1 = StateMachine()
    node2 = StateMachine()

    add_stock(node1, request_id="r1", sku="X")
    add_stock(node1, request_id="r2", sku="Y")

    add_stock(node2, request_id="r2", sku="Y")
    add_stock(node2, request_id="r1", sku="X")

    assert node1.state_hash() == node2.state_hash()


def test_duplicate_does_not_change_hash(sm):
    add_stock(sm)
    buy(sm)

    before = sm.state_hash()

    buy(sm)
    add_stock(sm)

    assert sm.state_hash() == before


def test_unknown_command(sm):
    with pytest.raises(ValueError):
        sm.apply({"cmd": "UNKNOWN"})
