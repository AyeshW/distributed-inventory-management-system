
import csv
import json

import pytest

from gdis import messages
from tools import verify


def sample_entries():
    return [
        messages.log_entry(
            1, 1, "ADD_STOCK",
            request_id="r1",
            sku="X",
            qty=10,
        ),
        messages.log_entry(
            2, 1, "BUY",
            order_id="o1",
            sku="X",
            qty=3,
        ),
        messages.log_entry(
            3, 1, "BUY",
            order_id="o2",
            sku="X",
            qty=2,
        ),
    ]


def write_log(path, entries):
    path.parent.mkdir(
        parents=True, exist_ok=True
    )

    with path.open("w", encoding="utf-8") as file:
        for entry in entries:
            file.write(json.dumps(entry) + "\n")

    return path


def make_status(node_id, entries, applied=None):
    if applied is None:
        applied = len(entries)

    sm, _, _ = verify.replay(entries, applied)

    return {
        "node_id": node_id,
        "role": "follower",
        "leader_id": "n1",
        "commit_index": applied,
        "last_applied": applied,
        "state_hash": sm.state_hash(),
    }


@pytest.fixture
def cluster(tmp_path):
    entries = sample_entries()

    paths = {}
    statuses = {}

    for node_id in ("n1", "n2", "n3"):
        paths[node_id] = write_log(
            tmp_path / node_id / "log.jsonl",
            entries,
        )

        statuses[node_id] = make_status(
            node_id, entries
        )

    statuses["n1"]["role"] = "leader"

    return entries, statuses, paths


def test_read_log(tmp_path):
    entries = sample_entries()

    path = write_log(
        tmp_path / "log.jsonl", entries
    )

    assert verify.read_log(path) == entries


def test_invalid_log(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_text("invalid json\n")

    with pytest.raises(ValueError):
        verify.read_log(path)


def test_replay():
    sm, successful, prefix = verify.replay(
        sample_entries(), 3
    )

    assert sm.get("X") == 5
    assert successful == {"o1", "o2"}
    assert len(prefix) == 3


def test_empty_replay():
    sm, successful, prefix = verify.replay([], 0)

    assert sm.stock == {}
    assert successful == set()
    assert prefix == []


def test_uncommitted_suffix_ignored():
    entries = sample_entries()

    sm, successful, prefix = verify.replay(
        entries, 2
    )

    assert sm.get("X") == 7
    assert successful == {"o1"}
    assert len(prefix) == 2


def test_missing_applied_entries():
    with pytest.raises(ValueError):
        verify.replay(sample_entries(), 4)


def test_log_index_gap():
    entries = sample_entries()
    entries.pop(1)

    with pytest.raises(ValueError):
        verify.replay(entries, 3)


def test_negative_applied_index():
    with pytest.raises(ValueError):
        verify.replay([], -1)


def test_inventory_conservation():
    sm, _, _ = verify.replay(
        sample_entries(), 3
    )

    assert verify.verify_inventory(sm) == []


def test_inventory_corruption():
    sm, _, _ = verify.replay(
        sample_entries(), 3
    )

    sm.stock["X"] = 100

    assert verify.verify_inventory(sm)


def test_negative_inventory():
    sm, _, _ = verify.replay(
        sample_entries(), 3
    )

    sm.stock["X"] = -1

    errors = verify.verify_inventory(sm)

    assert any(
        "negative stock" in error
        for error in errors
    )


def test_duplicate_purchase():
    entries = sample_entries()

    entries.append(
        messages.log_entry(
            4, 1, "BUY",
            order_id="o1",
            sku="X",
            qty=3,
        )
    )

    sm, successful, _ = verify.replay(
        entries, 4
    )

    assert sm.get("X") == 5
    assert successful == {"o1", "o2"}
    assert verify.verify_inventory(sm) == []


def test_duplicate_restock():
    entries = sample_entries()

    entries.append(
        messages.log_entry(
            4, 1, "ADD_STOCK",
            request_id="r1",
            sku="X",
            qty=10,
        )
    )

    sm, _, _ = verify.replay(entries, 4)

    assert sm.get("X") == 5
    assert verify.verify_inventory(sm) == []


def test_cancelled_order():
    entries = sample_entries()

    entries.append(
        messages.log_entry(
            4, 1, "CANCEL",
            order_id="o1",
        )
    )

    sm, successful, _ = verify.replay(
        entries, 4
    )

    assert sm.get("X") == 8
    assert "o1" in successful
    assert verify.verify_inventory(sm) == []


def test_rejected_order():
    entries = sample_entries()

    entries.append(
        messages.log_entry(
            4, 1, "BUY",
            order_id="o3",
            sku="X",
            qty=100,
        )
    )

    sm, successful, _ = verify.replay(
        entries, 4
    )

    assert sm.get("X") == 5
    assert "o3" not in successful
    assert verify.verify_inventory(sm) == []


def test_acknowledged_orders(tmp_path):
    path = tmp_path / "results.csv"

    rows = [
        ["o1", "BUY", "OK"],
        ["o2", "BUY", "OUT_OF_STOCK"],
        ["o3", "BUY", "UNKNOWN"],
        ["g1", "GET", "OK"],
    ]

    with path.open("w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "request_id",
            "operation",
            "status",
        ])

        writer.writerows(rows)

    assert verify.acknowledged_orders(path) == {"o1"}


def test_converged_cluster(cluster):
    _, statuses, _ = cluster

    assert verify.converged(statuses)


def test_lagging_replica(cluster):
    _, statuses, _ = cluster

    statuses["n3"]["last_applied"] = 2

    assert not verify.converged(statuses)


def test_empty_cluster():
    assert not verify.converged({})


def test_successful_verification(cluster):
    _, statuses, paths = cluster

    report = verify.verify_logs(
        statuses, paths, {"o1", "o2"}
    )

    assert report["passed"]
    assert report["errors"] == []
    assert len(report["nodes"]) == 3
    assert report["acknowledged_orders_checked"] == 2


def test_missing_acknowledged_order(cluster):
    _, statuses, paths = cluster

    report = verify.verify_logs(
        statuses, paths, {"missing-order"}
    )

    assert not report["passed"]

    assert any(
        "missing acknowledged orders" in error
        for error in report["errors"]
    )


def test_live_hash_mismatch(cluster):
    _, statuses, paths = cluster

    statuses["n2"]["state_hash"] = "wrong-hash"

    report = verify.verify_logs(
        statuses, paths, {"o1"}
    )

    assert not report["passed"]

    assert any(
        "live state differs from replay" in error
        for error in report["errors"]
    )


def test_missing_live_hash(cluster):
    _, statuses, paths = cluster

    del statuses["n2"]["state_hash"]

    report = verify.verify_logs(
        statuses, paths, set()
    )

    assert not report["passed"]

    assert any(
        "live state hash unavailable" in error
        for error in report["errors"]
    )


def test_divergent_replica(cluster):
    entries, statuses, paths = cluster

    divergent = [
        dict(entry) for entry in entries
    ]

    divergent[2]["qty"] = 1

    write_log(paths["n3"], divergent)

    statuses["n3"] = make_status(
        "n3", divergent
    )

    report = verify.verify_logs(
        statuses, paths, set()
    )

    assert not report["passed"]

    assert any(
        "state hash mismatch" in error
        for error in report["errors"]
    )

    assert any(
        "applied log mismatch" in error
        for error in report["errors"]
    )


def test_missing_log_file(cluster):
    _, statuses, paths = cluster

    paths["n2"].unlink()

    report = verify.verify_logs(
        statuses, paths, set()
    )

    assert not report["passed"]


def test_overselling_scenario():
    entries = [
        messages.log_entry(
            1, 1, "ADD_STOCK",
            request_id="initial-stock",
            sku="X",
            qty=10,
        )
    ]

    for i in range(50):
        entries.append(
            messages.log_entry(
                i + 2, 1, "BUY",
                order_id=f"order-{i}",
                sku="X",
                qty=1,
            )
        )

    sm, successful, _ = verify.replay(
        entries, 51
    )

    assert len(successful) == 10
    assert sm.get("X") == 0
    assert verify.verify_inventory(sm) == []

    rejected = [
        order for order in sm.orders.values()
        if order["status"] == "REJECTED"
    ]

    assert len(rejected) == 40
