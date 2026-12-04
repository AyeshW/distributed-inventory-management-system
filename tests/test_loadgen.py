
import csv
import json
import threading
import time

from collections import Counter
from unittest.mock import Mock

import pytest

from gdis.client import ClientError
from tools import loadgen


def make_args(*extra):
    return loadgen.build_parser().parse_args([
        "--config", "config/cluster.local.json",
        *extra,
    ])


def make_task(operation="BUY", target=""):
    return {
        "request_id": "test-order-1",
        "operation": operation,
        "sku": "X",
        "qty": 1 if operation == "BUY" else 0,
        "target_node": target,
    }


@pytest.fixture
def generator(monkeypatch):
    client = Mock()

    monkeypatch.setattr(
        loadgen, "Client",
        lambda *args, **kwargs: client,
    )

    args = make_args("--workers", "4")

    return loadgen.LoadGenerator(None, args), client


def test_default_workload():
    args = make_args()
    workload = loadgen.build_workload(args)

    assert len(workload) == 50
    assert all(
        task["operation"] == "BUY"
        for task in workload
    )


def test_mixed_workload():
    args = make_args(
        "--requests", "100",
        "--buy-ratio", "0.3",
    )

    workload = loadgen.build_workload(args)

    counts = Counter(
        task["operation"] for task in workload
    )

    assert counts["BUY"] == 30
    assert counts["GET"] == 70


def test_read_only_workload():
    args = make_args(
        "--requests", "100",
        "--buy-ratio", "0",
    )

    workload = loadgen.build_workload(args)

    assert all(
        task["operation"] == "GET"
        for task in workload
    )


def test_unique_request_ids():
    args = make_args("--requests", "100")

    workload = loadgen.build_workload(args)

    ids = {
        task["request_id"] for task in workload
    }

    assert len(ids) == 100


def test_unique_ids_between_runs():
    args = make_args()

    first = {
        task["request_id"]
        for task in loadgen.build_workload(args)
    }

    second = {
        task["request_id"]
        for task in loadgen.build_workload(args)
    }

    assert first.isdisjoint(second)


def test_reproducible_workload():
    args = make_args(
        "--requests", "100",
        "--buy-ratio", "0.5",
        "--seed", "42",
        "--read-nodes", "r1", "r2",
    )

    first = loadgen.build_workload(args)
    second = loadgen.build_workload(args)

    def composition(workload):
        return [
            (task["operation"], task["target_node"])
            for task in workload
        ]

    assert composition(first) == composition(second)


def test_read_target_selection():
    args = make_args(
        "--requests", "100",
        "--buy-ratio", "0",
        "--read-nodes", "r1", "r2", "r3",
    )

    workload = loadgen.build_workload(args)

    targets = {
        task["target_node"] for task in workload
    }

    assert targets == {"r1", "r2", "r3"}


@pytest.mark.parametrize(
    "arguments",
    [
        ["--requests", "0"],
        ["--workers", "0"],
        ["--qty", "-1"],
        ["--buy-ratio", "1.5"],
        ["--buy-ratio", "-0.1"],
        ["--rate", "-1"],
        ["--rate", "nan"],
        ["--timeout", "0"],
        ["--retries", "-1"],
    ],
)
def test_invalid_arguments(arguments):
    args = make_args(*arguments)

    with pytest.raises(ValueError):
        loadgen.validate_args(args)


def test_execute_buy(generator):
    runner, client = generator

    client.buy.return_value = {
        "status": "OK",
        "duplicate": False,
        "log_index": 5,
    }

    result = runner.execute(make_task())

    assert result["status"] == "OK"
    assert result["duplicate"] is False
    assert result["log_index"] == 5
    assert result["latency_ms"] >= 0

    client.buy.assert_called_once_with(
        "X", 1, order_id="test-order-1"
    )


def test_execute_rejected_buy(generator):
    runner, client = generator

    client.buy.return_value = {
        "status": "OUT_OF_STOCK",
        "duplicate": False,
        "log_index": 6,
    }

    result = runner.execute(make_task())

    assert result["status"] == "OUT_OF_STOCK"


def test_execute_get(generator):
    runner, client = generator

    client.get.return_value = {
        "stock": 10,
        "last_applied": 5,
        "role": "read_replica",
    }

    result = runner.execute(
        make_task("GET", "r1")
    )

    assert result["status"] == "OK"
    assert result["stock"] == 10
    assert result["last_applied"] == 5

    client.get.assert_called_once_with(
        "X", node_id="r1"
    )


def test_unknown_outcome(generator):
    runner, client = generator

    client.buy.side_effect = ClientError(
        "Response lost"
    )

    result = runner.execute(make_task())

    assert result["status"] == "UNKNOWN"
    assert "Response lost" in result["error"]


def test_execution_error(generator):
    runner, client = generator

    client.buy.side_effect = ValueError(
        "Invalid request"
    )

    result = runner.execute(make_task())

    assert result["status"] == "ERROR"


def test_percentiles():
    values = list(range(1, 101))

    assert loadgen.percentile(values, 50) == 50
    assert loadgen.percentile(values, 95) == 95
    assert loadgen.percentile(values, 99) == 99


def test_empty_percentile():
    assert loadgen.percentile([], 95) == 0


def test_summary():
    results = [
        {
            "operation": "BUY",
            "status": "OK",
            "latency_ms": 10,
        },
        {
            "operation": "BUY",
            "status": "OUT_OF_STOCK",
            "latency_ms": 20,
        },
        {
            "operation": "BUY",
            "status": "UNKNOWN",
            "latency_ms": 30,
        },
        {
            "operation": "GET",
            "status": "OK",
            "latency_ms": 5,
        },
    ]

    summary = loadgen.summarize(
        results, elapsed=2
    )

    assert summary["requests"] == 4

    assert (
        summary["completed_attempts_per_second"]
        == 2
    )

    assert (
        summary["acknowledged_requests_per_second"]
        == 1.5
    )

    assert summary["statuses"]["OK"] == 2
    assert summary["statuses"]["UNKNOWN"] == 1
    assert summary["operations"]["BUY"]["successful"] == 1
    assert summary["operations"]["GET"]["successful"] == 1


def test_csv_and_json_export(tmp_path, generator):
    runner, client = generator

    client.buy.return_value = {
        "status": "OK",
        "duplicate": False,
        "log_index": 1,
    }

    results = [runner.execute(make_task())]

    summary = loadgen.summarize(
        results, elapsed=1
    )

    output = tmp_path / "results" / "test.csv"

    csv_path, json_path = loadgen.save_results(
        results, summary, output
    )

    assert csv_path.exists()
    assert json_path.exists()

    with csv_path.open(
        encoding="utf-8", newline=""
    ) as file:
        rows = list(csv.DictReader(file))

    assert len(rows) == 1
    assert rows[0]["status"] == "OK"
    assert rows[0]["request_id"] == "test-order-1"

    with json_path.open(encoding="utf-8") as file:
        saved = json.load(file)

    assert saved["requests"] == 1


def test_concurrent_execution(generator, monkeypatch):
    runner, _ = generator

    lock = threading.Lock()
    barrier = threading.Barrier(4)

    active = 0
    peak = 0

    def execute(task):
        nonlocal active, peak

        with lock:
            active += 1
            peak = max(peak, active)

        barrier.wait(timeout=5)

        with lock:
            active -= 1

        return {
            **task,
            "status": "OK",
            "latency_ms": 10,
        }

    monkeypatch.setattr(runner, "execute", execute)

    workload = [
        make_task() for _ in range(4)
    ]

    results, elapsed = runner.run(workload)

    assert len(results) == 4
    assert peak == 4
    assert elapsed > 0


def test_thread_local_clients(monkeypatch):
    monkeypatch.setattr(
        loadgen, "Client",
        lambda *args, **kwargs: object(),
    )

    runner = loadgen.LoadGenerator(
        None, make_args()
    )

    clients = []

    def worker():
        first = runner.get_client()
        second = runner.get_client()

        clients.append((first, second))

    threads = [
        threading.Thread(target=worker)
        for _ in range(4)
    ]

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    assert len(clients) == 4

    assert all(
        first is second
        for first, second in clients
    )

    assert len({
        id(first) for first, _ in clients
    }) == 4


def test_rate_limiting(generator, monkeypatch):
    runner, _ = generator

    runner.args.rate = 20

    monkeypatch.setattr(
        runner,
        "execute",
        lambda task: {
            **task,
            "status": "OK",
            "latency_ms": 0,
        },
    )

    workload = [
        make_task() for _ in range(5)
    ]

    started = time.perf_counter()

    results, elapsed = runner.run(workload)

    actual = time.perf_counter() - started

    assert len(results) == 5
    assert elapsed >= 0.19
    assert actual >= 0.19
