
"""Verify inventory safety and replica convergence."""

import argparse
import csv
import json
import time

from collections import Counter
from pathlib import Path

from gdis import messages
from gdis.client import Client, ClientError
from gdis.config import load_config
from gdis.state_machine import StateMachine


def read_log(path):
    """Read persisted Raft entries without modifying storage."""

    entries = []

    with Path(path).open(encoding="utf-8") as file:
        for line in file:
            if line.strip():
                entry = json.loads(line)
                messages.validate_entry(entry)
                entries.append(entry)

    return entries


def replay(entries, applied_index):
    """Reconstruct state using only the applied log prefix."""

    if applied_index < 0:
        raise ValueError("Invalid applied index")

    sm = StateMachine()

    successful_orders = set()
    prefix = []
    expected_index = 1

    for entry in entries:
        index = entry["index"]

        if index > applied_index:
            break

        if index != expected_index:
            raise ValueError(
                f"Expected log index {expected_index}, "
                f"found {index}"
            )

        result = sm.apply(entry)
        prefix.append(entry)

        if entry["cmd"] == messages.CMD_BUY:
            if result["status"] == "OK":
                successful_orders.add(entry["order_id"])

        if any(stock < 0 for stock in sm.stock.values()):
            raise ValueError(
                f"Negative stock at log index {index}"
            )

        expected_index += 1

    if expected_index - 1 != applied_index:
        raise ValueError(
            "Log does not contain the complete applied prefix"
        )

    return sm, successful_orders, prefix


def verify_inventory(sm):
    """Check stock conservation against unique operations."""

    expected = Counter()

    for request in sm.requests.values():
        if request["status"] == "OK":
            expected[request["sku"]] += request["qty"]

    for order in sm.orders.values():
        if order["status"] == "CONFIRMED":
            expected[order["sku"]] -= order["qty"]

    errors = []

    for sku in set(expected) | set(sm.stock):
        actual = sm.stock.get(sku, 0)
        calculated = expected[sku]

        if actual < 0:
            errors.append(
                f"{sku}: negative stock {actual}"
            )

        if actual != calculated:
            errors.append(
                f"{sku}: actual={actual}, "
                f"expected={calculated}"
            )

    return errors


def acknowledged_orders(csv_path):
    """Extract successful BUY operations from load results."""

    orders = set()

    with Path(csv_path).open(
        encoding="utf-8", newline=""
    ) as file:
        for row in csv.DictReader(file):
            if (
                row["operation"] == "BUY"
                and row["status"] == "OK"
            ):
                orders.add(row["request_id"])

    return orders


def collect_status(client, nodes):
    statuses = {}

    for node_id in nodes:
        result = client.status(node_id)

        if result["node_id"] != node_id:
            raise ValueError(
                f"Unexpected response from {node_id}"
            )

        statuses[node_id] = result

    return statuses


def converged(statuses):
    if not statuses:
        return False

    indexes = {
        status["last_applied"]
        for status in statuses.values()
    }

    return (
        len(indexes) == 1
        and all(
            status["commit_index"]
            == status["last_applied"]
            for status in statuses.values()
        )
    )


def wait_for_convergence(client, nodes, timeout):
    deadline = time.monotonic() + timeout
    last_error = "Nodes have not caught up"

    while True:
        try:
            statuses = collect_status(client, nodes)

            if converged(statuses):
                return statuses

        except (ClientError, ValueError, OSError) as error:
            last_error = str(error)

        if time.monotonic() >= deadline:
            raise TimeoutError(last_error)

        time.sleep(0.5)


def verify_logs(statuses, log_paths, acknowledged):
    errors = []
    details = {}
    reference_hash = None
    reference_prefix = None

    if not converged(statuses):
        errors.append("Nodes have not converged")

    for node_id, status in statuses.items():
        try:
            entries = read_log(log_paths[node_id])

            sm, successful, prefix = replay(
                entries,
                status["last_applied"],
            )

            state_hash = sm.state_hash()

            details[node_id] = {
                "commit_index": status["commit_index"],
                "last_applied": status["last_applied"],
                "state_hash": state_hash,
                "live_state_hash": status.get("state_hash"),
                "stock": dict(sm.stock),
                "successful_orders": len(successful),
            }

            # [DESIGN:INVENTORY_CONSERVATION]
            for error in verify_inventory(sm):
                errors.append(f"{node_id}: {error}")

            live_hash = status.get("state_hash")

            if live_hash is None:
                errors.append(
                    f"{node_id}: live state hash unavailable"
                )
            elif live_hash != state_hash:
                errors.append(
                    f"{node_id}: live state differs from replay"
                )

            # [DESIGN:REPLICA_CONVERGENCE]
            if reference_hash is None:
                reference_hash = state_hash
                reference_prefix = prefix
            else:
                if state_hash != reference_hash:
                    errors.append(
                        f"{node_id}: state hash mismatch"
                    )

                if prefix != reference_prefix:
                    errors.append(
                        f"{node_id}: applied log mismatch"
                    )

            # [DESIGN:ACKNOWLEDGED_ORDER_DURABILITY]
            missing = acknowledged - successful

            if missing:
                errors.append(
                    f"{node_id}: missing acknowledged orders: "
                    f"{sorted(missing)}"
                )

        except (ValueError, KeyError, OSError) as error:
            errors.append(f"{node_id}: {error}")

    return {
        "passed": not errors,
        "acknowledged_orders_checked": len(acknowledged),
        "nodes": details,
        "errors": errors,
    }


def build_parser():
    parser = argparse.ArgumentParser(
        description="GDIS consistency verifier"
    )

    parser.add_argument("--config", required=True)

    parser.add_argument(
        "--nodes",
        nargs="+",
        required=True,
    )

    parser.add_argument(
        "--log-root",
        default="data",
        help="Directory containing per-node log directories",
    )

    parser.add_argument(
        "--csv",
        help="Load generator CSV containing acknowledged orders",
    )

    parser.add_argument(
        "--wait",
        type=float,
        default=30,
    )

    parser.add_argument(
        "--output",
        default="results/verification.json",
    )

    parser.add_argument("--sku", default="X")
    parser.add_argument("--expected-stock", type=int)

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)

        for node_id in args.nodes:
            config.node(node_id)

        client = Client(
            config,
            timeout=1.0,
            max_retries=0,
        )

        acknowledged = (
            acknowledged_orders(args.csv)
            if args.csv else set()
        )

        statuses = wait_for_convergence(
            client,
            args.nodes,
            args.wait,
        )

        log_paths = {
            node_id: (
                Path(args.log_root)
                / node_id
                / "log.jsonl"
            )
            for node_id in args.nodes
        }

        report = verify_logs(
            statuses,
            log_paths,
            acknowledged,
        )

        # Detect changes while collecting verification data.
        after = collect_status(client, args.nodes)

        for node_id in args.nodes:
            before = statuses[node_id]
            current = after[node_id]

            for field in (
                "commit_index",
                "last_applied",
                "state_hash",
            ):
                if before.get(field) != current.get(field):
                    report["errors"].append(
                        f"{node_id}: state changed during verification"
                    )
                    break

        if args.expected_stock is not None:
            for node_id, detail in report["nodes"].items():
                actual = detail["stock"].get(args.sku, 0)

                if actual != args.expected_stock:
                    report["errors"].append(
                        f"{node_id}: expected "
                        f"{args.expected_stock} units of "
                        f"{args.sku}, found {actual}"
                    )

        report["passed"] = not report["errors"]

    except (
        ClientError,
        TimeoutError,
        ValueError,
        KeyError,
        OSError,
    ) as error:
        report = {
            "passed": False,
            "errors": [str(error)],
        }

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    with output.open("w", encoding="utf-8") as file:
        json.dump(report, file, indent=2)

    print(json.dumps(report, indent=2))

    print(
        "\nVERIFICATION PASSED"
        if report["passed"]
        else "\nVERIFICATION FAILED"
    )

    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
