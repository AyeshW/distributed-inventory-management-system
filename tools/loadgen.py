
"""Concurrent workload generator for GDIS."""

import argparse
import csv
import json
import math
import random
import statistics
import threading
import time
import uuid

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from gdis.client import Client, ClientError
from gdis.config import load_config


FIELDS = [
    "request_id",
    "operation",
    "sku",
    "qty",
    "target_node",
    "start_time",
    "end_time",
    "latency_ms",
    "status",
    "duplicate",
    "log_index",
    "stock",
    "last_applied",
    "error",
]


def percentile(values, p):
    """Nearest-rank percentile."""

    if not values:
        return 0.0

    ordered = sorted(values)

    index = max(
        0,
        math.ceil(len(ordered) * p / 100) - 1,
    )

    return ordered[index]


def build_parser():
    parser = argparse.ArgumentParser(
        description="GDIS concurrent load generator"
    )

    parser.add_argument("--config", required=True)
    parser.add_argument("--requests", type=int, default=50)
    parser.add_argument("--workers", type=int, default=50)
    parser.add_argument("--sku", default="X")
    parser.add_argument("--qty", type=int, default=1)

    parser.add_argument(
        "--buy-ratio",
        type=float,
        default=1.0,
        help="Fraction of BUY requests, between 0 and 1",
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=0,
        help="Maximum scheduled requests per second; 0 is unlimited",
    )

    parser.add_argument(
        "--read-nodes",
        nargs="+",
        help="Nodes to distribute GET requests across",
    )

    parser.add_argument("--timeout", type=float, default=6)
    parser.add_argument("--retries", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--output",
        default="results/loadgen.csv",
    )

    return parser


def validate_args(args):
    if args.requests < 1:
        raise ValueError("Requests must be positive")

    if args.workers < 1:
        raise ValueError("Workers must be positive")

    if args.qty < 1:
        raise ValueError("Quantity must be positive")

    if not 0 <= args.buy_ratio <= 1:
        raise ValueError("BUY ratio must be between 0 and 1")

    if not math.isfinite(args.rate) or args.rate < 0:
        raise ValueError("Rate must be finite and non-negative")

    if args.timeout <= 0 or args.retries < 0:
        raise ValueError("Invalid timeout or retries")


def build_workload(args):
    """Generate a reproducible workload mix."""

    rng = random.Random(args.seed)
    run_id = uuid.uuid4().hex

    buy_count = round(args.requests * args.buy_ratio)

    operations = (
        ["BUY"] * buy_count
        + ["GET"] * (args.requests - buy_count)
    )

    rng.shuffle(operations)

    workload = []

    for i, operation in enumerate(operations):
        target = ""

        if operation == "GET" and args.read_nodes:
            target = rng.choice(args.read_nodes)

        workload.append({
            "request_id": f"{run_id}-{i}",
            "operation": operation,
            "sku": args.sku,
            "qty": args.qty if operation == "BUY" else 0,
            "target_node": target,
        })

    return workload


class LoadGenerator:
    def __init__(self, config, args):
        self.config = config
        self.args = args
        self.local = threading.local()

    def get_client(self):
        """One client instance per worker thread."""

        if not hasattr(self.local, "client"):
            self.local.client = Client(
                self.config,
                timeout=self.args.timeout,
                max_retries=self.args.retries,
            )

        return self.local.client

    def execute(self, task):
        client = self.get_client()

        row = dict(task)

        row.update({
            "duplicate": "",
            "log_index": "",
            "stock": "",
            "last_applied": "",
            "error": "",
        })

        started = time.perf_counter()
        row["start_time"] = time.time()

        try:
            if task["operation"] == "BUY":
                result = client.buy(
                    task["sku"],
                    task["qty"],
                    order_id=task["request_id"],
                )

                row["status"] = result["status"]
                row["duplicate"] = result.get(
                    "duplicate", False
                )
                row["log_index"] = result.get(
                    "log_index", ""
                )

            else:
                result = client.get(
                    task["sku"],
                    node_id=task["target_node"] or None,
                )

                row["status"] = "OK"
                row["stock"] = result.get("stock", "")
                row["last_applied"] = result.get(
                    "last_applied", ""
                )

        except ClientError as error:
            # A failed response does not prove that
            # the purchase was never committed.
            row["status"] = "UNKNOWN"
            row["error"] = str(error)

        except (ValueError, KeyError, OSError) as error:
            row["status"] = "ERROR"
            row["error"] = str(error)

        row["end_time"] = time.time()

        row["latency_ms"] = round(
            (time.perf_counter() - started) * 1000,
            3,
        )

        return row

    def run(self, workload):
        """Run concurrent requests with optional pacing."""

        started = time.perf_counter()

        # [DESIGN:CONCURRENT_CLIENTS]
        with ThreadPoolExecutor(
            max_workers=self.args.workers
        ) as executor:

            futures = []

            for i, task in enumerate(workload):

                if self.args.rate > 0:
                    scheduled = (
                        started + i / self.args.rate
                    )

                    remaining = (
                        scheduled - time.perf_counter()
                    )

                    if remaining > 0:
                        time.sleep(remaining)

                futures.append(
                    executor.submit(self.execute, task)
                )

            results = [
                future.result()
                for future in futures
            ]

        elapsed = time.perf_counter() - started

        return results, elapsed


def summarize(results, elapsed):
    """Calculate throughput and latency statistics."""

    statuses = Counter(
        row["status"] for row in results
    )

    latencies = [
        row["latency_ms"] for row in results
    ]

    acknowledged = [
        row for row in results
        if row["status"] not in ("UNKNOWN", "ERROR")
    ]

    summary = {
        "requests": len(results),
        "elapsed_seconds": round(elapsed, 3),
        "completed_attempts_per_second": round(
            len(results) / elapsed, 3
        ) if elapsed > 0 else 0,
        "acknowledged_requests_per_second": round(
            len(acknowledged) / elapsed, 3
        ) if elapsed > 0 else 0,
        "statuses": dict(statuses),
        "mean_latency_ms": round(
            statistics.mean(latencies), 3
        ) if latencies else 0,
        "p50_latency_ms": percentile(latencies, 50),
        "p95_latency_ms": percentile(latencies, 95),
        "p99_latency_ms": percentile(latencies, 99),
        "max_latency_ms": max(latencies, default=0),
        "operations": {},
    }

    for operation in ("BUY", "GET"):
        subset = [
            row for row in results
            if row["operation"] == operation
        ]

        if not subset:
            continue

        values = [
            row["latency_ms"] for row in subset
        ]

        successful = sum(
            row["status"] == "OK"
            for row in subset
        )

        summary["operations"][operation] = {
            "requests": len(subset),
            "successful": successful,
            "statuses": dict(Counter(
                row["status"] for row in subset
            )),
            "successful_per_second": round(
                successful / elapsed, 3
            ) if elapsed > 0 else 0,
            "mean_latency_ms": round(
                statistics.mean(values), 3
            ),
            "p50_latency_ms": percentile(values, 50),
            "p95_latency_ms": percentile(values, 95),
            "p99_latency_ms": percentile(values, 99),
        }

    return summary


def save_results(results, summary, output):
    path = Path(output)

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with path.open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=FIELDS,
        )

        writer.writeheader()
        writer.writerows(results)

    summary_path = path.with_suffix(".summary.json")

    with summary_path.open(
        "w", encoding="utf-8"
    ) as file:

        json.dump(summary, file, indent=2)

    return path, summary_path


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        validate_args(args)

        config = load_config(args.config)

        for node_id in args.read_nodes or []:
            config.node(node_id)

    except (ValueError, OSError, KeyError) as error:
        parser.error(str(error))

    workload = build_workload(args)

    print(
        f"Starting {args.requests} requests "
        f"with {args.workers} workers"
    )

    generator = LoadGenerator(config, args)

    results, elapsed = generator.run(workload)

    summary = summarize(results, elapsed)

    summary["configuration"] = vars(args)

    csv_path, summary_path = save_results(
        results,
        summary,
        args.output,
    )

    print(json.dumps(summary, indent=2))

    print(f"\nCSV results: {csv_path}")
    print(f"Summary: {summary_path}")

    return int(
        any(
            row["status"] in ("UNKNOWN", "ERROR")
            for row in results
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
