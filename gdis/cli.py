
"""Command-line interface for the inventory service."""

import argparse
import json
import sys
import uuid

from .client import Client, ClientError
from .config import load_config


def positive_int(value):
    number = int(value)

    if number < 1:
        raise argparse.ArgumentTypeError(
            "Quantity must be positive"
        )

    return number


def build_parser():
    parser = argparse.ArgumentParser(
        description="Geo-distributed inventory service"
    )

    parser.add_argument("--config", required=True)
    parser.add_argument("--timeout", type=float, default=6.0)
    parser.add_argument("--retries", type=int, default=10)

    commands = parser.add_subparsers(
        dest="command",
        required=True,
    )

    # BUY
    buy = commands.add_parser(
        "buy", help="Purchase inventory"
    )
    buy.add_argument("sku")
    buy.add_argument("qty", type=positive_int)
    buy.add_argument("--order-id")

    # CANCEL
    cancel = commands.add_parser(
        "cancel", help="Cancel an order"
    )
    cancel.add_argument("order_id")

    # ADD_STOCK
    add = commands.add_parser(
        "add", help="Add inventory"
    )
    add.add_argument("sku")
    add.add_argument("qty", type=positive_int)
    add.add_argument("--request-id")

    # GET
    get = commands.add_parser(
        "get", help="Read inventory"
    )
    get.add_argument("sku")
    get.add_argument("--node")

    # STATUS
    status = commands.add_parser(
        "status", help="Inspect cluster status"
    )
    status.add_argument("--node")

    # ADD_VOTER
    promote = commands.add_parser(
        "add-voter", help="Promote a node to voter"
    )
    promote.add_argument("node_id")
    promote.add_argument("--address")

    # REMOVE_VOTER
    remove = commands.add_parser(
        "remove-voter", help="Remove a voter"
    )
    remove.add_argument("node_id")

    return parser


def print_json(result):
    print(json.dumps(result, indent=2, sort_keys=True))


def show_status(client, config, node_id=None):
    """Display status for one node or the whole cluster."""

    nodes = (
        [node_id]
        if node_id
        else [node.node_id for node in config.nodes]
    )

    results = []

    for current in nodes:
        try:
            result = client.status(current)
        except (ClientError, KeyError) as error:
            result = {
                "node_id": current,
                "role": "unreachable",
                "error": str(error),
            }

        results.append(result)

    print(
        f"{'NODE':<16}"
        f"{'ROLE':<18}"
        f"{'LEADER':<16}"
        f"{'COMMIT':>10}"
        f"{'APPLIED':>10}"
    )

    print("-" * 70)

    for result in results:
        print(
            f"{result.get('node_id', '-'):<16}"
            f"{result.get('role', '-'):<18}"
            f"{result.get('leader_id') or '-':<16}"
            f"{result.get('commit_index', '-'):>10}"
            f"{result.get('last_applied', '-'):>10}"
        )

    return int(
        any(r["role"] == "unreachable" for r in results)
    )


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)

        client = Client(
            config,
            timeout=args.timeout,
            max_retries=args.retries,
        )

        command = args.command

        if command == "buy":
            order_id = args.order_id or uuid.uuid4().hex

            # Print before sending so the identifier survives
            # an ambiguous timeout or lost response.
            print(f"Order ID: {order_id}", file=sys.stderr)

            result = client.buy(
                args.sku,
                args.qty,
                order_id=order_id,
            )

        elif command == "cancel":
            result = client.cancel(args.order_id)

        elif command == "add":
            request_id = (
                args.request_id or uuid.uuid4().hex
            )

            print(
                f"Request ID: {request_id}",
                file=sys.stderr,
            )

            result = client.add_stock(
                args.sku,
                args.qty,
                request_id=request_id,
            )

        elif command == "get":
            result = client.get(
                args.sku,
                node_id=args.node,
            )

        elif command == "status":
            # Use short timeouts for cluster inspection.
            status_client = Client(
                config,
                timeout=min(args.timeout, 1.0),
                max_retries=0,
            )

            return show_status(
                status_client,
                config,
                args.node,
            )

        elif command == "add-voter":
            result = client.add_voter(
                args.node_id,
                address=args.address,
            )

        elif command == "remove-voter":
            result = client.remove_voter(args.node_id)

        else:
            parser.error("Unknown command")

        print_json(result)

        return 0 if result.get("status", "OK") == "OK" else 1

    except (ClientError, OSError, ValueError, KeyError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 2

    except KeyboardInterrupt:
        print("Interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
