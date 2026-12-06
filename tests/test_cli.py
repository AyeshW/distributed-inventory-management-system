
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from gdis import cli
from gdis.client import ClientError


@pytest.fixture
def environment(monkeypatch):
    config = SimpleNamespace(
        nodes=[
            SimpleNamespace(node_id="n1"),
            SimpleNamespace(node_id="n2"),
            SimpleNamespace(node_id="n3"),
        ]
    )

    client = Mock()

    monkeypatch.setattr(
        cli, "load_config", lambda path: config
    )

    monkeypatch.setattr(
        cli, "Client", lambda *args, **kwargs: client
    )

    return client


def run(*args):
    return cli.main([
        "--config",
        "config/cluster.local.json",
        *args,
    ])


def test_buy(environment, capsys):
    environment.buy.return_value = {
        "status": "OK",
        "order_id": "o1",
    }

    assert run(
        "buy", "X", "2", "--order-id", "o1"
    ) == 0

    environment.buy.assert_called_once_with(
        "X", 2, order_id="o1"
    )

    output = capsys.readouterr()

    assert json.loads(output.out)["status"] == "OK"
    assert "o1" in output.err


def test_buy_generates_order_id(environment, capsys):
    environment.buy.return_value = {"status": "OK"}

    assert run("buy", "X", "1") == 0

    order_id = environment.buy.call_args.kwargs[
        "order_id"
    ]

    assert order_id
    assert order_id in capsys.readouterr().err


def test_buy_out_of_stock(environment):
    environment.buy.return_value = {
        "status": "OUT_OF_STOCK"
    }

    assert run("buy", "X", "20") == 1


def test_cancel(environment):
    environment.cancel.return_value = {
        "status": "OK"
    }

    assert run("cancel", "o1") == 0

    environment.cancel.assert_called_once_with("o1")


def test_add_stock(environment):
    environment.add_stock.return_value = {
        "status": "OK"
    }

    assert run(
        "add", "X", "10", "--request-id", "r1"
    ) == 0

    environment.add_stock.assert_called_once_with(
        "X", 10, request_id="r1"
    )


def test_add_generates_request_id(environment, capsys):
    environment.add_stock.return_value = {
        "status": "OK"
    }

    assert run("add", "X", "10") == 0

    request_id = (
        environment.add_stock.call_args.kwargs[
            "request_id"
        ]
    )

    assert request_id
    assert request_id in capsys.readouterr().err


def test_get(environment, capsys):
    environment.get.return_value = {
        "sku": "X",
        "stock": 10,
        "last_applied": 5,
        "role": "follower",
    }

    assert run("get", "X", "--node", "n2") == 0

    environment.get.assert_called_once_with(
        "X", node_id="n2"
    )

    result = json.loads(capsys.readouterr().out)

    assert result["stock"] == 10


def test_add_voter(environment):
    environment.add_voter.return_value = {
        "status": "OK"
    }

    assert run(
        "add-voter",
        "n4",
        "--address",
        "127.0.0.1:7004",
    ) == 0

    environment.add_voter.assert_called_once_with(
        "n4", address="127.0.0.1:7004"
    )


def test_remove_voter(environment):
    environment.remove_voter.return_value = {
        "status": "OK"
    }

    assert run("remove-voter", "n4") == 0

    environment.remove_voter.assert_called_once_with(
        "n4"
    )


def test_status_all_nodes(environment, capsys):
    def status(node_id):
        return {
            "node_id": node_id,
            "role": (
                "leader"
                if node_id == "n1"
                else "follower"
            ),
            "leader_id": "n1",
            "commit_index": 10,
            "last_applied": 10,
        }

    environment.status.side_effect = status

    assert run("status") == 0
    assert environment.status.call_count == 3

    output = capsys.readouterr().out

    assert "n1" in output
    assert "n2" in output
    assert "n3" in output
    assert "leader" in output
    assert "follower" in output


def test_status_single_node(environment):
    environment.status.return_value = {
        "node_id": "n2",
        "role": "follower",
        "leader_id": "n1",
        "commit_index": 10,
        "last_applied": 10,
    }

    assert run("status", "--node", "n2") == 0

    environment.status.assert_called_once_with("n2")


def test_status_unreachable_node(environment, capsys):
    environment.status.side_effect = ClientError(
        "Connection refused"
    )

    assert run("status", "--node", "n2") == 1

    assert "unreachable" in capsys.readouterr().out


@pytest.mark.parametrize("qty", ["0", "-1", "abc"])
def test_invalid_quantity(environment, qty):
    with pytest.raises(SystemExit) as error:
        run("buy", "X", qty)

    assert error.value.code == 2

    environment.buy.assert_not_called()


def test_connection_error(environment, capsys):
    environment.buy.side_effect = ClientError(
        "Cluster unavailable"
    )

    assert run("buy", "X", "1") == 2

    output = capsys.readouterr()

    assert "Cluster unavailable" in output.err


def test_missing_config():
    with pytest.raises(SystemExit) as error:
        cli.main(["buy", "X", "1"])

    assert error.value.code == 2


def test_missing_command():
    with pytest.raises(SystemExit) as error:
        cli.main([
            "--config",
            "config/cluster.local.json",
        ])

    assert error.value.code == 2
