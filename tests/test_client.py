
import socket
import socketserver
import threading
from contextlib import contextmanager

import pytest

from gdis import messages
from gdis.client import Client, ClientError
from gdis.config import (
    ClusterConfig,
    NodeConfig,
    Network,
    Timing,
)


class MockHandler(socketserver.StreamRequestHandler):
    def handle(self):
        line = self.rfile.readline()

        if not line:
            return

        request = messages.decode(line)
        self.server.received.append(request)

        response = self.server.callback(request)

        if response is not None:
            self.wfile.write(messages.encode(response))
            self.wfile.flush()


class MockServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


@contextmanager
def mock_server(callback):
    server = MockServer(
        ("127.0.0.1", 0),
        MockHandler,
    )

    server.callback = callback
    server.received = []

    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )

    thread.start()

    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def make_config(*servers):
    nodes = tuple(
        NodeConfig(
            node_id=f"n{i + 1}",
            host="127.0.0.1",
            port=server.server_address[1],
            region="eu",
            initial_role="voter",
            data_dir=f"data/n{i + 1}",
        )
        for i, server in enumerate(servers)
    )

    return ClusterConfig(
        cluster="test",
        timing=Timing(
            heartbeat_ms=50,
            election_timeout_ms=(150, 300),
            tick_ms=10,
        ),
        network=Network(
            inject=False,
            one_way_delay_ms={},
            drop_rate=0.0,
        ),
        nodes=nodes,
    )


def make_client(config, retries=4):
    return Client(
        config,
        client_id="test-client",
        timeout=0.5,
        max_retries=retries,
        backoff=0,
        max_backoff=0,
    )


def successful_buy(request):
    return messages.buy_reply(
        "leader",
        request["body"]["order_id"],
        "OK",
        False,
        1,
        req_id=request["req_id"],
    )


def test_successful_buy():
    with mock_server(successful_buy) as server:
        client = make_client(make_config(server))

        result = client.buy("X", 2, order_id="o1")

        assert result["status"] == "OK"
        assert result["order_id"] == "o1"
        assert client.leader_id == "n1"
        assert len(server.received) == 1


def test_leader_redirect():
    with mock_server(successful_buy) as leader:

        def redirect(request):
            return messages.redirect(
                "n1",
                "n2",
                f"127.0.0.1:{leader.server_address[1]}",
                req_id=request["req_id"],
            )

        with mock_server(redirect) as follower:
            client = make_client(
                make_config(follower, leader)
            )

            result = client.buy("X", order_id="o1")

            assert result["status"] == "OK"
            assert client.leader_id == "n2"

            assert len(follower.received) == 1
            assert len(leader.received) == 1


def test_cached_leader():
    with mock_server(successful_buy) as leader:

        def redirect(request):
            return messages.redirect(
                "n1",
                "n2",
                f"127.0.0.1:{leader.server_address[1]}",
                req_id=request["req_id"],
            )

        with mock_server(redirect) as follower:
            client = make_client(
                make_config(follower, leader)
            )

            client.buy("X", order_id="o1")
            client.buy("X", order_id="o2")

            assert len(follower.received) == 1
            assert len(leader.received) == 2


def test_connection_failure_rotates_node():
    # Keep a port bound without listening on it.
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        port = unavailable.getsockname()[1]

        with mock_server(successful_buy) as leader:
            config = make_config(leader)

            offline = NodeConfig(
                node_id="offline",
                host="127.0.0.1",
                port=port,
                region="eu",
                initial_role="voter",
                data_dir="data/offline",
            )

            config = ClusterConfig(
                cluster=config.cluster,
                timing=config.timing,
                network=config.network,
                nodes=(offline,) + config.nodes,
            )

            client = make_client(config)
            result = client.buy("X", order_id="o1")

            assert result["status"] == "OK"
            assert client.leader_id == "n1"


def test_retry_preserves_order_id():
    # First node receives the request but sends no reply.
    with mock_server(lambda request: None) as first:
        with mock_server(successful_buy) as second:
            client = make_client(
                make_config(first, second)
            )

            result = client.buy("X", 2, order_id="o1")

            assert result["status"] == "OK"

            original = first.received[0]
            retried = second.received[0]

            assert original == retried
            assert retried["body"]["order_id"] == "o1"


def test_retry_preserves_restock_request_id():
    def successful_add(request):
        return messages.add_stock_reply(
            "n2",
            request["body"]["request_id"],
            "OK",
            False,
            1,
            req_id=request["req_id"],
        )

    with mock_server(lambda request: None) as first:
        with mock_server(successful_add) as second:
            client = make_client(
                make_config(first, second)
            )

            result = client.add_stock(
                "X", 10, request_id="r1"
            )

            assert result["status"] == "OK"
            assert first.received[0] == second.received[0]


def test_retry_limit():
    with mock_server(lambda request: None) as server:
        client = make_client(
            make_config(server),
            retries=2,
        )

        with pytest.raises(ClientError):
            client.buy("X", order_id="o1")

        # Initial attempt plus two retries.
        assert len(server.received) == 3


def test_unknown_leader_redirect():
    def redirect(request):
        return messages.redirect(
            "n1",
            "",
            "",
            req_id=request["req_id"],
        )

    with mock_server(redirect) as first:
        with mock_server(successful_buy) as second:
            client = make_client(
                make_config(first, second)
            )

            result = client.buy("X", order_id="o1")

            assert result["status"] == "OK"
            assert client.leader_id == "n2"


def test_out_of_stock_is_not_retried():
    def reject(request):
        return messages.buy_reply(
            "n1",
            request["body"]["order_id"],
            "OUT_OF_STOCK",
            False,
            1,
            req_id=request["req_id"],
        )

    with mock_server(reject) as server:
        client = make_client(make_config(server))

        result = client.buy("X", order_id="o1")

        assert result["status"] == "OUT_OF_STOCK"
        assert len(server.received) == 1


def test_get_from_specific_node():
    def get_reply(request):
        return messages.get_reply(
            "n2",
            request["body"]["sku"],
            10,
            5,
            "read_replica",
            req_id=request["req_id"],
        )

    with mock_server(successful_buy) as first:
        with mock_server(get_reply) as replica:
            client = make_client(
                make_config(first, replica)
            )

            result = client.get("X", node_id="n2")

            assert result["stock"] == 10
            assert result["last_applied"] == 5
            assert result["role"] == "read_replica"

            assert len(first.received) == 0
            assert len(replica.received) == 1


def test_cancel():
    def cancel_reply(request):
        return messages.cancel_reply(
            "n1",
            request["body"]["order_id"],
            "OK",
            req_id=request["req_id"],
        )

    with mock_server(cancel_reply) as server:
        client = make_client(make_config(server))

        result = client.cancel("o1")

        assert result["status"] == "OK"
        assert result["order_id"] == "o1"


def test_status():
    def status_reply(request):
        return messages.status(
            "n1",
            "n1",
            "leader",
            1,
            "n1",
            5,
            5,
            req_id=request["req_id"],
        )

    with mock_server(status_reply) as server:
        client = make_client(make_config(server))

        result = client.status("n1")

        assert result["role"] == "leader"
        assert result["term"] == 1
        assert result["commit_index"] == 5
        assert result["last_applied"] == 5


def test_add_voter():
    def config_reply(request):
        return messages.config_reply(
            "n1",
            "OK",
            [
                {
                    "node_id": "n2",
                    "address": "127.0.0.1:7002",
                }
            ],
            req_id=request["req_id"],
        )

    with mock_server(config_reply) as server:
        client = make_client(make_config(server))

        result = client.add_voter(
            "n2", "127.0.0.1:7002"
        )

        assert result["status"] == "OK"
        assert server.received[0]["type"] == "ADD_VOTER"


def test_remove_voter():
    def config_reply(request):
        return messages.config_reply(
            "n1",
            "OK",
            [],
            req_id=request["req_id"],
        )

    with mock_server(config_reply) as server:
        client = make_client(make_config(server))

        result = client.remove_voter("n2")

        assert result["status"] == "OK"
        assert server.received[0]["type"] == "REMOVE_VOTER"


def test_mismatched_response_id():
    def wrong_reply(request):
        return messages.buy_reply(
            "n1",
            request["body"]["order_id"],
            "OK",
            False,
            1,
            req_id="incorrect-id",
        )

    with mock_server(wrong_reply) as server:
        client = make_client(
            make_config(server),
            retries=0,
        )

        with pytest.raises(ClientError):
            client.buy("X", order_id="o1")


def test_invalid_quantity():
    with mock_server(successful_buy) as server:
        client = make_client(make_config(server))

        with pytest.raises(ValueError):
            client.buy("X", qty=-1)

        assert len(server.received) == 0


def test_automatically_generated_order_id():
    with mock_server(successful_buy) as server:
        client = make_client(make_config(server))

        first = client.buy("X")
        second = client.buy("X")

        assert first["order_id"]
        assert second["order_id"]
        assert first["order_id"] != second["order_id"]
