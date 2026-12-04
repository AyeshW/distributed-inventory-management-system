
"""Fault-tolerant client for the distributed inventory service."""

import socket
import time
import uuid

from . import messages
from .config import ClusterConfig, ROLE_VOTER


class ClientError(Exception):
    """Client could not obtain a valid response."""


class Client:
    def __init__(
        self,
        config: ClusterConfig,
        client_id: str | None = None,
        timeout: float = 6.0,
        max_retries: int = 10,
        backoff: float = 0.1,
        max_backoff: float = 2.0,
    ):
        self.config = config
        self.client_id = client_id or f"client-{uuid.uuid4().hex}"
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff = backoff
        self.max_backoff = max_backoff

        if timeout <= 0 or max_retries < 0:
            raise ValueError("Invalid timeout or retry count")

        if backoff < 0 or max_backoff < 0:
            raise ValueError("Backoff must be non-negative")

        # Prefer bootstrap voters, but include other nodes
        # because membership may change at runtime.
        voters = [
            n.node_id for n in config.nodes
            if n.initial_role == ROLE_VOTER
        ]

        others = [
            n.node_id for n in config.nodes
            if n.initial_role != ROLE_VOTER
        ]

        self.nodes = voters + others

        if not self.nodes:
            raise ValueError("No configured nodes")

        self.leader_id: str | None = None

    @staticmethod
    def _new_id() -> str:
        return uuid.uuid4().hex

    def _exchange(self, node_id: str, message: dict) -> dict:
        """Send one message and receive one response."""

        node = self.config.node(node_id)
        payload = messages.encode(message)

        with socket.create_connection(
            (node.host, node.port),
            timeout=self.timeout,
        ) as connection:

            connection.settimeout(self.timeout)
            connection.sendall(payload)

            with connection.makefile("rb") as reader:
                line = reader.readline()

                if not line:
                    raise ConnectionError(
                        f"Node {node_id} closed the connection"
                    )

                response = messages.decode(line)

        if response.get("req_id") != message.get("req_id"):
            raise ClientError("Response request ID mismatch")

        return response

    def _request(
        self,
        message: dict,
        expected_type: str,
        write: bool = True,
        node_id: str | None = None,
    ) -> dict:
        """Execute a request with bounded retries."""

        # Validate before attempting any network operation.
        messages.validate(message)

        if node_id is not None:
            self.config.node(node_id)

        if write and self.leader_id in self.nodes:
            current = self.leader_id
        else:
            current = node_id or self.nodes[0]

        last_error = None
        delay = min(self.backoff, self.max_backoff)

        # [DESIGN:CLIENT_RETRY]
        for attempt in range(self.max_retries + 1):
            next_node = None

            try:
                response = self._exchange(current, message)
                response_type = response["type"]

                if response_type == messages.REDIRECT:
                    leader = response["body"]["leader_id"]

                    # [DESIGN:LEADER_DISCOVERY]
                    if leader in self.nodes and leader != current:
                        self.leader_id = leader
                        next_node = leader
                    else:
                        self.leader_id = None

                    last_error = ClientError(
                        f"Redirect from {current} to {leader}"
                    )

                elif response_type == expected_type:
                    if write:
                        self.leader_id = current

                    return response["body"]

                else:
                    raise ClientError(
                        f"Expected {expected_type}, "
                        f"received {response_type}"
                    )

            except (OSError, ValueError, ClientError) as error:
                last_error = error

                if self.leader_id == current:
                    self.leader_id = None

            if attempt == self.max_retries:
                break

            if next_node is not None:
                current = next_node

            elif node_id is not None and not write:
                # Explicitly targeted reads remain on that node.
                current = node_id

            else:
                index = self.nodes.index(current)
                current = self.nodes[
                    (index + 1) % len(self.nodes)
                ]

            # [DESIGN:BACKOFF]
            time.sleep(delay)
            delay = min(delay * 2, self.max_backoff)

        raise ClientError(
            f"{message['type']} failed after "
            f"{self.max_retries + 1} attempts. "
            f"Last error: {last_error}"
        ) from last_error

    def buy(
        self,
        sku: str,
        qty: int = 1,
        order_id: str | None = None,
    ) -> dict:
        """Buy stock using a stable order ID."""

        order_id = order_id or self._new_id()

        message = messages.buy(
            self.client_id,
            order_id,
            sku,
            qty,
            req_id=self._new_id(),
        )

        return self._request(message, messages.BUY_REPLY)

    def cancel(self, order_id: str) -> dict:
        """Cancel an existing order."""

        message = messages.cancel(
            self.client_id,
            order_id,
            req_id=self._new_id(),
        )

        return self._request(message, messages.CANCEL_REPLY)

    def add_stock(
        self,
        sku: str,
        qty: int,
        request_id: str | None = None,
    ) -> dict:
        """Add stock using a stable request ID."""

        request_id = request_id or self._new_id()

        message = messages.add_stock(
            self.client_id,
            request_id,
            sku,
            qty,
            req_id=self._new_id(),
        )

        return self._request(
            message,
            messages.ADD_STOCK_REPLY,
        )

    def get(
        self,
        sku: str,
        node_id: str | None = None,
    ) -> dict:
        """Read stock from a voter or read replica."""

        message = messages.get(
            self.client_id,
            sku,
            req_id=self._new_id(),
        )

        return self._request(
            message,
            messages.GET_REPLY,
            write=False,
            node_id=node_id,
        )

    def status(self, node_id: str) -> dict:
        """Query the status of a specific node."""

        message = messages.status_query(
            self.client_id,
            req_id=self._new_id(),
        )

        return self._request(
            message,
            messages.STATUS,
            write=False,
            node_id=node_id,
        )

    def add_voter(
        self,
        node_id: str,
        address: str | None = None,
    ) -> dict:
        """Request promotion of a node to voter."""

        address = address or self.config.address(node_id)

        message = messages.add_voter(
            self.client_id,
            node_id,
            address,
            req_id=self._new_id(),
        )

        return self._request(
            message,
            messages.CONFIG_REPLY,
        )

    def remove_voter(self, node_id: str) -> dict:
        """Request removal of a voter."""

        message = messages.remove_voter(
            self.client_id,
            node_id,
            req_id=self._new_id(),
        )

        return self._request(
            message,
            messages.CONFIG_REPLY,
        )
