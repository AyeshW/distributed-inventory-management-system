"""Cluster configuration: nodes, initial roles, addresses, Raft timing and injected delays."""

import itertools
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROLE_VOTER = "voter"
ROLE_SPARE = "spare"
ROLE_READ_REPLICA = "read_replica"
INITIAL_ROLES = (ROLE_VOTER, ROLE_SPARE, ROLE_READ_REPLICA)

MIN_VOTERS = 3


@dataclass(frozen=True)
class Timing:
    """Raft timing in milliseconds."""

    heartbeat_ms: int
    election_timeout_ms: tuple[int, int]
    tick_ms: int


@dataclass(frozen=True)
class Network:
    """Fault injection settings: one-way delay per region pair and a drop rate."""

    inject: bool
    # Keyed by a sorted region pair, so ("am", "eu") holds the delay of both "eu-am" and "am-eu".
    one_way_delay_ms: dict[tuple[str, str], int]
    drop_rate: float


@dataclass(frozen=True)
class NodeConfig:
    """One node that may run in the cluster."""

    node_id: str
    host: str
    port: int
    region: str
    initial_role: str
    data_dir: str

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass(frozen=True)
class ClusterConfig:
    """Every node that may ever run, plus timing and network settings."""

    cluster: str
    timing: Timing
    network: Network
    nodes: tuple[NodeConfig, ...]

    def node(self, node_id: str) -> NodeConfig:
        """The node with this id; KeyError if there is none."""
        for node in self.nodes:
            if node.node_id == node_id:
                return node
        raise KeyError(f"unknown node id {node_id!r}")

    def address(self, node_id: str) -> str:
        """The "host:port" address of a node."""
        return self.node(node_id).address

    def bootstrap_voters(self) -> list[dict[str, str]]:
        """Nodes with initial_role "voter", as {node_id, address} like the voters of a CONFIG entry."""
        return [
            {"node_id": node.node_id, "address": node.address}
            for node in self.nodes
            if node.initial_role == ROLE_VOTER
        ]

    def delay_ms(self, from_id: str, to_id: str) -> int:
        """Injected one-way delay from one node to another; 0 inside a region or when injection is off."""
        if not self.network.inject:
            return 0
        from_region = self.node(from_id).region
        to_region = self.node(to_id).region
        if from_region == to_region:
            return 0
        return self.network.one_way_delay_ms[_region_pair(from_region, to_region)]


def load_config(path: str | Path) -> ClusterConfig:
    """Read and validate a cluster config JSON file."""
    with open(path, encoding="utf-8") as file:
        try:
            data = json.load(file)
        except json.JSONDecodeError as error:
            raise ValueError(f"{path}: not valid JSON: {error}") from error
    try:
        return parse_config(data)
    except ValueError as error:
        raise ValueError(f"{path}: {error}") from error


def parse_config(data: Any) -> ClusterConfig:
    """Build a ClusterConfig from already parsed JSON, raising ValueError if it is invalid."""
    if not isinstance(data, dict):
        raise ValueError("config should be a JSON object")
    cluster = _require(data, "cluster", str, "config")
    timing = _parse_timing(_require(data, "timing", dict, "config"))
    network = _parse_network(_require(data, "network", dict, "config"))
    node_list = _require(data, "nodes", list, "config")
    nodes = tuple(_parse_node(item, position) for position, item in enumerate(node_list))

    _check_unique_node_ids(nodes)
    _check_unique_addresses(nodes)
    _check_voter_count(nodes)
    _check_region_delays(nodes, network)
    return ClusterConfig(cluster=cluster, timing=timing, network=network, nodes=nodes)


def _region_pair(region_a: str, region_b: str) -> tuple[str, str]:
    return (region_a, region_b) if region_a <= region_b else (region_b, region_a)


def _require(data: dict[str, Any], key: str, expected: type, where: str) -> Any:
    if key not in data:
        raise ValueError(f"{where}: missing {key!r}")
    value = data[key]
    # bool is a subclass of int in Python, so true/false would otherwise pass as a number.
    if isinstance(value, bool) and expected is not bool:
        valid = False
    elif expected is float:
        valid = isinstance(value, (int, float))
    else:
        valid = isinstance(value, expected)
    if not valid:
        raise ValueError(
            f"{where}: {key!r} should be {expected.__name__}, got {type(value).__name__}"
        )
    return value


def _parse_timing(data: dict[str, Any]) -> Timing:
    heartbeat_ms = _require(data, "heartbeat_ms", int, "timing")
    timeout = _require(data, "election_timeout_ms", list, "timing")
    tick_ms = _require(data, "tick_ms", int, "timing")

    valid_numbers = all(isinstance(x, int) and not isinstance(x, bool) for x in timeout)
    if len(timeout) != 2 or not valid_numbers or not 0 < timeout[0] <= timeout[1]:
        raise ValueError(
            f"timing: 'election_timeout_ms' should be [min, max] with 0 < min <= max, got {timeout}"
        )
    if heartbeat_ms <= 0 or tick_ms <= 0:
        raise ValueError("timing: 'heartbeat_ms' and 'tick_ms' must be positive")
    if heartbeat_ms >= timeout[0]:
        raise ValueError(
            "timing: 'heartbeat_ms' must be shorter than the minimum election timeout, "
            "or followers start elections while the leader is alive"
        )
    return Timing(heartbeat_ms=heartbeat_ms, election_timeout_ms=(timeout[0], timeout[1]), tick_ms=tick_ms)


def _parse_network(data: dict[str, Any]) -> Network:
    inject = _require(data, "inject", bool, "network")
    raw_delays = _require(data, "one_way_delay_ms", dict, "network")
    drop_rate = float(_require(data, "drop_rate", float, "network"))
    if not 0.0 <= drop_rate <= 1.0:
        raise ValueError(f"network: 'drop_rate' should be between 0 and 1, got {drop_rate}")

    delays: dict[tuple[str, str], int] = {}
    for key, value in raw_delays.items():
        regions = key.split("-")
        if len(regions) != 2 or not all(regions) or regions[0] == regions[1]:
            raise ValueError(
                f"network: delay key {key!r} should name two different regions, like 'eu-am'"
            )
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f"network: delay for {key!r} should be a non-negative integer")
        pair = _region_pair(regions[0], regions[1])
        if pair in delays and delays[pair] != value:
            raise ValueError(
                f"network: delay for {key!r} disagrees with its reverse; delays are symmetric"
            )
        delays[pair] = value
    return Network(inject=inject, one_way_delay_ms=delays, drop_rate=drop_rate)


def _parse_node(data: Any, position: int) -> NodeConfig:
    if not isinstance(data, dict):
        raise ValueError(f"nodes[{position}]: should be an object")
    node_id = _require(data, "node_id", str, f"nodes[{position}]")
    where = f"node {node_id!r}"
    host = _require(data, "host", str, where)
    port = _require(data, "port", int, where)
    region = _require(data, "region", str, where)
    initial_role = _require(data, "initial_role", str, where)
    data_dir = _require(data, "data_dir", str, where)

    if not 0 < port < 65536:
        raise ValueError(f"{where}: port {port} is out of range")
    if initial_role not in INITIAL_ROLES:
        raise ValueError(
            f"{where}: initial_role should be one of {', '.join(INITIAL_ROLES)}, got {initial_role!r}"
        )
    return NodeConfig(
        node_id=node_id,
        host=host,
        port=port,
        region=region,
        initial_role=initial_role,
        data_dir=data_dir.replace("{node_id}", node_id),
    )


def _check_unique_node_ids(nodes: tuple[NodeConfig, ...]) -> None:
    seen: set[str] = set()
    for node in nodes:
        if node.node_id in seen:
            raise ValueError(f"duplicate node id {node.node_id!r}")
        seen.add(node.node_id)


def _check_unique_addresses(nodes: tuple[NodeConfig, ...]) -> None:
    owner_of: dict[str, str] = {}
    for node in nodes:
        if node.address in owner_of:
            raise ValueError(
                f"nodes {owner_of[node.address]!r} and {node.node_id!r} "
                f"have the same address {node.address}"
            )
        owner_of[node.address] = node.node_id


def _check_voter_count(nodes: tuple[NodeConfig, ...]) -> None:
    voters = [node for node in nodes if node.initial_role == ROLE_VOTER]
    if len(voters) < MIN_VOTERS:
        raise ValueError(
            f"need at least {MIN_VOTERS} nodes with initial_role 'voter', found {len(voters)}"
        )


def _check_region_delays(nodes: tuple[NodeConfig, ...], network: Network) -> None:
    regions = sorted({node.region for node in nodes})
    for region_a, region_b in itertools.combinations(regions, 2):
        if (region_a, region_b) not in network.one_way_delay_ms:
            raise ValueError(
                f"network: 'one_way_delay_ms' has no delay between regions "
                f"{region_a!r} and {region_b!r} (add '{region_a}-{region_b}')"
            )
