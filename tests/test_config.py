"""Tests for gdis.config: loading the cluster files, delays and validation."""

import itertools
import json
from pathlib import Path
from typing import Any

import pytest

from gdis.config import Timing, load_config

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


def make_config(inject: bool = True) -> dict[str, Any]:
    """A small valid config: three voters in eu, am, ap and a spare in eu."""
    return {
        "cluster": "test",
        "timing": {"heartbeat_ms": 300, "election_timeout_ms": [1500, 3000], "tick_ms": 50},
        "network": {
            "inject": inject,
            "one_way_delay_ms": {"eu-am": 45, "eu-ap": 75, "am-ap": 145},
            "drop_rate": 0.0,
        },
        "nodes": [
            {"node_id": "n1", "host": "127.0.0.1", "port": 7001, "region": "eu",
             "initial_role": "voter", "data_dir": "./data/{node_id}"},
            {"node_id": "n2", "host": "127.0.0.1", "port": 7002, "region": "am",
             "initial_role": "voter", "data_dir": "./data/{node_id}"},
            {"node_id": "n3", "host": "127.0.0.1", "port": 7003, "region": "ap",
             "initial_role": "voter", "data_dir": "./data/{node_id}"},
            {"node_id": "n4", "host": "127.0.0.1", "port": 7004, "region": "eu",
             "initial_role": "spare", "data_dir": "./data/{node_id}"},
        ],
    }


def write_config(tmp_path: Path, data: dict[str, Any]) -> Path:
    path = tmp_path / "cluster.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def test_local_config_loads() -> None:
    config = load_config(CONFIG_DIR / "cluster.local.json")
    assert [node.node_id for node in config.nodes] == [
        "n1", "n2", "n3", "n4", "n5", "r1", "r2", "r3",
    ]
    assert config.bootstrap_voters() == [
        {"node_id": "n1", "address": "127.0.0.1:7001"},
        {"node_id": "n2", "address": "127.0.0.1:7002"},
        {"node_id": "n3", "address": "127.0.0.1:7003"},
    ]
    assert config.node("n5").initial_role == "spare"
    assert config.node("r3").initial_role == "read_replica"
    assert config.node("r3").region == "ap"
    assert config.address("r2") == "127.0.0.1:7102"
    assert config.node("n1").data_dir == "./data/n1"
    assert config.timing == Timing(heartbeat_ms=300, election_timeout_ms=(1500, 3000), tick_ms=50)


def test_vms_config_loads() -> None:
    config = load_config(CONFIG_DIR / "cluster.vms.json")
    assert [voter["node_id"] for voter in config.bootstrap_voters()] == ["n1", "n2", "n3"]
    assert config.address("n1") == "svm-11.cs.helsinki.fi:7001"
    assert config.address("n2") == "svm-11-2.cs.helsinki.fi:7001"
    assert config.address("n3") == "svm-11-3.cs.helsinki.fi:7001"
    assert config.address("n4") == "svm-11.cs.helsinki.fi:7002"
    assert config.address("n5") == "svm-11-2.cs.helsinki.fi:7002"
    assert config.address("r3") == "svm-11-3.cs.helsinki.fi:7101"
    assert config.node("n4").data_dir == "/tmp/gdis-n4"


def test_delay_is_symmetric(tmp_path: Path) -> None:
    config = load_config(write_config(tmp_path, make_config(inject=True)))
    ids = [node.node_id for node in config.nodes]
    for a, b in itertools.permutations(ids, 2):
        assert config.delay_ms(a, b) == config.delay_ms(b, a)
    assert config.delay_ms("n1", "n2") == 45
    assert config.delay_ms("n3", "n1") == 75
    assert config.delay_ms("n2", "n3") == 145


def test_delay_key_order_does_not_matter(tmp_path: Path) -> None:
    data = make_config(inject=True)
    data["network"]["one_way_delay_ms"] = {"am-eu": 45, "ap-eu": 75, "ap-am": 145}
    config = load_config(write_config(tmp_path, data))
    assert config.delay_ms("n1", "n2") == 45


def test_delay_is_zero_inside_a_region(tmp_path: Path) -> None:
    config = load_config(write_config(tmp_path, make_config(inject=True)))
    assert config.node("n1").region == config.node("n4").region
    assert config.delay_ms("n1", "n4") == 0
    assert config.delay_ms("n1", "n1") == 0


def test_delay_is_zero_when_injection_is_off(tmp_path: Path) -> None:
    config = load_config(write_config(tmp_path, make_config(inject=False)))
    ids = [node.node_id for node in config.nodes]
    for a, b in itertools.permutations(ids, 2):
        assert config.delay_ms(a, b) == 0


def test_rejects_duplicate_node_id(tmp_path: Path) -> None:
    data = make_config()
    data["nodes"][3]["node_id"] = "n1"
    with pytest.raises(ValueError, match="duplicate node id 'n1'"):
        load_config(write_config(tmp_path, data))


def test_rejects_duplicate_address(tmp_path: Path) -> None:
    data = make_config()
    data["nodes"][3]["port"] = 7001
    with pytest.raises(ValueError, match="same address 127.0.0.1:7001"):
        load_config(write_config(tmp_path, data))


def test_rejects_fewer_than_three_voters(tmp_path: Path) -> None:
    data = make_config()
    data["nodes"][2]["initial_role"] = "read_replica"
    with pytest.raises(ValueError, match="at least 3 nodes with initial_role 'voter', found 2"):
        load_config(write_config(tmp_path, data))


def test_rejects_missing_region_pair(tmp_path: Path) -> None:
    data = make_config()
    del data["network"]["one_way_delay_ms"]["am-ap"]
    with pytest.raises(ValueError, match="no delay between regions 'am' and 'ap'"):
        load_config(write_config(tmp_path, data))


def test_rejects_unknown_initial_role(tmp_path: Path) -> None:
    data = make_config()
    data["nodes"][3]["initial_role"] = "learner"
    with pytest.raises(ValueError, match="node 'n4': initial_role should be one of"):
        load_config(write_config(tmp_path, data))


def test_rejects_missing_node_field(tmp_path: Path) -> None:
    data = make_config()
    del data["nodes"][1]["port"]
    with pytest.raises(ValueError, match="node 'n2': missing 'port'"):
        load_config(write_config(tmp_path, data))


def test_unknown_node_id_raises_key_error() -> None:
    config = load_config(CONFIG_DIR / "cluster.local.json")
    with pytest.raises(KeyError, match="n9"):
        config.node("n9")
