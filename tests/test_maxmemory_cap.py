#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import argparse
import ast
import logging
import os
from types import SimpleNamespace

import pytest
import redis

from redisbench_admin.run.args import maxmemory_pct_arg
from redisbench_admin.run.common import (
    GIB,
    _compute_maxmemory_cap_bytes,
    apply_maxmemory_cap,
    resolve_maxmemory_pct,
)
from redisbench_admin.run_local import local_db
from redisbench_admin.run_local.args import create_run_local_arguments
from redisbench_admin.run_remote import remote_db
from redisbench_admin.run_remote.args import create_run_remote_arguments


class FakeRedis:
    """Just enough of a redis client for the cap and the db spin paths."""

    def __init__(
        self,
        total_system_memory=128 * GIB,
        maxmemory=0,
        used_memory=1024**2,
        port=6379,
        events=None,
        info_raises=False,
    ):
        self.total_system_memory = total_system_memory
        self.maxmemory = maxmemory
        self.used_memory = used_memory
        self.port = port
        self.events = events if events is not None else []
        self.info_raises = info_raises
        self.config_set_calls = []
        self.connection_pool = SimpleNamespace(
            connection_kwargs={"host": "127.0.0.1", "port": port}
        )

    def info(self, section=None):
        if self.info_raises:
            raise redis.exceptions.ConnectionError("boom")
        if section == "memory":
            info = {"used_memory": self.used_memory}
            if self.total_system_memory is not None:
                info["total_system_memory"] = self.total_system_memory
            return info
        return {}

    def config_get(self, key):
        # like the real client, values come back as strings
        return {key: str(self.maxmemory)}

    def config_set(self, key, value):
        self.config_set_calls.append((key, value))
        self.maxmemory = value
        self.events.append(("config_set", self.port, value))

    def ping(self):
        return True

    def client_setname(self, _name):
        pass

    def flushall(self):
        pass


# --- precedence / validation -------------------------------------------------


@pytest.mark.parametrize(
    "dbconfig",
    [
        {"maxmemory_pct": 50},
        [{"tool": "memtier_benchmark"}, {"maxmemory_pct": 50}],
    ],
)
def test_resolve_reads_spec_in_both_dbconfig_formats(dbconfig):
    assert resolve_maxmemory_pct(None, {"dbconfig": dbconfig}) == 50


def test_resolve_precedence():
    spec = {"dbconfig": {"maxmemory_pct": 50}}
    # neither CLI nor spec -> no cap
    assert resolve_maxmemory_pct(None, {}) is None
    assert resolve_maxmemory_pct(None, {"dbconfig": {"init_commands": []}}) is None
    # spec only
    assert resolve_maxmemory_pct(None, spec) == 50
    # CLI wins over the spec
    assert resolve_maxmemory_pct(80, spec) == 80
    # CLI only
    assert resolve_maxmemory_pct(80, {}) == 80
    # CLI 0 explicitly disables the spec cap
    assert resolve_maxmemory_pct(0, spec) is None
    # spec 0 also means no cap
    assert resolve_maxmemory_pct(None, {"dbconfig": {"maxmemory_pct": 0}}) is None


def test_resolve_accepts_integral_strings_and_floats():
    assert resolve_maxmemory_pct(None, {"dbconfig": {"maxmemory_pct": "75"}}) == 75
    assert resolve_maxmemory_pct(None, {"dbconfig": {"maxmemory_pct": 75.0}}) == 75
    assert resolve_maxmemory_pct(None, {"dbconfig": {"maxmemory_pct": 100}}) == 100


@pytest.mark.parametrize(
    "bad_value", ["eighty", "", 101, -1, 50.5, True, None, [80], {"pct": 80}]
)
def test_resolve_invalid_spec_value_warns_and_skips(bad_value, caplog):
    spec = {"dbconfig": {"maxmemory_pct": bad_value}}
    with caplog.at_level(logging.WARNING):
        assert resolve_maxmemory_pct(None, spec) is None
    if bad_value is not None:  # an explicit null is the same as unset
        assert "Ignoring invalid dbconfig.maxmemory_pct" in caplog.text


def test_resolve_invalid_cli_value_warns_and_does_not_fall_back_to_spec(caplog):
    spec = {"dbconfig": {"maxmemory_pct": 50}}
    with caplog.at_level(logging.WARNING):
        assert resolve_maxmemory_pct(150, spec) is None
    assert "Ignoring invalid --maxmemory-pct" in caplog.text


def test_cli_flag_parsing():
    for create_args in (create_run_local_arguments, create_run_remote_arguments):
        parser = create_args(argparse.ArgumentParser())
        assert parser.parse_args([]).maxmemory_pct is None
        assert parser.parse_args(["--maxmemory-pct", "80"]).maxmemory_pct == 80
        assert parser.parse_args(["--maxmemory-pct", "0"]).maxmemory_pct == 0
        for bad in ("101", "-5", "abc", "50.5"):
            with pytest.raises(SystemExit):
                parser.parse_args(["--maxmemory-pct", bad])
        # the negative flag is gone
        with pytest.raises(SystemExit):
            parser.parse_args(["--no-maxmemory-cap"])
    with pytest.raises(argparse.ArgumentTypeError):
        maxmemory_pct_arg("101")


# --- cap arithmetic ------------------------------------------------------------


def test_compute_cap_pct_wins_on_large_hosts():
    assert _compute_maxmemory_cap_bytes(128 * GIB, 80) == int(128 * GIB * 0.8)


def test_compute_cap_is_pct_on_small_hosts():
    assert _compute_maxmemory_cap_bytes(8 * GIB, 90) == int(8 * GIB * 0.9)
    assert _compute_maxmemory_cap_bytes(2 * GIB, 50) == GIB


def test_compute_cap_grows_monotonically_with_the_host():
    # no step around any host size: a slightly bigger host never gets less
    sizes = [4 * GIB - 1, 4 * GIB, 4 * GIB + 1, int(4.5 * GIB), 5 * GIB]
    caps = [_compute_maxmemory_cap_bytes(s, 80) for s in sizes]
    assert caps == sorted(caps)
    assert _compute_maxmemory_cap_bytes(4 * GIB + 1, 80) > 3 * GIB


# --- apply_maxmemory_cap -------------------------------------------------------


def test_apply_is_a_no_op_without_opt_in():
    conn = FakeRedis()
    conn.info = None  # any call to INFO would blow up
    conn.config_get = None
    assert apply_maxmemory_cap([conn], {}, None) is None
    assert apply_maxmemory_cap([conn], {"dbconfig": {"maxmemory_pct": 80}}, 0) is None
    assert conn.config_set_calls == []


def test_apply_standalone_from_spec():
    conn = FakeRedis(total_system_memory=128 * GIB)
    result = apply_maxmemory_cap([conn], {"dbconfig": {"maxmemory_pct": 80}})
    expected = int(128 * GIB * 0.8)
    assert result == [expected]
    assert conn.config_set_calls == [("maxmemory", expected)]


def test_apply_cli_overrides_spec():
    conn = FakeRedis(total_system_memory=128 * GIB)
    result = apply_maxmemory_cap([conn], {"dbconfig": {"maxmemory_pct": 80}}, 50)
    assert result == [64 * GIB]


def test_apply_splits_the_host_budget_across_every_shard():
    conns = [FakeRedis(total_system_memory=128 * GIB, port=p) for p in range(3)]
    result = apply_maxmemory_cap(conns, {"dbconfig": {"maxmemory_pct": 75}})
    per_shard = int(128 * GIB * 0.75) // 3
    assert result == [per_shard] * 3
    for conn in conns:
        assert conn.config_set_calls == [("maxmemory", per_shard)]
    # all shards together stay within the host budget
    assert sum(result) <= int(128 * GIB * 0.75)


def test_apply_split_on_a_small_host():
    conns = [FakeRedis(total_system_memory=8 * GIB, port=p) for p in range(4)]
    assert apply_maxmemory_cap(conns, {"dbconfig": {"maxmemory_pct": 50}}) == [
        GIB
    ] * 4


def test_apply_never_raises_an_existing_lower_maxmemory(caplog):
    lower = FakeRedis(total_system_memory=128 * GIB, maxmemory=GIB, port=1)
    higher = FakeRedis(total_system_memory=128 * GIB, maxmemory=100 * GIB, port=2)
    with caplog.at_level(logging.INFO):
        result = apply_maxmemory_cap(
            [lower, higher], {"dbconfig": {"maxmemory_pct": 50}}
        )
    per_shard = 32 * GIB
    assert result == [GIB, per_shard]
    assert lower.config_set_calls == []
    assert higher.config_set_calls == [("maxmemory", per_shard)]
    assert "keeping existing maxmemory={}".format(GIB) in caplog.text
    assert "lowered maxmemory from {} to {}".format(100 * GIB, per_shard) in (
        caplog.text
    )


def test_apply_skips_shards_it_cannot_read(caplog):
    broken = FakeRedis(info_raises=True, port=1)
    no_total = FakeRedis(total_system_memory=None, port=2)
    ok = FakeRedis(total_system_memory=128 * GIB, port=3)
    with caplog.at_level(logging.WARNING):
        result = apply_maxmemory_cap(
            [broken, no_total, ok], {"dbconfig": {"maxmemory_pct": 30}}
        )
    assert result == [None, None, int(128 * GIB * 0.3) // 3]
    assert broken.config_set_calls == [] and no_total.config_set_calls == []
    assert "failed to apply" in caplog.text
    assert "no total_system_memory" in caplog.text


def test_apply_never_sends_maxmemory_zero():
    # 1% of 1 KiB split across 20 shards rounds down to 0, which Redis would
    # read as "no limit"
    conns = [FakeRedis(total_system_memory=1024, port=p) for p in range(20)]
    assert apply_maxmemory_cap(conns, {"dbconfig": {"maxmemory_pct": 1}}) == [
        None
    ] * 20
    assert all(c.config_set_calls == [] for c in conns)


def test_apply_warns_when_used_memory_is_already_above_the_cap(caplog):
    conn = FakeRedis(total_system_memory=16 * GIB, used_memory=10 * GIB)
    with caplog.at_level(logging.WARNING):
        apply_maxmemory_cap([conn], {"dbconfig": {"maxmemory_pct": 50}})
    assert "is already above maxmemory" in caplog.text


def test_apply_against_a_real_redis():
    if "RTS_PORT" not in os.environ:
        pytest.skip("requires the RTS docker sidecar (RTS_PORT)")
    # not decoded, like the connections of the run paths
    conn = redis.Redis(port=int(os.environ["RTS_PORT"]))
    original = conn.config_get("maxmemory")["maxmemory"]
    try:
        conn.config_set("maxmemory", 0)
        total = int(conn.info("memory")["total_system_memory"])
        (applied,) = apply_maxmemory_cap([conn], {"dbconfig": {"maxmemory_pct": 1}})
        assert applied == _compute_maxmemory_cap_bytes(total, 1)
        assert int(conn.config_get("maxmemory")["maxmemory"]) == applied
        # a lower existing value is kept
        lower = applied // 2
        conn.config_set("maxmemory", lower)
        assert apply_maxmemory_cap([conn], {"dbconfig": {"maxmemory_pct": 1}}) == [
            lower
        ]
        assert int(conn.config_get("maxmemory")["maxmemory"]) == lower
    finally:
        conn.config_set("maxmemory", original)


# --- wiring into the run paths ---------------------------------------------------


def _record_pre_steps(events):
    def fake_run_redis_pre_steps(benchmark_config, conn, required_modules):
        events.append(("pre_steps", conn.port))
        return "7.4.0", {}

    return fake_run_redis_pre_steps


@pytest.mark.parametrize("create_before_load", [False, True])
def test_local_standalone_applies_cli_cap_before_pre_steps(
    monkeypatch, tmp_path, create_before_load
):
    monkeypatch.delenv("SEARCH_CLUSTERSET", raising=False)
    monkeypatch.delenv("SEARCH_CREATE_BEFORE_LOAD", raising=False)
    events = []
    conn = FakeRedis(total_system_memory=64 * GIB, port=6379, events=events)
    monkeypatch.setattr(local_db.redis, "Redis", lambda **_kwargs: conn)
    monkeypatch.setattr(local_db, "run_redis_pre_steps", _record_pre_steps(events))
    parser = create_run_local_arguments(argparse.ArgumentParser())
    args = parser.parse_args(["--skip-redis-spin", "1", "--maxmemory-pct", "25"])
    benchmark_config = {
        "dbconfig": {"maxmemory_pct": 80, "create_before_load": create_before_load}
    }

    local_db.local_db_spin(
        "redis-server",
        args,
        benchmark_config,
        None,
        None,
        str(tmp_path),
        None,
        [],
        None,
        "oss-standalone",
        1,
    )

    # the CLI value (25) wins over the spec (80), and lands before the pre steps
    assert events == [("config_set", 6379, 16 * GIB), ("pre_steps", 6379)]


@pytest.mark.parametrize("create_before_load", [False, True])
def test_local_cluster_caps_every_shard_before_pre_steps(
    monkeypatch, tmp_path, create_before_load
):
    monkeypatch.delenv("SEARCH_CLUSTERSET", raising=False)
    monkeypatch.delenv("SEARCH_CREATE_BEFORE_LOAD", raising=False)
    events = []
    shard_count = 4
    conns = [
        FakeRedis(total_system_memory=64 * GIB, port=30000 + n, events=events)
        for n in range(shard_count)
    ]
    processes = [SimpleNamespace(pid=n) for n in range(shard_count)]
    monkeypatch.setattr(
        local_db,
        "spin_up_local_redis_cluster",
        lambda *_args, **_kwargs: (processes, conns),
    )
    monkeypatch.setattr(
        local_db, "setup_redis_cluster_from_conns", lambda *_args, **_kw: True
    )
    monkeypatch.setattr(local_db, "is_process_alive", lambda _p: True)
    monkeypatch.setattr(local_db, "cluster_init_steps", lambda *_args, **_kw: [])
    monkeypatch.setattr(local_db, "run_redis_pre_steps", _record_pre_steps(events))
    parser = create_run_local_arguments(argparse.ArgumentParser())
    args = parser.parse_args(["--port", "30000"])
    benchmark_config = {
        "dbconfig": {"maxmemory_pct": 50, "create_before_load": create_before_load}
    }

    local_db.local_db_spin(
        "redis-server",
        args,
        benchmark_config,
        None,
        None,
        str(tmp_path),
        None,
        [],
        None,
        "oss-cluster",
        shard_count,
    )

    per_shard = 32 * GIB // shard_count
    cap_events = [e for e in events if e[0] == "config_set"]
    assert cap_events == [("config_set", c.port, per_shard) for c in conns]
    # every cap lands before the first pre step
    first_pre_step = next(i for i, e in enumerate(events) if e[0] == "pre_steps")
    assert all(events.index(e) < first_pre_step for e in cap_events)
    expected_pre_steps = shard_count if create_before_load else 1
    assert len([e for e in events if e[0] == "pre_steps"]) == expected_pre_steps


def _remote_db_spin(benchmark_config, setup_type, shard_count, maxmemory_pct):
    return remote_db.remote_db_spin(
        ["memtier_benchmark"],
        benchmark_config,
        "10.0.0.2",
        None,
        None,
        "/tmp",
        "/tmp",
        None,
        "test.log",
        [],
        0,
        6379,
        "10.0.0.1",
        "10.0.0.1",
        "setup",
        setup_type,
        shard_count,
        22,
        22,
        "/tmp/rnd",
        "test",
        "0",
        "branch",
        "org",
        "repo",
        "sha",
        "ubuntu",
        "key.pem",
        "bucket",
        "path",
        skip_redis_setup=True,
        cluster_start_port=20000,
        maxmemory_pct=maxmemory_pct,
    )


@pytest.mark.parametrize(
    "setup_type,shard_count,create_before_load",
    [
        ("oss-standalone", 1, False),
        ("oss-standalone", 1, True),
        ("oss-cluster", 3, False),
        ("oss-cluster", 3, True),
    ],
)
def test_remote_applies_cli_cap_to_every_shard_before_load_and_pre_steps(
    monkeypatch, setup_type, shard_count, create_before_load
):
    monkeypatch.delenv("SEARCH_CLUSTERSET", raising=False)
    monkeypatch.delenv("SEARCH_CREATE_BEFORE_LOAD", raising=False)
    events = []
    conns = {}

    def fake_ssh_tunnel_redisconn(port, *_args, **_kwargs):
        conns[port] = FakeRedis(total_system_memory=96 * GIB, port=port, events=events)
        return conns[port], None

    def fake_dataset_load(*_args, **_kwargs):
        events.append(("dataset_load", None))
        return None, None, None, None

    monkeypatch.setattr(remote_db, "ssh_tunnel_redisconn", fake_ssh_tunnel_redisconn)
    monkeypatch.setattr(
        remote_db, "check_dataset_remote_requirements", fake_dataset_load
    )
    monkeypatch.setattr(remote_db, "run_redis_pre_steps", _record_pre_steps(events))
    benchmark_config = {
        "dbconfig": {"maxmemory_pct": 90, "create_before_load": create_before_load}
    }

    _remote_db_spin(benchmark_config, setup_type, shard_count, maxmemory_pct=50)

    # the CLI value (50) wins over the spec (90): 48 GiB host budget
    per_shard = 48 * GIB // shard_count
    assert len(conns) == shard_count
    assert events[:shard_count] == [
        ("config_set", port, per_shard) for port in conns
    ]
    assert ("dataset_load", None) in events
    assert len([e for e in events if e[0] == "pre_steps"]) == (
        shard_count if create_before_load else 1
    )


def test_remote_without_opt_in_sends_nothing(monkeypatch):
    monkeypatch.delenv("SEARCH_CLUSTERSET", raising=False)
    monkeypatch.delenv("SEARCH_CREATE_BEFORE_LOAD", raising=False)
    events = []
    conn = FakeRedis(port=6379, events=events)
    conn.config_get = None  # any CONFIG GET would blow up
    monkeypatch.setattr(remote_db, "ssh_tunnel_redisconn", lambda *_a, **_k: (conn, None))
    monkeypatch.setattr(
        remote_db,
        "check_dataset_remote_requirements",
        lambda *_a, **_k: (None, None, None, None),
    )
    monkeypatch.setattr(remote_db, "run_redis_pre_steps", _record_pre_steps(events))

    _remote_db_spin({}, "oss-standalone", 1, maxmemory_pct=None)

    assert conn.config_set_calls == []
    assert events == [("pre_steps", 6379)]


def test_run_remote_passes_the_cli_flag_to_remote_db_spin():
    """run_remote_command_logic needs terraform and ssh to execute, so the
    wiring of --maxmemory-pct into remote_db_spin is checked statically."""
    with open("redisbench_admin/run_remote/run_remote.py", "r") as source_file:
        tree = ast.parse(source_file.read())
    calls = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name)
        and n.func.id == "remote_db_spin"
    ]
    assert calls, "remote_db_spin is no longer called from run_remote.py"
    for call in calls:
        kwargs = {k.arg: ast.unparse(k.value) for k in call.keywords}
        assert kwargs.get("maxmemory_pct") == "args.maxmemory_pct"
