#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import os

import pytest
import redis

from redisbench_admin.run.metrics import (
    COMMAND_METRIC_DERIVED_LABELS,
    COMMANDSTATS_METRIC_PREFIX,
    LATENCYSTATS_METRIC_PREFIX,
    collect_redis_metrics,
    commandstats_latencystats_process_name,
    parse_command_metric_name,
    set_server_side_metric_labels,
)
from redisbench_admin.run_local.run_local import (
    export_redis_metrics as export_redis_metrics_local,
)
from redisbench_admin.run_remote.run_remote import (
    export_redis_metrics as export_redis_metrics_remote,
)

CMD = COMMANDSTATS_METRIC_PREFIX
LAT = LATENCYSTATS_METRIC_PREFIX


def _legacy_process_name(metric_name, prefix):
    """The first-underscore split this module replaced, kept as a reference."""
    command_and_metric_and_shard = metric_name[len(prefix) :]
    command = (
        command_and_metric_and_shard[0]
        + command_and_metric_and_shard[1:].split("_", 1)[0]
    )
    metric_and_shard = command_and_metric_and_shard[1:].split("_", 1)[1]
    metric = metric_and_shard
    shard = "1"
    if "_shard_" in metric_and_shard:
        metric = metric_and_shard.split("_shard_")[0]
        shard = metric_and_shard.split("_shard_")[1]
    return command, metric, shard, metric_and_shard


@pytest.mark.parametrize(
    "metric_name,prefix,expected",
    [
        # plain commands, unchanged from before
        (CMD + "get_calls", CMD, ("get", "calls", "1", "calls")),
        (CMD + "set_usec", CMD, ("set", "usec", "1", "usec")),
        (
            CMD + "get_usec_per_call",
            CMD,
            ("get", "usec_per_call", "1", "usec_per_call"),
        ),
        (
            CMD + "set_rejected_calls",
            CMD,
            ("set", "rejected_calls", "1", "rejected_calls"),
        ),
        (CMD + "set_failed_calls", CMD, ("set", "failed_calls", "1", "failed_calls")),
        (LAT + "get_p50", LAT, ("get", "p50", "1", "p50")),
        (LAT + "set_p99.9", LAT, ("set", "p99.9", "1", "p99.9")),
        # subcommands
        (CMD + "client|list_calls", CMD, ("client|list", "calls", "1", "calls")),
        (LAT + "config|get_p99", LAT, ("config|get", "p99", "1", "p99")),
        # module commands
        (
            CMD + "ft.search_usec_per_call",
            CMD,
            ("ft.search", "usec_per_call", "1", "usec_per_call"),
        ),
        (CMD + "json.set_calls", CMD, ("json.set", "calls", "1", "calls")),
        (LAT + "ts.mrange_p50", LAT, ("ts.mrange", "p50", "1", "p50")),
        (CMD + "ft.config|get_calls", CMD, ("ft.config|get", "calls", "1", "calls")),
        # command names containing "_": used to be folded into a shorter command
        (CMD + "sort_ro_calls", CMD, ("sort_ro", "calls", "1", "calls")),
        (
            CMD + "eval_ro_usec_per_call",
            CMD,
            ("eval_ro", "usec_per_call", "1", "usec_per_call"),
        ),
        (CMD + "evalsha_ro_usec", CMD, ("evalsha_ro", "usec", "1", "usec")),
        (
            CMD + "fcall_ro_failed_calls",
            CMD,
            ("fcall_ro", "failed_calls", "1", "failed_calls"),
        ),
        (
            CMD + "bitfield_ro_rejected_calls",
            CMD,
            ("bitfield_ro", "rejected_calls", "1", "rejected_calls"),
        ),
        (
            CMD + "georadiusbymember_ro_calls",
            CMD,
            ("georadiusbymember_ro", "calls", "1", "calls"),
        ),
        (LAT + "eval_ro_p50", LAT, ("eval_ro", "p50", "1", "p50")),
        (LAT + "georadius_ro_p99.9", LAT, ("georadius_ro", "p99.9", "1", "p99.9")),
        (CMD + "ft._list_calls", CMD, ("ft._list", "calls", "1", "calls")),
        (
            CMD + "json.debug|memory_calls",
            CMD,
            ("json.debug|memory", "calls", "1", "calls"),
        ),
        # a leading underscore is part of the command (e.g. RediSearch's _FT.SEARCH)
        (CMD + "_ft.search_calls", CMD, ("_ft.search", "calls", "1", "calls")),
        (LAT + "_ft.search_p50", LAT, ("_ft.search", "p50", "1", "p50")),
        # shard suffix, appended last by collect_redis_metrics
        (CMD + "get_calls_shard_2", CMD, ("get", "calls", "2", "calls_shard_2")),
        (
            CMD + "sort_ro_usec_per_call_shard_12",
            CMD,
            ("sort_ro", "usec_per_call", "12", "usec_per_call_shard_12"),
        ),
        (
            LAT + "eval_ro_p99.9_shard_3",
            LAT,
            ("eval_ro", "p99.9", "3", "p99.9_shard_3"),
        ),
        # unknown metric: historical first-underscore split
        (CMD + "get_newmetric", CMD, ("get", "newmetric", "1", "newmetric")),
    ],
)
def test_parse_command_metric_name(metric_name, prefix, expected):
    assert parse_command_metric_name(metric_name, prefix) == expected


@pytest.mark.parametrize(
    "metric_name,prefix",
    [
        (CMD + "get_calls", CMD),
        (CMD + "client|list_usec_per_call", CMD),
        (CMD + "ft.search_calls_shard_2", CMD),
        (CMD + "_ft.search_usec", CMD),
        (LAT + "get_p50", LAT),
        (LAT + "set_p99.9_shard_4", LAT),
        (LAT + "json.set_p99", LAT),
    ],
)
def test_names_without_underscore_in_command_parse_as_before(metric_name, prefix):
    assert parse_command_metric_name(metric_name, prefix) == _legacy_process_name(
        metric_name, prefix
    )


@pytest.mark.parametrize(
    "metric_name,prefix",
    [
        (CMD, CMD),
        (CMD + "g", CMD),
        (CMD + "getcalls", CMD),
        (CMD + "_", CMD),
        (CMD + "_calls", CMD),
        (LAT, LAT),
        # prefix not at offset 0
        ("shard_" + CMD + "get_calls", CMD),
        # case sensitive, Redis emits these in lower case
        (CMD.upper() + "get_calls", CMD),
        # other sections
        ("memory_used_memory", CMD),
        (CMD + "get_calls", LAT),
    ],
)
def test_unparseable_names_return_none_without_raising(metric_name, prefix):
    assert parse_command_metric_name(metric_name, prefix) is None


def test_non_numeric_shard_suffix_is_not_a_shard():
    assert parse_command_metric_name(CMD + "x_shard_y_calls", CMD) == (
        "x_shard_y",
        "calls",
        "1",
        "calls",
    )


def test_process_name_sets_all_labels():
    labels = {"version": "7.4.0", "branch": "unstable"}
    commandstats_latencystats_process_name(
        CMD + "sort_ro_usec_per_call_shard_2", CMD, "oss-cluster-3", labels
    )
    assert labels == {
        "version": "7.4.0",
        "branch": "unstable",
        "metric": "usec_per_call",
        "command": "sort_ro",
        "command_and_metric": "sort_ro - usec_per_call",
        "command_and_metric_and_setup": "sort_ro - usec_per_call - oss-cluster-3",
        "command_and_setup": "sort_ro - oss-cluster-3",
        "shard": "2",
        "metric_and_shard": "usec_per_call_shard_2",
        "command_and_metric_and_version": "sort_ro - usec_per_call - 7.4.0",
        "command_and_metric_and_setup_and_version": "sort_ro - usec_per_call - oss-cluster-3 - 7.4.0",
        "command_and_metric_and_branch": "sort_ro - usec_per_call - unstable",
        "command_and_metric_and_setup_and_branch": "sort_ro - usec_per_call - oss-cluster-3 - unstable",
    }


def test_process_name_ignores_other_prefixes():
    labels = {"metric": CMD + "get_calls", "command": "get"}
    commandstats_latencystats_process_name(CMD + "get_calls", LAT, "oss", labels)
    assert labels == {"metric": CMD + "get_calls", "command": "get"}


def test_process_name_drops_stale_labels_on_unparseable_name():
    labels = {"branch": "unstable"}
    commandstats_latencystats_process_name(CMD + "get_calls", CMD, "oss", labels)
    assert labels["command"] == "get"
    labels["metric"] = CMD + "g"
    commandstats_latencystats_process_name(CMD + "g", CMD, "oss", labels)
    assert labels == {"branch": "unstable", "metric": CMD + "g"}


def test_set_server_side_metric_labels_on_a_reused_dict():
    labels = {"version": "7.4.0"}
    set_server_side_metric_labels(CMD + "sort_ro_calls", "oss", labels)
    assert labels["command"] == "sort_ro"
    assert labels["metric"] == "calls"
    set_server_side_metric_labels(LAT + "eval_ro_p50", "oss", labels)
    assert labels["command"] == "eval_ro"
    assert labels["metric"] == "p50"
    # a non per-command metric must not inherit the previous command's labels
    set_server_side_metric_labels("memory_used_memory", "oss", labels)
    assert labels == {"version": "7.4.0", "metric": "memory_used_memory"}
    for label in COMMAND_METRIC_DERIVED_LABELS:
        assert label not in labels


@pytest.mark.parametrize(
    "export_redis_metrics", [export_redis_metrics_local, export_redis_metrics_remote]
)
def test_export_redis_metrics_underscore_commands(export_redis_metrics):
    rts_host = os.environ.get("RTS_DATASINK_HOST", None)
    rts_port = os.environ.get("RTS_PORT", None)
    if rts_port is None or rts_host is None:
        pytest.skip(
            "RTS_PORT and RTS_DATASINK_HOST environment variables are required for this test"
        )
    rts = redis.Redis(port=rts_port, host=rts_host)
    rts.ping()
    rts.rpush("issue-547-list", 3, 1, 2)
    rts.execute_command("SORT", "issue-547-list")
    rts.execute_command("SORT_RO", "issue-547-list")
    rts.execute_command("SORT_RO", "issue-547-list")
    rts.execute_command("EVAL_RO", "return 1", 0)
    rts.execute_command("CLIENT", "LIST")
    rts.execute_command("JSON.SET", "issue-547-json", "$", "1")

    time_ms, _, overall_end_time_metrics = collect_redis_metrics([rts])
    assert CMD + "sort_ro_calls" in overall_end_time_metrics
    assert LAT + "sort_ro_p50" in overall_end_time_metrics

    test_name = "issue-547-{}".format(export_redis_metrics.__module__.split(".")[1])
    datapoint_errors, _ = export_redis_metrics(
        "7.4.0",
        time_ms,
        overall_end_time_metrics,
        rts,
        "setup_name",
        "oss-standalone",
        test_name,
        None,
        "org",
        "repo",
        "env",
    )
    assert datapoint_errors == 0
    ts_prefix = "ci.benchmarks.redislabs/env/org/repo/{}/by.version/7.4.0/benchmark_end/setup_name/".format(
        test_name
    )
    for metric_name, command, metric in [
        (CMD + "sort_ro_calls", "sort_ro", "calls"),
        (CMD + "sort_calls", "sort", "calls"),
        (LAT + "sort_ro_p50", "sort_ro", "p50"),
        (CMD + "eval_ro_usec_per_call", "eval_ro", "usec_per_call"),
        (CMD + "client|list_calls", "client|list", "calls"),
        (CMD + "json.set_calls", "json.set", "calls"),
    ]:
        labels = rts.ts().info(ts_prefix + metric_name).labels
        assert labels["command"] == command, metric_name
        assert labels["metric"] == metric, metric_name
        assert labels["shard"] == "1", metric_name

    sort_ro_series = rts.ts().queryindex(
        ["test_name={}".format(test_name), "command=sort_ro"]
    )
    assert ts_prefix + CMD + "sort_ro_calls" in sort_ro_series
    sort_series = rts.ts().queryindex(
        ["test_name={}".format(test_name), "command=sort"]
    )
    assert ts_prefix + CMD + "sort_ro_calls" not in sort_series
    assert ts_prefix + CMD + "sort_calls" in sort_series
