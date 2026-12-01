import os
from unittest import TestCase
import redis
import argparse


from redisbench_admin.export.args import create_export_arguments
from redisbench_admin.export.common.common import get_timeserie_name
from redisbench_admin.export.export import (
    export_command_logic,
    export_opereto_csv_to_timeseries_dict,
)
from redisbench_admin.utils.benchmark_config import get_metadata_tags_from_file


class Test(TestCase):
    def test_get_timeserie_name(self):
        kv_array = [
            {"deployment-type": "docker-oss"},
            {"metric-name": "Overall Updates and Aggregates query q50 latency"},
        ]
        metric_name = get_timeserie_name(kv_array)
        expected_metric_name = "deployment-type=docker-oss:metric-name=overall_updates_and_aggregates_query_q50_latency"
        self.assertEqual(metric_name, expected_metric_name)


def test_export_command_logic():
    import os
    import pytest

    # Ensure we have the test DB to store results
    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")
    rts_port = os.environ.get("RTS_PORT", None)
    rts_host = os.getenv("RTS_DATASINK_HOST", None)
    rts_pass = ""
    if rts_host is None:
        pytest.skip("RTS_DATASINK_HOST environment variable not set")
    rts = redis.Redis(port=rts_port, host=rts_host)
    rts.ping()
    rts.flushall()
    parser = argparse.ArgumentParser(
        description="test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser = create_export_arguments(parser)
    args = parser.parse_args(
        args=[
            "--benchmark-result-file",
            "./tests/test_data/memtier_benchmark_v1.3.0_result.json",
            "--exporter-spec-file",
            "./tests/test_data/common-properties-v0.5-memtier-previous-1.3.0.yml",
            "--redistimeseries_host",
            rts_host,
            "--redistimeseries_port",
            "{}".format(rts_port),
            "--redistimeseries_pass",
            "{}".format(rts_pass),
            "--deployment-type",
            "enterprise",
            "--deployment-name",
            "c5.4xlarge",
            "--test-name",
            "test-1",
            "--deployment-version",
            "6.2.0",
            "--github_repo",
            "redis",
            "--github_org",
            "redis",
            "--github_branch",
            "branch-feature-1",
            "--override-test-time",
            "2021-01-01 10:00:00",
        ]
    )
    try:
        export_command_logic(args, "tool", "v0")
    except SystemExit as e:
        assert e.code == 0


def test_export_command_logic_enterprise():
    import os
    import pytest

    benchmark_file = "./tests/test_data/results/result_report_1690282709.835491.json"

    # Skip if test file doesn't exist (not tracked in git)
    if not os.path.exists(benchmark_file):
        pytest.skip(f"Test file {benchmark_file} does not exist")

    # Ensure we have the test DB to store results
    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")

    rts_port = os.environ.get("RTS_PORT", None)
    rts_host = os.getenv("RTS_DATASINK_HOST", None)
    rts_pass = ""
    if rts_host is None:
        pytest.skip("RTS_DATASINK_HOST environment variable not set")
    rts = redis.Redis(port=rts_port, host=rts_host)
    rts.ping()
    rts.flushall()
    parser = argparse.ArgumentParser(
        description="test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser = create_export_arguments(parser)
    args = parser.parse_args(
        args=[
            "--benchmark-result-file",
            benchmark_file,
            "--exporter-spec-file",
            "./tests/test_data/common-properties-enterprise.yml",
            "--redistimeseries_host",
            rts_host,
            "--redistimeseries_port",
            "{}".format(rts_port),
            "--redistimeseries_pass",
            "{}".format(rts_pass),
            "--deployment-type",
            "enterprise",
            "--github_repo",
            "redis",
            "--github_org",
            "redis",
            "--github_branch",
            "master",
        ]
    )
    try:
        export_command_logic(args, "tool", "v0")
    except SystemExit as e:
        assert e.code == 0


def test_export_opereto_csv_to_timeseries_dict():
    break_by_dict = {"branch": "master", "version": "6.2.0"}
    benchmark_file = "./tests/test_data/2021-10-01.120753test_1sh_1wk_dual_ep_mixed_2thr_50conns_persistent_mtls_msetmget_kb_1p_csv_string.csv"
    results_dict = export_opereto_csv_to_timeseries_dict(
        benchmark_file,
        break_by_dict,
        1,
        "c5.re",
        "enterprise",
        {},
        "redis",
        "redis",
        "ci",
    )
    # break by = 2
    # 3 lines
    # 11 metrics
    assert len(results_dict.keys()) == 2 * 3 * 11


def test_export_command_logic_google_benchmark():
    import os
    import pytest

    # Ensure we have the test DB to store results
    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")
    rts_port = os.environ.get("RTS_PORT", None)
    rts_host = os.getenv("RTS_DATASINK_HOST", None)
    rts_pass = ""
    if rts_host is None:
        pytest.skip("RTS_DATASINK_HOST environment variable not set")
    rts = redis.Redis(port=rts_port, host=rts_host)
    rts.ping()
    rts.flushall()
    parser = argparse.ArgumentParser(
        description="test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser = create_export_arguments(parser)
    args = parser.parse_args(
        args=[
            "--results-format",
            "google.benchmark",
            "--benchmark-result-file",
            "./tests/test_data/results/google.benchmark.json",
            "--redistimeseries_host",
            rts_host,
            "--redistimeseries_port",
            "{}".format(rts_port),
            "--redistimeseries_pass",
            "{}".format(rts_pass),
            "--github_branch",
            "branch-feature-1",
            "--architecture",
            "x86_64",
        ]
    )
    try:
        export_command_logic(args, "tool", "v0")
    except SystemExit as e:
        assert e.code == 0


def test_get_metadata_tags_from_file():
    # flat metadata section: every key becomes a label, values as strings
    assert get_metadata_tags_from_file(
        "./tests/test_data/common-properties-v0.5-memtier-previous-1.3.0-metadata.yml"
    ) == {"component": "search", "test_type": "query", "priority": "1"}
    # metadata.labels dict takes the place of the whole section
    assert get_metadata_tags_from_file(
        "./tests/test_data/exporter-metadata-labels-only.yml"
    ) == {"component": "json", "includes_targets": "true"}
    # no metadata, missing file, or no file at all -> no extra labels
    assert (
        get_metadata_tags_from_file(
            "./tests/test_data/common-properties-v0.5-memtier-previous-1.3.0.yml"
        )
        == {}
    )
    assert get_metadata_tags_from_file("./tests/test_data/does-not-exist.yml") == {}
    assert get_metadata_tags_from_file(None) == {}


def _rts_or_skip():
    import pytest

    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")
    rts_port = os.environ.get("RTS_PORT", None)
    rts_host = os.getenv("RTS_DATASINK_HOST", None)
    if rts_host is None:
        pytest.skip("RTS_DATASINK_HOST environment variable not set")
    rts = redis.Redis(port=rts_port, host=rts_host)
    rts.ping()
    rts.flushall()
    return rts, rts_host, rts_port


def _run_export(rts_host, rts_port, extra_args):
    parser = argparse.ArgumentParser(
        description="test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser = create_export_arguments(parser)
    args = parser.parse_args(
        args=[
            "--redistimeseries_host",
            rts_host,
            "--redistimeseries_port",
            "{}".format(rts_port),
            "--redistimeseries_pass",
            "",
            "--github_repo",
            "redis",
            "--github_org",
            "redis",
            "--github_branch",
            "branch-feature-1",
            "--override-test-time",
            "2021-01-01 10:00:00",
        ]
        + extra_args
    )
    try:
        export_command_logic(args, "tool", "v0")
    except SystemExit as e:
        assert e.code == 0


def _metric_series_labels(rts):
    # only the per-metric series carry a "metric" label
    keys = rts.ts().queryindex(["github_org=redis", "metric!="])
    assert len(keys) > 0
    return {key: rts.ts().info(key).labels for key in keys}


def test_export_spec_metadata_json_format():
    rts, rts_host, rts_port = _rts_or_skip()
    _run_export(
        rts_host,
        rts_port,
        [
            "--benchmark-result-file",
            "./tests/test_data/memtier_benchmark_v1.3.0_result.json",
            "--exporter-spec-file",
            "./tests/test_data/common-properties-v0.5-memtier-previous-1.3.0-metadata.yml",
            "--test-name",
            "test-1",
            "--deployment-version",
            "6.2.0",
            # CLI tags win over the spec metadata on key clashes
            "--extra-tags",
            "test_type=write",
        ],
    )
    series = _metric_series_labels(rts)
    for labels in series.values():
        assert labels["component"] == "search"
        assert labels["priority"] == "1"
        assert labels["test_type"] == "write"
    assert sorted(rts.ts().queryindex(["component=search", "metric!="])) == sorted(
        series
    )


def test_export_spec_metadata_csv_format():
    rts, rts_host, rts_port = _rts_or_skip()
    _run_export(
        rts_host,
        rts_port,
        [
            "--results-format",
            "csv",
            "--benchmark-result-file",
            "./tests/test_data/2021-10-01.120753test_1sh_1wk_dual_ep_mixed_2thr_50conns_persistent_mtls_msetmget_kb_1p_csv_string.csv",
            "--exporter-spec-file",
            "./tests/test_data/exporter-metadata-labels-only.yml",
            "--deployment-type",
            "enterprise",
            "--deployment-name",
            "c5.re",
        ],
    )
    series = _metric_series_labels(rts)
    # 3 csv lines * 11 metrics, broken by branch only
    assert len(series) == 3 * 11
    for labels in series.values():
        assert labels["component"] == "json"
        assert labels["includes_targets"] == "true"
        assert labels["results_format"] == "csv"


def test_export_spec_metadata_google_benchmark_format():
    rts, rts_host, rts_port = _rts_or_skip()
    _run_export(
        rts_host,
        rts_port,
        [
            "--results-format",
            "google.benchmark",
            "--benchmark-result-file",
            "./tests/test_data/results/google.benchmark.json",
            "--exporter-spec-file",
            "./tests/test_data/exporter-metadata-labels-only.yml",
            "--architecture",
            "x86_64",
        ],
    )
    series = _metric_series_labels(rts)
    for labels in series.values():
        assert labels["component"] == "json"
        assert labels["includes_targets"] == "true"
