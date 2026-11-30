import argparse
import json
import os
from typing import NamedTuple, Optional

import pytest
import redis
import yaml

from redisbench_admin.compare.args import create_compare_arguments
from redisbench_admin.compare.compare import (
    _latest_timestamp,
    arch_filters,
    build_upsert_marker,
    check_regression_comment,
    compare_command_logic,
)
from redisbench_admin.export.args import create_export_arguments
from redisbench_admin.export.export import export_command_logic
from redisbench_admin.run.common import get_start_time_vars
from redisbench_admin.run.redistimeseries import timeseries_test_sucess_flow
from redisbench_admin.utils.benchmark_config import process_default_yaml_properties_file


class CompareResult(NamedTuple):
    detected_regressions: list[str]
    comment_body: str
    total_improvements: int
    total_regressions: int
    total_stable: int
    total_unstable: int
    total_comparison_points: int
    total_unstable_baseline: int
    total_unstable_comparison: int
    total_latency_confirmed_regressions: int


def _get_redis_connection() -> Optional[tuple[redis.Redis, str, str, str]]:
    """Get Redis connection for testing."""
    rts_port = os.environ.get("RTS_PORT", None)
    rts_host = os.getenv("RTS_DATASINK_HOST", None)
    rts_pass = ""
    if rts_host is None or rts_port is None:
        return None
    rts = redis.Redis(port=int(rts_port), host=rts_host)
    rts.ping()
    return rts, rts_host, rts_port, rts_pass


def _export_benchmark_data(
    rts_host: str,
    rts_port: str,
    rts_pass: str,
    github_branch: str,
    github_org: str,
    github_repo: str,
    triggering_env: str = "circleci",
    architecture: Optional[str] = None,
) -> None:
    """Helper to export benchmark data.

    When `architecture` is provided, passes `--architecture <value>` to the
    exporter so the pushed time-series carry that arch tag (needed by
    multi-arch compare tests that filter on `arch=aarch64` etc.).
    """
    parser = argparse.ArgumentParser(
        description="test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser = create_export_arguments(parser)
    cli_args = [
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
        github_branch,
        "--github_org",
        github_org,
        "--github_repo",
        github_repo,
        "--triggering_env",
        triggering_env,
    ]
    if architecture is not None:
        cli_args += ["--architecture", architecture]
    args = parser.parse_args(args=cli_args)
    try:
        export_command_logic(args, "tool", "v0")
    except SystemExit as e:
        assert e.code == 0


def _run_comparison(
    rts_host: str,
    rts_port: str,
    rts_pass: str,
    baseline_branch: str,
    comparison_branch: str,
    github_org: str,
    github_repo: str,
    metric_name: str = "cpu_time",
    triggering_env: str = "circleci",
    architectures: Optional[str] = None,
    no_cross_arch: bool = False,
    running_platform: Optional[str] = None,
    extra_args: Optional[list[str]] = None,
) -> CompareResult:
    """Helper to run comparison logic.

    When `architectures` is provided (e.g. "x86_64,aarch64"), invokes the
    multi-arch rendering path; the returned comment_body will contain one
    H2 section per arch plus an optional cross-arch section.
    """
    parser = argparse.ArgumentParser(
        description="test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser = create_compare_arguments(parser)
    cli_args = [
        "--redistimeseries_host",
        rts_host,
        "--redistimeseries_port",
        "{}".format(rts_port),
        "--redistimeseries_pass",
        "{}".format(rts_pass),
        "--baseline-branch",
        baseline_branch,
        "--comparison-branch",
        comparison_branch,
        "--github_org",
        github_org,
        "--github_repo",
        github_repo,
        "--metric_name",
        metric_name,
        "--to-date",
        "2100-01-01",
        "--triggering_env",
        triggering_env,
    ]
    if architectures is not None:
        cli_args += ["--architectures", architectures]
    if no_cross_arch:
        cli_args += ["--no-cross-arch"]
    if running_platform is not None:
        cli_args += ["--running_platform", running_platform]
    cli_args += extra_args or []
    args = parser.parse_args(args=cli_args)
    return CompareResult(*compare_command_logic(args, "tool", "v0"))


def test_compare_command_logic() -> None:
    """Test basic compare command logic."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    # Export baseline and comparison data
    _export_benchmark_data(
        rts_host, rts_port, rts_pass, "master", "redis-org", "redis-repo"
    )
    _export_benchmark_data(
        rts_host, rts_port, rts_pass, "comparison", "redis-org", "redis-repo"
    )

    # Run comparison
    result = _run_comparison(
        rts_host, rts_port, rts_pass, "master", "comparison", "redis-org", "redis-repo"
    )

    # Verify results
    total_tests: int = rts.scard(  # type: ignore[assignment]
        "ci.benchmarks.redislabs/circleci/redis-org/redis-repo:testcases"
    )
    assert total_tests > 0
    assert result.total_comparison_points == total_tests
    assert result.total_regressions == 0
    assert result.total_unstable == 0
    assert result.total_stable == total_tests
    assert result.total_improvements == 0
    assert result.detected_regressions == []
    assert "0.0%" in result.comment_body
    assert (
        "Detected a total of {} stable tests between versions".format(total_tests)
        in result.comment_body
    )
    assert "Automated performance analysis summary" in result.comment_body


def test_compare_with_org_repo_filtering() -> None:
    """Test that org and repo filtering correctly isolates time series."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    # Export data for two org/repo combinations (baseline only for org2)
    _export_benchmark_data(rts_host, rts_port, rts_pass, "master", "org1", "repo1")
    _export_benchmark_data(rts_host, rts_port, rts_pass, "master", "org2", "repo2")
    _export_benchmark_data(rts_host, rts_port, rts_pass, "comparison", "org1", "repo1")

    # Comparison with org1/repo1 should find results
    result = _run_comparison(
        rts_host, rts_port, rts_pass, "master", "comparison", "org1", "repo1"
    )
    total_tests_org1: int = rts.scard(  # type: ignore[assignment]
        "ci.benchmarks.redislabs/circleci/org1/repo1:testcases"
    )
    assert total_tests_org1 > 0
    assert result.total_comparison_points == total_tests_org1
    assert result.total_stable == total_tests_org1

    # Comparison with org2/repo2 should have no comparison data
    result = _run_comparison(
        rts_host, rts_port, rts_pass, "master", "comparison", "org2", "repo2"
    )
    assert result.total_comparison_points == 0


def test_compare_filters_applied_to_timeseries_queries() -> None:
    """Test that github_org and github_repo filters are correctly applied to time series queries."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    # Export baseline and comparison data
    _export_benchmark_data(
        rts_host, rts_port, rts_pass, "baseline", "test-org", "test-repo"
    )
    _export_benchmark_data(
        rts_host, rts_port, rts_pass, "feature", "test-org", "test-repo"
    )

    # Correct org/repo should find results
    result = _run_comparison(
        rts_host, rts_port, rts_pass, "baseline", "feature", "test-org", "test-repo"
    )
    assert result.total_comparison_points > 0
    assert result.total_stable > 0

    # Wrong org should find no results
    result = _run_comparison(
        rts_host, rts_port, rts_pass, "baseline", "feature", "wrong-org", "test-repo"
    )
    assert result.total_comparison_points == 0


# ----------------------------------------------------------------------
# Multi-arch comment tests (--architectures / --no-cross-arch)
# ----------------------------------------------------------------------


def test_compare_single_arch_backwards_compat() -> None:
    """Default invocation (no --architectures) must keep the legacy body
    shape: no per-arch H2 sections, no cross-arch section."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    _export_benchmark_data(rts_host, rts_port, rts_pass, "master", "org", "repo")
    _export_benchmark_data(rts_host, rts_port, rts_pass, "feature", "org", "repo")
    result = _run_comparison(
        rts_host, rts_port, rts_pass, "master", "feature", "org", "repo"
    )
    assert "Automated performance analysis summary" in result.comment_body
    assert "## Architecture: `x86_64` — branch-over-branch" not in result.comment_body
    assert "## Cross-arch delta" not in result.comment_body


def test_compare_architectures_two_archs_produces_three_sections() -> None:
    """--architectures x86_64,aarch64 with data on both archs emits one
    branch-over-branch section per arch plus a cross-arch section."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    # Push both baseline and comparison data for both archs so each arch's
    # branch-over-branch section has data AND the cross-arch section has
    # data on the comparison branch.
    for branch in ("master", "feature"):
        for arch in ("x86_64", "aarch64"):
            _export_benchmark_data(
                rts_host,
                rts_port,
                rts_pass,
                branch,
                "org",
                "repo",
                architecture=arch,
            )
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64,aarch64",
    )
    assert "## Architecture: `x86_64` — branch-over-branch" in result.comment_body
    assert "## Architecture: `aarch64` — branch-over-branch" in result.comment_body
    assert "## Cross-arch delta on `feature`" in result.comment_body
    assert "(`x86_64` → `aarch64`)" in result.comment_body
    # aggregated totals cover both per-arch sections (cross-arch is display-only)
    assert result.total_comparison_points > 0


def test_compare_architectures_missing_arch_shows_warning() -> None:
    """When --architectures lists an arch that has no data, that section
    renders a warning block and the cross-arch section is suppressed."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    # Only x86_64 gets data; aarch64 intentionally missing.
    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "org",
        "repo",
        architecture="x86_64",
    )
    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "feature",
        "org",
        "repo",
        architecture="x86_64",
    )
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64,aarch64",
    )
    assert "## Architecture: `x86_64` — branch-over-branch" in result.comment_body
    assert "## Architecture: `aarch64` — branch-over-branch" in result.comment_body
    assert "⚠️ No `aarch64` benchmark data found" in result.comment_body
    # Without data on both archs the cross-arch delta is not emitted.
    assert "## Cross-arch delta" not in result.comment_body


def test_compare_architectures_no_cross_arch_flag_skips_cross_section() -> None:
    """--no-cross-arch must suppress the cross-arch section even when both
    archs have data."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    for branch in ("master", "feature"):
        for arch in ("x86_64", "aarch64"):
            _export_benchmark_data(
                rts_host,
                rts_port,
                rts_pass,
                branch,
                "org",
                "repo",
                architecture=arch,
            )
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64,aarch64",
        no_cross_arch=True,
    )
    assert "## Architecture: `x86_64` — branch-over-branch" in result.comment_body
    assert "## Architecture: `aarch64` — branch-over-branch" in result.comment_body
    assert "## Cross-arch delta" not in result.comment_body


def test_compare_architectures_cross_arch_emits_without_aarch64_baseline() -> None:
    """Bootstrap case: the PR introducing aarch64 has x86_64 baseline data on
    master but NO aarch64 data on master. aarch64 branch-over-branch should
    warn (no baseline), but the cross-arch delta MUST still render because
    both archs have data on the PR (comparison) branch -- that's the whole
    point of cross-arch.

    Regression test for the 0.12.25 bug where cross-arch was gated on
    len(archs_with_data) >= 2, suppressing it whenever one arch's
    branch-over-branch had no baseline.
    """
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    # master: x86_64 only (simulates no ARM CI on master yet)
    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "org",
        "repo",
        architecture="x86_64",
    )
    # feature branch: BOTH archs (the PR introduces aarch64 CI)
    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "feature",
        "org",
        "repo",
        architecture="x86_64",
    )
    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "feature",
        "org",
        "repo",
        architecture="aarch64",
    )
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64,aarch64",
    )
    # aarch64 branch-over-branch still warns -- no aarch64 baseline on master.
    assert "## Architecture: `x86_64` — branch-over-branch" in result.comment_body
    assert "## Architecture: `aarch64` — branch-over-branch" in result.comment_body
    assert "No `aarch64` benchmark data found" in result.comment_body
    # Cross-arch MUST still render -- both archs have data on the feature
    # branch so the delta is well-defined.
    assert "## Cross-arch delta on `feature`" in result.comment_body
    assert "(`x86_64` → `aarch64`)" in result.comment_body


def test_compare_architectures_single_entry_no_cross_arch() -> None:
    """--architectures with a single entry (e.g. 'x86_64') produces one
    section and no cross-arch delta -- there's nothing to cross-compare."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "org",
        "repo",
        architecture="x86_64",
    )
    _export_benchmark_data(
        rts_host,
        rts_port,
        rts_pass,
        "feature",
        "org",
        "repo",
        architecture="x86_64",
    )
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64",
    )
    assert "## Architecture: `x86_64` — branch-over-branch" in result.comment_body
    assert "## Architecture: `aarch64`" not in result.comment_body
    assert "## Cross-arch delta" not in result.comment_body


def test_compare_x86_ignores_aarch64_series() -> None:
    """The x86_64 section must not read aarch64 series, which match all the
    other filters. With only aarch64 data on the comparison branch, x86_64
    has nothing to compare."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    for branch, arch in (("master", "x86_64"), ("feature", "aarch64")):
        _export_benchmark_data(
            rts_host,
            rts_port,
            rts_pass,
            branch,
            "org",
            "repo",
            architecture=arch,
        )
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64",
    )
    assert result.total_comparison_points == 0


def test_compare_x86_matches_series_without_arch_label() -> None:
    """x86 series exported before the `arch` label existed don't carry it,
    and the x86_64 section must still read them."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    for branch in ("master", "feature"):
        _export_benchmark_data(
            rts_host,
            rts_port,
            rts_pass,
            branch,
            "org",
            "repo",
            architecture="x86_64",
        )
    # TS.ALTER replaces the whole label set, so write back all but `arch`.
    unlabelled = rts.ts().queryindex(["branch=master"])
    assert unlabelled
    for key in unlabelled:
        labels = rts.ts().info(key).labels
        del labels["arch"]
        rts.ts().alter(key, labels=labels)
    result = _run_comparison(
        rts_host,
        rts_port,
        rts_pass,
        "master",
        "feature",
        "org",
        "repo",
        architectures="x86_64",
    )
    assert result.total_comparison_points > 0


def _push_run_results(
    rts: redis.Redis,
    github_branch: str,
    running_platform: Optional[str],
    row_rate_factor: float = 1.0,
) -> None:
    """Push a tsbs result the way run-local and run-remote do, through
    `timeseries_test_sucess_flow`. `row_rate_factor` scales Totals.rowRate
    so a platform can be made to look slower."""
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        defaults_yml = yml_file.read()
    with open(
        "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    with open(
        "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
    ) as json_file:
        results_dict = json.load(json_file)
    (
        _,
        _,
        default_metrics,
        exporter_timemetric_path,
        _,
        _,
    ) = process_default_yaml_properties_file(
        None, None, None, "1.yml", None, defaults_yml
    )
    results_dict["Totals"]["rowRate"] *= row_rate_factor
    _, start_time_ms, _ = get_start_time_vars()
    timeseries_test_sucess_flow(
        True,
        "1.0.0",
        benchmark_config,
        60,
        0,
        default_metrics,
        "oss-standalone",
        "oss-standalone",
        exporter_timemetric_path,
        results_dict,
        rts,
        start_time_ms,
        "tsbs-devops-ingestion",
        github_branch,
        "org",
        "repo",
        "circleci",
        {},
        running_platform=running_platform,
    )


def _platform_series(rts: redis.Redis, *extra_filters: str) -> list:
    return rts.ts().queryindex(
        [
            "branch=master",
            "metric=Totals.rowRate",
            "test_name=tsbs-devops-ingestion",
            "deployment_name=oss-standalone",
            "triggering_env=circleci",
            *extra_filters,
        ]
    )


def test_compare_running_platform_reads_only_that_platform() -> None:
    """Runs pushed with --running_platform land in per-platform series that
    compare's `running_platform=` filter selects. Platform "b" regresses on
    the comparison branch and platform "a" doesn't; each comparison must
    only see its own platform."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    _push_run_results(rts, "master", "a")
    _push_run_results(rts, "feature", "a")
    _push_run_results(rts, "master", "b")
    _push_run_results(rts, "feature", "b", row_rate_factor=0.5)

    series_a = _platform_series(rts, "running_platform=a")
    assert series_a == [
        "ci.benchmarks.redislabs/by.branch/circleci/org/repo/"
        "tsbs-devops-ingestion/a/oss-standalone/master/Totals.rowRate"
    ]
    # Without the filter both platforms match, so compare would pick one.
    assert len(_platform_series(rts)) == 2

    def compare(platform: str) -> CompareResult:
        return _run_comparison(
            rts_host,
            rts_port,
            rts_pass,
            "master",
            "feature",
            "org",
            "repo",
            metric_name="Totals.rowRate",
            running_platform=platform,
        )

    result_a = compare("a")
    assert result_a.total_comparison_points == 1
    assert result_a.total_stable == 1
    assert result_a.total_regressions == 0

    result_b = compare("b")
    assert result_b.total_comparison_points == 1
    assert result_b.total_regressions == 1

    assert compare("c").total_comparison_points == 0


def test_compare_running_platform_unset_keeps_legacy_series() -> None:
    """Runs without --running_platform keep the legacy key and no
    `running_platform` label: compare without the flag reads them, and
    compare with it doesn't."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    _push_run_results(rts, "master", None)
    _push_run_results(rts, "feature", None)

    series = _platform_series(rts)
    assert series == [
        "ci.benchmarks.redislabs/by.branch/circleci/org/repo/"
        "tsbs-devops-ingestion/oss-standalone/master/Totals.rowRate"
    ]
    assert "running_platform" not in rts.ts().info(series[0]).labels

    def compare(platform: Optional[str]) -> CompareResult:
        return _run_comparison(
            rts_host,
            rts_port,
            rts_pass,
            "master",
            "feature",
            "org",
            "repo",
            metric_name="Totals.rowRate",
            running_platform=platform,
        )

    assert compare(None).total_comparison_points == 1
    assert compare("a").total_comparison_points == 0


def test_compare_comparison_from_timestamp_drops_older_samples() -> None:
    """--comparison_from_timestamp drops the comparison samples taken before
    it, while the baseline, whose samples are all older, is still read."""
    conn = _get_redis_connection()
    if conn is None:
        pytest.skip("Redis not available (RTS_DATASINK_HOST or RTS_PORT not set)")
    rts, rts_host, rts_port, rts_pass = conn
    rts.flushall()

    for branch in ("master", "feature"):
        _export_benchmark_data(rts_host, rts_port, rts_pass, branch, "org", "repo")
    # Halve the exported comparison samples, as if from older and slower code,
    # then add a sample of the current code, back to the baseline value.
    feature_keys = rts.keys("*/feature/*")
    samples = {key: rts.ts().range(key, "-", "+") for key in feature_keys}
    reset_ms = max(ts for points in samples.values() for ts, _ in points) + 1
    for key, points in samples.items():
        for ts, value in points:
            rts.ts().add(key, ts, value / 2, duplicate_policy="last")
        rts.ts().add(key, reset_ms + 1000, points[-1][1])

    def run(comparison_from_ms: int) -> CompareResult:
        return _run_comparison(
            rts_host,
            rts_port,
            rts_pass,
            "master",
            "feature",
            "org",
            "repo",
            extra_args=[
                "--last_n_comparison",
                "20",
                "--comparison_from_timestamp",
                str(comparison_from_ms),
            ],
        )

    mixed = run(0)
    assert mixed.total_unstable_comparison == mixed.total_comparison_points > 0
    assert "comparison samples from" not in mixed.comment_body

    # A cutoff that keeps every sample changes nothing but the time period.
    first_ms = min(ts for points in samples.values() for ts, _ in points)
    cut = run(first_ms)
    assert cut.total_unstable_comparison == cut.total_comparison_points > 0
    assert "(comparison samples from " in cut.comment_body

    reset = run(reset_ms)
    assert reset.total_stable == reset.total_comparison_points > 0
    assert "N/A" not in reset.comment_body


# ----------------------------------------------------------------------------
# Unit tests. No live RTS required.
# ----------------------------------------------------------------------------


def test_arch_filters() -> None:
    assert arch_filters("x86_64") == ["arch!=aarch64"]
    assert arch_filters("aarch64") == ["arch=aarch64"]


def test_latest_timestamp() -> None:
    assert _latest_timestamp(None, None) is None
    assert _latest_timestamp("100", None) == 100
    assert _latest_timestamp(100, 200) == 200


class _FakeComment:
    """Minimal stand-in for github.IssueComment.IssueComment used by
    `check_regression_comment` -- only `.body` is read."""

    def __init__(self, body: str) -> None:
        self.body = body


def test_build_upsert_marker_is_deterministic_and_html_hidden() -> None:
    a = build_upsert_marker("oss-standalone", "oss-standalone", "circleci")
    b = build_upsert_marker("oss-standalone", "oss-standalone", "circleci")
    assert a == b
    assert a.startswith("<!--")
    assert a.endswith("-->")
    assert "oss-standalone" in a
    assert "circleci" in a


def test_build_upsert_marker_differs_per_deployment() -> None:
    standalone = build_upsert_marker("oss-standalone", "oss-standalone", "circleci")
    cluster = build_upsert_marker(
        "oss-cluster-02-primaries",
        "oss-cluster-02-primaries",
        "circleci",
    )
    threads = build_upsert_marker(
        "oss-standalone-threads-8",
        "oss-standalone-threads-8",
        "circleci",
    )
    assert standalone != cluster
    assert standalone != threads
    assert cluster != threads
    # And no marker is a substring of another -- the prefix-collision guard
    # for setups whose names share a prefix (e.g. `oss-standalone` vs
    # `oss-standalone-threads-8`).
    assert standalone not in cluster
    assert standalone not in threads


def test_build_upsert_marker_differs_per_triggering_env() -> None:
    circle = build_upsert_marker("oss-standalone", "oss-standalone", "circleci")
    actions = build_upsert_marker("oss-standalone", "oss-standalone", "github-actions")
    assert circle != actions


def test_check_regression_comment_legacy_predicate_when_no_marker() -> None:
    comments = [
        _FakeComment("unrelated comment"),
        _FakeComment(
            "## Performance Regressions and Issues - "
            "Comparison between master and feature.\n\n"
            "Time Period from 2026-01-01 to 2026-02-01. (environment used: ci)\n"
        ),
        _FakeComment("another unrelated comment"),
    ]
    found, pos = check_regression_comment(comments)
    assert found is True
    assert pos == 1


def test_check_regression_comment_no_match_returns_false() -> None:
    comments = [_FakeComment("hello"), _FakeComment("world")]
    found, pos = check_regression_comment(comments)
    assert found is False
    assert pos == -1


def test_check_regression_comment_with_marker_matches_only_same_marker() -> None:
    marker_standalone = build_upsert_marker(
        "oss-standalone", "oss-standalone", "circleci"
    )
    marker_cluster = build_upsert_marker(
        "oss-cluster-02-primaries",
        "oss-cluster-02-primaries",
        "circleci",
    )
    comments = [
        _FakeComment("body for standalone\n\n" + marker_standalone),
        _FakeComment("body for cluster\n\n" + marker_cluster),
    ]
    found, pos = check_regression_comment(comments, marker=marker_standalone)
    assert found is True
    assert pos == 0

    found, pos = check_regression_comment(comments, marker=marker_cluster)
    assert found is True
    assert pos == 1


def test_check_regression_comment_with_marker_ignores_legacy_comments() -> None:
    # A PR that already has a pre-fix comment posted by an older
    # redisbench-admin must NOT be overwritten with a body produced for a
    # different setup; the matcher should return (False, -1) so the caller
    # creates a new marker-tagged comment and leaves the legacy one alone.
    marker = build_upsert_marker(
        "oss-standalone-threads-8",
        "oss-standalone-threads-8",
        "circleci",
    )
    legacy_body = (
        "## Performance Regressions and Issues - "
        "Comparison between master and feature.\n\n"
        "Time Period from 2026-01-01 to 2026-02-01. (environment used: ci)\n"
    )
    found, pos = check_regression_comment([_FakeComment(legacy_body)], marker=marker)
    assert found is False
    assert pos == -1


def test_check_regression_comment_with_marker_returns_last_match() -> None:
    # If somehow two comments share the same marker (shouldn't happen in
    # practice, but possible if a user manually duplicated one), prefer the
    # last to mirror legacy behavior.
    marker = build_upsert_marker("oss-standalone", "oss-standalone", "circleci")
    comments = [
        _FakeComment("first\n\n" + marker),
        _FakeComment("second\n\n" + marker),
    ]
    found, pos = check_regression_comment(comments, marker=marker)
    assert found is True
    assert pos == 1
