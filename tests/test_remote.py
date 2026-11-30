import json

import redis
from redis.connection import Encoder
import yaml


from redisbench_admin.run.redistimeseries import (
    prepare_timeseries_dict,
    timeseries_test_sucess_flow,
)
from redisbench_admin.run.common import (
    merge_default_and_config_metrics,
    get_start_time_vars,
)
from redisbench_admin.utils.benchmark_config import process_default_yaml_properties_file
from redisbench_admin.utils.remote import (
    extract_git_vars,
    fetch_remote_setup_from_config,
    get_run_full_filename,
    push_data_to_redistimeseries,
    extract_perversion_timeseries_from_results,
    extract_perbranch_timeseries_from_results,
    extract_perhash_timeseries_from_results,
    exporter_create_ts,
    get_overall_dashboard_keynames,
    common_timeseries_extraction,
)


def test_extract_git_vars():
    (
        github_org_name,
        github_repo_name,
        github_sha,
        github_actor,
        github_branch,
        github_branch_detached,
    ) = extract_git_vars(".")
    assert github_org_name == "redis-performance"
    assert github_repo_name == "redisbench-admin"
    assert github_sha != None and github_branch != ""
    if github_branch_detached is False:
        assert github_actor != None and github_branch != ""
        assert github_branch != None and github_branch != ""


def test_extract_git_vars_passing_repo():
    (
        github_org_name,
        github_repo_name,
        github_sha,
        github_actor,
        github_branch,
        github_branch_detached,
    ) = extract_git_vars(
        ".", github_url="https://github.com/redis-performance/redisbench-admin"
    )
    assert github_org_name == "redis-performance"
    assert github_repo_name == "redisbench-admin"
    assert github_sha != None and github_branch != ""
    if github_branch_detached is False:
        assert github_actor != None and github_branch != ""
        assert github_branch != None and github_branch != ""


def test_extract_git_vars_passing_repo2():
    (
        github_org_name,
        github_repo_name,
        github_sha,
        github_actor,
        github_branch,
        github_branch_detached,
    ) = extract_git_vars(
        ".", github_url="https://github.com/redis-performance/redisbench-admin/"
    )
    assert github_org_name == "redis-performance"
    assert github_repo_name == "redisbench-admin"
    assert github_sha != None and github_branch != ""
    if github_branch_detached is False:
        assert github_actor != None and github_branch != ""
        assert github_branch != None and github_branch != ""


def test_extract_git_vars_passing_repo3():
    (
        github_org_name,
        github_repo_name,
        github_sha,
        github_actor,
        github_branch,
        github_branch_detached,
    ) = extract_git_vars(
        ".", github_url="git@github.com:redis-performance/redisbench-admin.git"
    )
    assert github_org_name == "redis-performance"
    assert github_repo_name == "redisbench-admin"
    assert github_sha != None and github_branch != ""
    if github_branch_detached is False:
        assert github_actor != None and github_branch != ""
        assert github_branch != None and github_branch != ""


def test_fetch_remote_setup_from_config():
    terraform_working_dir, type, _ = fetch_remote_setup_from_config(
        [{"type": "oss-standalone"}, {"setup": "redistimeseries-m5d"}]
    )
    assert type == "oss-standalone"


def test_fetch_remote_setup_from_config_aarch64():
    architecture = "aarch64"
    path = None
    branch = "master"
    repo = "https://github.com/redis-performance/testing-infrastructure.git"
    terraform_working_dir, type, _ = fetch_remote_setup_from_config(
        [{"type": "oss-standalone"}, {"setup": "redisearch-m5"}],
        repo,
        branch,
        path,
        architecture,
    )
    assert type == "oss-standalone"
    assert terraform_working_dir.endswith("/oss-standalone-redisearch-m5-aarch64")


def test_push_data_to_redistimeseries():
    import os
    import pytest

    # Ensure we have the test DB to store results
    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")

    time_series_dict = {}
    rts_port = os.environ.get("RTS_PORT", None)
    try:
        rts = redis.Redis(port=rts_port)
        rts.ping()
        datapoint_errors, datapoint_inserts = push_data_to_redistimeseries(
            rts, time_series_dict
        )
        assert datapoint_errors == 0
        assert datapoint_inserts == 0
    except redis.exceptions.ConnectionError:
        pytest.skip("Could not connect to Redis")


def test_extract_perversion_timeseries_from_results():
    # default and specific metrics test
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        (
            default_kpis,
            default_remote,
            default_metrics,
            exporter_timemetric_path,
            default_specs,
            cluster_config,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )
        assert exporter_timemetric_path == "$.StartTime"
        assert default_specs == None
        with open(
            "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
        ) as yml_file:
            benchmark_config = yaml.safe_load(yml_file)
            merged_exporter_timemetric_path, metrics = merge_default_and_config_metrics(
                benchmark_config, default_metrics, exporter_timemetric_path
            )
            assert merged_exporter_timemetric_path == "$.StartTime"
            assert "$.Totals.metricRate" in metrics
            assert "$.Totals.rowRate" in metrics
            for m in default_metrics:
                assert m in metrics
        with open(
            "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
        ) as json_file:
            results_dict = json.load(json_file)

            timeseries_dict, _, _, _, _ = prepare_timeseries_dict(
                "1.0.0",
                benchmark_config,
                default_metrics,
                "oss-standalone",
                "oss",
                exporter_timemetric_path,
                results_dict,
                "test_name",
                "tf_github_branch",
                "tf_github_org",
                "tf_github_repo",
                "tf_triggering_env",
            )
            assert timeseries_dict is not None
            assert len(timeseries_dict.keys()) == 4
            for existing_metric in ["Totals.rowRate", "Totals.metricRate"]:
                assert (
                    "ci.benchmarks.redislabs/by.version/tf_triggering_env/tf_github_org/tf_github_repo/test_name/oss/oss-standalone/1.0.0/{}".format(
                        existing_metric
                    )
                    in timeseries_dict.keys()
                )
                assert (
                    "ci.benchmarks.redislabs/by.branch/tf_triggering_env/tf_github_org/tf_github_repo/test_name/oss/oss-standalone/tf_github_branch/{}".format(
                        existing_metric
                    )
                    in timeseries_dict.keys()
                )


def test_extract_timeseries_from_results():
    with open(
        "./tests/test_data/redis-benchmark-full-suite-1Mkeys-100B.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        merged_exporter_timemetric_path, metrics = merge_default_and_config_metrics(
            benchmark_config, None, None
        )
        with open(
            "./tests/test_data/results/oss-standalone-2021-07-23-16-15-12-71d4528-redis-benchmark-full-suite-1Mkeys-100B.json",
            "r",
        ) as json_file:
            results_dict = json.load(json_file)
            tf_github_org = "redis"
            tf_github_repo = "redis"
            tf_github_branch = "unstable"
            project_version = "6.2.4"
            tf_triggering_env = "gh"
            test_name = "redis-benchmark-full-suite-1Mkeys-100B"
            deployment_name = "oss-standalone"
            deployment_type = "oss-standalone"
            datapoints_timestamp = 1000
            # extract per branch datapoints
            (
                ok,
                per_version_time_series_dict,
                _,
            ) = extract_perversion_timeseries_from_results(
                datapoints_timestamp,
                metrics,
                results_dict,
                project_version,
                tf_github_org,
                tf_github_repo,
                deployment_name,
                deployment_type,
                test_name,
                tf_triggering_env,
            )
            assert ok == True
            assert (len(results_dict["Tests"].keys()) * len(metrics)) == len(
                per_version_time_series_dict.keys()
            )

            # extract per branch datapoints
            (
                ok,
                per_branch_time_series_dict,
                _,
            ) = extract_perbranch_timeseries_from_results(
                datapoints_timestamp,
                metrics,
                results_dict,
                tf_github_branch,
                tf_github_org,
                tf_github_repo,
                deployment_name,
                deployment_type,
                test_name,
                tf_triggering_env,
            )
            assert ok == True
            assert (len(results_dict["Tests"].keys()) * len(metrics)) == len(
                per_branch_time_series_dict.keys()
            )


def test_extract_perhash_timeseries_from_results():
    with open(
        "./tests/test_data/redis-benchmark-full-suite-1Mkeys-100B.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
        merged_exporter_timemetric_path, metrics = merge_default_and_config_metrics(
            benchmark_config, None, None
        )
        with open(
            "./tests/test_data/results/oss-standalone-2021-07-23-16-15-12-71d4528-redis-benchmark-full-suite-1Mkeys-100B.json",
            "r",
        ) as json_file:
            results_dict = json.load(json_file)
            tf_github_org = "redis"
            tf_github_repo = "redis"
            tf_github_sha = "deadbeefcafebabe0000000000000000deadbeef"
            tf_triggering_env = "gh"
            test_name = "redis-benchmark-full-suite-1Mkeys-100B"
            deployment_name = "oss-standalone"
            deployment_type = "oss-standalone"
            datapoints_timestamp = 1000
            (
                ok,
                per_hash_time_series_dict,
                target_tables,
            ) = extract_perhash_timeseries_from_results(
                datapoints_timestamp,
                metrics,
                results_dict,
                tf_github_sha,
                tf_github_org,
                tf_github_repo,
                deployment_name,
                deployment_type,
                test_name,
                tf_triggering_env,
            )
            assert ok is True
            assert (len(results_dict["Tests"].keys()) * len(metrics)) == len(
                per_hash_time_series_dict
            )
            # every series must be keyed under by.hash/<sha> and carry the sha label
            for ts_name, ts in per_hash_time_series_dict.items():
                assert "/by.hash/" in ts_name
                assert "/{}/".format(tf_github_sha) in ts_name
                assert ts["labels"]["github_sha"] == tf_github_sha
                assert ts["labels"]["hash"] == tf_github_sha


def test_prepare_timeseries_dict_with_github_sha():
    """End-to-end exercise of prepare_timeseries_dict with tf_github_sha
    -- confirms the per-hash branch of common_exporter_logic emits
    `by.hash/<sha>` keys on top of the branch/version ones."""
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        (
            _,
            _,
            default_metrics,
            exporter_timemetric_path,
            _,
            _,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )
    with open(
        "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    with open(
        "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
    ) as json_file:
        results_dict = json.load(json_file)

    tf_github_sha = "abc1234deadbeef"
    timeseries_dict, _, _, _, hash_target_tables = prepare_timeseries_dict(
        "1.0.0",
        benchmark_config,
        default_metrics,
        "oss-standalone",
        "oss",
        exporter_timemetric_path,
        results_dict,
        "test_name",
        "tf_github_branch",
        "tf_github_org",
        "tf_github_repo",
        "tf_triggering_env",
        tf_github_sha=tf_github_sha,
    )
    assert timeseries_dict is not None
    hash_keys = [k for k in timeseries_dict if "/by.hash/" in k]
    assert len(hash_keys) > 0
    for existing_metric in ["Totals.rowRate", "Totals.metricRate"]:
        assert (
            "ci.benchmarks.redislabs/by.hash/tf_triggering_env/tf_github_org/tf_github_repo/test_name/oss/oss-standalone/{}/{}".format(
                tf_github_sha, existing_metric
            )
            in timeseries_dict
        )
    for _, ts in timeseries_dict.items():
        assert ts["labels"].get("github_sha") == tf_github_sha
    assert hash_target_tables is not None
    assert len(hash_target_tables) > 0


def test_prepare_timeseries_dict_without_github_sha_skips_hash_keys():
    """Regression: omitting tf_github_sha must NOT emit by.hash keys."""
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        (
            _,
            _,
            default_metrics,
            exporter_timemetric_path,
            _,
            _,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )
    with open(
        "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    with open(
        "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
    ) as json_file:
        results_dict = json.load(json_file)

    timeseries_dict, _, _, _, hash_target_tables = prepare_timeseries_dict(
        "1.0.0",
        benchmark_config,
        default_metrics,
        "oss-standalone",
        "oss",
        exporter_timemetric_path,
        results_dict,
        "test_name",
        "tf_github_branch",
        "tf_github_org",
        "tf_github_repo",
        "tf_triggering_env",
    )
    assert not any("/by.hash/" in k for k in timeseries_dict)
    for _, ts in timeseries_dict.items():
        assert "github_sha" not in ts["labels"]
    assert hash_target_tables == {} or hash_target_tables is None


def test_prepare_timeseries_dict_default_arch_x86_unchanged_keys():
    """Default arch is x86_64 → keys have no arch suffix, labels tag
    arch=x86_64. This is the pre-existing behavior and must be preserved."""
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        (
            _,
            _,
            default_metrics,
            exporter_timemetric_path,
            _,
            _,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )
    with open(
        "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    with open(
        "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
    ) as json_file:
        results_dict = json.load(json_file)

    timeseries_dict, _, _, _, _ = prepare_timeseries_dict(
        "1.0.0",
        benchmark_config,
        default_metrics,
        "oss-standalone",
        "oss",
        exporter_timemetric_path,
        results_dict,
        "test_name",
        "tf_github_branch",
        "tf_github_org",
        "tf_github_repo",
        "tf_triggering_env",
    )
    assert not any("arch=" in k for k in timeseries_dict)
    for _, ts in timeseries_dict.items():
        assert ts["labels"]["arch"] == "x86_64"


def test_prepare_timeseries_dict_with_aarch64_arch_segregates_keys():
    """ARM benchmark pushed alongside the same benchmark name on x86 must
    NOT collide: keys carry an arch=aarch64 suffix and labels tag the
    running arch so Grafana can split them."""
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        (
            _,
            _,
            default_metrics,
            exporter_timemetric_path,
            _,
            _,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )
    with open(
        "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    with open(
        "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
    ) as json_file:
        results_dict = json.load(json_file)

    timeseries_dict_x86, _, _, _, _ = prepare_timeseries_dict(
        "1.0.0",
        benchmark_config,
        default_metrics,
        "oss-standalone",
        "oss",
        exporter_timemetric_path,
        results_dict,
        "test_name",
        "tf_github_branch",
        "tf_github_org",
        "tf_github_repo",
        "tf_triggering_env",
        arch="x86_64",
    )
    timeseries_dict_arm, _, _, _, _ = prepare_timeseries_dict(
        "1.0.0",
        benchmark_config,
        default_metrics,
        "oss-standalone",
        "oss",
        exporter_timemetric_path,
        results_dict,
        "test_name",
        "tf_github_branch",
        "tf_github_org",
        "tf_github_repo",
        "tf_triggering_env",
        arch="aarch64",
    )

    # every ARM key must carry arch=aarch64 suffix; x86 keys must not
    for k in timeseries_dict_arm:
        assert k.endswith("arch=aarch64"), k
    for k in timeseries_dict_x86:
        assert "arch=" not in k, k

    # ARM ∩ x86 key sets must be disjoint — the whole point of this change
    assert set(timeseries_dict_x86).isdisjoint(set(timeseries_dict_arm))

    # labels carry the running arch on both sides
    for _, ts in timeseries_dict_arm.items():
        assert ts["labels"]["arch"] == "aarch64"
    for _, ts in timeseries_dict_x86.items():
        assert ts["labels"]["arch"] == "x86_64"


def test_prepare_timeseries_dict_running_platform_keys_and_labels():
    """--running_platform adds a key segment and a `running_platform`
    label, so runs on different platforms get separate series. Without it,
    keys and labels must stay exactly as before."""
    with open("./tests/test_data/common-properties-v0.1.yml", "r") as yml_file:
        (
            _,
            _,
            default_metrics,
            exporter_timemetric_path,
            _,
            _,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )
    with open(
        "./tests/test_data/tsbs-devops-ingestion-scale100-4days.yml", "r"
    ) as yml_file:
        benchmark_config = yaml.safe_load(yml_file)
    with open(
        "./tests/test_data/tsbs_load_redistimeseries_result.json", "r"
    ) as json_file:
        results_dict = json.load(json_file)

    def prepare(**kwargs):
        timeseries_dict, _, _, _, _ = prepare_timeseries_dict(
            "1.0.0",
            benchmark_config,
            default_metrics,
            "oss-standalone",
            "oss",
            exporter_timemetric_path,
            results_dict,
            "test_name",
            "tf_github_branch",
            "tf_github_org",
            "tf_github_repo",
            "tf_triggering_env",
            **kwargs,
        )
        return timeseries_dict

    legacy = prepare()
    unset = prepare(running_platform=None)
    platform = prepare(running_platform="platform1")

    # unset: the same keys and labels as a call that doesn't pass the flag
    assert unset == legacy
    by_branch = (
        "ci.benchmarks.redislabs/by.branch/tf_triggering_env/tf_github_org/"
        "tf_github_repo/test_name/{}oss/oss-standalone/tf_github_branch/"
        "Totals.rowRate"
    )
    assert by_branch.format("") in unset
    for _, ts in unset.items():
        assert "running_platform" not in ts["labels"]

    # set: the platform goes right before the deployment, and in the labels
    assert by_branch.format("platform1/") in platform
    assert set(platform) == {
        k.replace("/test_name/oss/", "/test_name/platform1/oss/") for k in unset
    }
    for key, ts in platform.items():
        legacy_key = key.replace("/test_name/platform1/oss/", "/test_name/oss/")
        expected_labels = dict(unset[legacy_key]["labels"])
        expected_labels["running_platform"] = "platform1"
        assert ts["labels"] == expected_labels


def test_exporter_create_ts():
    import os
    import pytest

    # Ensure we have the test DB to store results
    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")

    rts_port = os.environ.get("RTS_PORT", None)
    try:
        rts = redis.Redis(port=rts_port)
        rts.ping()
        rts.flushall()
        with open(
            "./tests/test_data/redis-benchmark-full-suite-1Mkeys-100B.yml", "r"
        ) as yml_file:
            benchmark_config = yaml.safe_load(yml_file)
            merged_exporter_timemetric_path, metrics = merge_default_and_config_metrics(
                benchmark_config, None, None
            )
            with open(
                "./tests/test_data/results/oss-standalone-2021-07-23-16-15-12-71d4528-redis-benchmark-full-suite-1Mkeys-100B.json",
                "r",
            ) as json_file:
                results_dict = json.load(json_file)
                tf_github_org = "redis"
                tf_github_repo = "redis"
                tf_github_branch = "unstable"
                project_version = "6.2.4"
                tf_triggering_env = "gh"
                test_name = "redis-benchmark-full-suite-1Mkeys-100B"
                deployment_type = "oss-standalone"
                deployment_name = "oss-standalone"
                datapoints_timestamp = 1000
                (
                    prefix,
                    testcases_setname,
                    deployment_name_setname,
                    tsname_project_total_failures,
                    tsname_project_total_success,
                    running_platforms_setname,
                    build_variant_setname,
                    testcases_metric_context_path_setname,
                    testcases_and_metric_context_path_setname,
                    project_archs_setname,
                    project_oss_setname,
                    project_branches_setname,
                    project_versions_setname,
                    project_compilers_setname,
                ) = get_overall_dashboard_keynames(
                    tf_github_org,
                    tf_github_repo,
                    tf_triggering_env,
                    "build1",
                    "platform1",
                    test_name,
                )
                benchmark_duration_seconds = 60
                dataset_load_duration_seconds = 0
                _, start_time_ms, testcase_start_time_str = get_start_time_vars()

                timeseries_test_sucess_flow(
                    True,
                    project_version,
                    benchmark_config,
                    benchmark_duration_seconds,
                    dataset_load_duration_seconds,
                    metrics,
                    deployment_name,
                    deployment_type,
                    merged_exporter_timemetric_path,
                    results_dict,
                    rts,
                    start_time_ms,
                    test_name,
                    tf_github_branch,
                    tf_github_org,
                    tf_github_repo,
                    tf_triggering_env,
                    {},
                )
            ts_key = "ci.benchmarks.redislabs/by.branch/gh/redis/redis/redis-benchmark-full-suite-1Mkeys-100B/oss-standalone/unstable/max_latency_ms/RPOP"
            initial_labels = rts.ts().info(ts_key).labels

            # test again and change some metadata
            timeseries_test_sucess_flow(
                True,
                project_version,
                benchmark_config,
                benchmark_duration_seconds,
                dataset_load_duration_seconds,
                metrics,
                deployment_name,
                deployment_type,
                merged_exporter_timemetric_path,
                results_dict,
                rts,
                start_time_ms,
                test_name,
                tf_github_branch,
                tf_github_org,
                tf_github_repo,
                tf_triggering_env,
                {"arch": "x86_64", "os": "ubuntu:16.04", "compiler": "icc"},
            )
            initial_plus_update = {
                **initial_labels,
                "arch": "x86_64",
                "os": "ubuntu:16.04",
                "compiler": "icc",
            }
            assert initial_plus_update == rts.ts().info(ts_key).labels

    except redis.exceptions.ConnectionError:
        import pytest

        pytest.skip("Could not connect to Redis")


def test_common_timeseries_extraction():
    # v0.5 format
    # we're adding on purpose duplicate metrics to test for the de-duplication feature and the str vs dict feature
    metric_q50 = "Totals.overallQuantiles.all_queries.q50"
    t1_q50 = 7.18
    t2_q50 = 8.31
    self_q50 = 14.228
    metrics = [
        "$.{}".format(metric_q50),
        "$.{}".format(metric_q50),
        {
            "$.{}".format(metric_q50): {
                "target-1": t1_q50,
                "target-2": t2_q50,
            }
        },
        "$.Totals.overallQuantiles.all_queries.q100",
    ]
    results_dict = {
        "StartTime": 1631785523000,
        "EndTime": 1631785528000,
        "DurationMillis": 4933,
        "Totals": {
            "burnIn": 0,
            "limit": 0,
            "overallQuantiles": {
                "RedisTimeSeries_max_of_all_CPU_metrics_random_1_hosts_random_8h0m0s_by_1h": {
                    "q0": 0,
                    "q100": 39.285,
                    "q50": 14.228,
                    "q95": 28.045,
                    "q99": 33.075,
                    "q999": 36.537,
                },
                "all_queries": {
                    "q0": 0,
                    "q100": 39.285,
                    "q50": self_q50,
                    "q95": 28.045,
                    "q99": 33.075,
                    "q999": 36.537,
                },
            },
            "overallQueryRates": {
                "RedisTimeSeries_max_of_all_CPU_metrics_random_1_hosts_random_8h0m0s_by_1h": 2027.186427709223,
                "all_queries": 2027.186427709223,
            },
            "prewarmQueries": False,
        },
    }
    break_by_key = "branch"
    break_by_str = "by.{}".format(break_by_key)
    datapoints_timestamp = 1631785523000
    deployment_name = "oss-cluster-03-primaries"
    deployment_type = "oss-cluster"
    break_by_value = "master"
    test_name = "test1"
    tf_github_org = "redis"
    tf_github_repo = "redis"
    tf_triggering_env = "gh"

    timeseries_dict, _ = common_timeseries_extraction(
        break_by_key,
        break_by_str,
        datapoints_timestamp,
        deployment_name,
        deployment_type,
        metrics,
        break_by_value,
        results_dict,
        test_name,
        tf_github_org,
        tf_github_repo,
        tf_triggering_env,
    )
    # 3 series for q50, 1 serie for q100 (given there is no target there)
    assert len(timeseries_dict.keys()) == 4
    prefix = "ci.benchmarks.redislabs/by.branch/gh/redis/redis/test1/oss-cluster/oss-cluster-03-primaries/master/"
    key_self_q50 = "{}{}".format(prefix, metric_q50)
    key_self_t1 = "{}{}/target/target-1".format(prefix, metric_q50)
    key_self_t2 = "{}{}/target/target-2".format(prefix, metric_q50)
    assert timeseries_dict[key_self_q50]["data"] == {datapoints_timestamp: self_q50}
    assert timeseries_dict[key_self_q50]["labels"]["target+branch"] == "{} {}".format(
        break_by_value, tf_github_repo
    )
    assert timeseries_dict[key_self_t1]["data"] == {datapoints_timestamp: t1_q50}
    assert timeseries_dict[key_self_t1]["labels"]["target+branch"] == "{} {}".format(
        break_by_value, "target-1"
    )
    assert timeseries_dict[key_self_t2]["data"] == {datapoints_timestamp: t2_q50}
    assert timeseries_dict[key_self_t2]["labels"]["target+branch"] == "{} {}".format(
        break_by_value, "target-2"
    )


def test_exporter_create_ts_labels():
    import os
    import pytest

    # Ensure we have the test DB to store results
    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")

    timeseries_name = "ts1"
    time_series = {"labels": {"metric-type": "commandstats"}}
    rts_port = os.environ.get("RTS_PORT", None)
    try:
        rts = redis.Redis(port=rts_port)
        rts.ping()
        rts.flushall()
        assert True == exporter_create_ts(rts, time_series, timeseries_name)
        assert rts.exists(timeseries_name)
        # no update
        assert False == exporter_create_ts(rts, time_series, timeseries_name)
        # change existing label
        time_series["labels"]["metric-type"] = "latencystats"
        assert True == exporter_create_ts(rts, time_series, timeseries_name)
        # add new label
        time_series["labels"]["metric-name"] = "latency_usecs"
        assert True == exporter_create_ts(rts, time_series, timeseries_name)
        # no update
        assert False == exporter_create_ts(rts, time_series, timeseries_name)

    except redis.exceptions.ConnectionError:
        pytest.skip("Could not connect to Redis")


def test_get_run_full_filename_simple_branch():
    result = get_run_full_filename(
        start_time_str="2026-02-09-16-10-52",
        deployment_type="oss-standalone",
        github_org="RediSearch",
        github_repo="RediSearch",
        github_branch="master",
        test_name="bench1",
        github_sha="abc123",
    )
    assert result == (
        "2026-02-09-16-10-52-RediSearch-RediSearch-master"
        "-bench1-oss-standalone-abc123.json"
    )
    assert "/" not in result


def test_get_run_full_filename_branch_with_slash():
    """Regression test: branch names containing '/' must be sanitized so the
    resulting filename does not contain directory separators."""
    result = get_run_full_filename(
        start_time_str="2026-02-09-16-10-52",
        deployment_type="oss-standalone-threads-6",
        github_org="RediSearch",
        github_repo="RediSearch",
        github_branch="bd/hnsw-shared-lock",
        test_name="vecsim-arxiv-titles-384-angular-filters-m16-ef-128-tag-filter",
        github_sha="8727375b1c77b7f4bd509fb2105662b61fdc281d",
    )
    assert "/" not in result
    assert "bd-hnsw-shared-lock" in result
    assert result == (
        "2026-02-09-16-10-52-RediSearch-RediSearch-bd-hnsw-shared-lock"
        "-vecsim-arxiv-titles-384-angular-filters-m16-ef-128-tag-filter"
        "-oss-standalone-threads-6"
        "-8727375b1c77b7f4bd509fb2105662b61fdc281d.json"
    )


def test_get_run_full_filename_branch_with_multiple_slashes():
    """Branch names like 'feat/area/thing' should have all slashes replaced."""
    result = get_run_full_filename(
        start_time_str="2026-01-01-00-00-00",
        deployment_type="oss-standalone",
        github_org="org",
        github_repo="repo",
        github_branch="feat/area/thing",
        test_name="test",
        github_sha="deadbeef",
    )
    assert "/" not in result
    assert "feat-area-thing" in result


# --------------------------------------------------------------------------- #
# push_data_to_redistimeseries: two round trips, whatever the series count
# --------------------------------------------------------------------------- #
class _FakeInfo:
    def __init__(self, labels):
        self.labels = labels


class _FakePipeline:
    """Records what was queued and hands back programmed results."""

    def __init__(self, owner):
        self.owner = owner
        self.queued = []

    def info(self, key):
        self.queued.append(("info", key))
        return self

    def create(self, key, **kwargs):
        self.queued.append(("create", key, kwargs))
        return self

    def alter(self, key, **kwargs):
        self.queued.append(("alter", key, kwargs))
        return self

    def add(self, key, timestamp, value, **kwargs):
        self.queued.append(("add", key, timestamp, value))
        return self

    def pexpire(self, key, msecs):
        self.queued.append(("pexpire", key, msecs))
        return self

    def execute(self, raise_on_error=True):
        self.owner.executions.append(list(self.queued))
        # redis-py packs every queued command before sending any of them, so an
        # argument its encoder rejects fails the whole pipeline with DataError.
        encoder = Encoder("utf-8", "strict", False)
        for cmd in self.queued:
            for arg in cmd[1:]:
                if not isinstance(arg, dict):
                    encoder.encode(arg)
        raised = self.owner.raise_on_execution.get(len(self.owner.executions))
        if raised is not None:
            raise raised
        results = []
        for cmd in self.queued:
            kind, key = cmd[0], cmd[1]
            if kind == "info" and key in self.owner.failing_infos:
                results.append(
                    redis.exceptions.ResponseError(self.owner.failing_infos[key])
                )
            elif kind == "info":
                if key in self.owner.existing:
                    results.append(_FakeInfo(dict(self.owner.existing[key])))
                else:
                    results.append(
                        redis.exceptions.ResponseError("TSDB: the key does not exist")
                    )
            elif kind == "add" and key in self.owner.failing_adds:
                results.append(redis.exceptions.ResponseError("TSDB: rejected"))
            elif kind == "create" and key in self.owner.failing_creates:
                results.append(
                    redis.exceptions.ResponseError(self.owner.failing_creates[key])
                )
            else:
                results.append(True)
        return results


class _FakeTSNamespace:
    def __init__(self, owner):
        self.owner = owner

    def pipeline(self, transaction=True):
        return _FakePipeline(self.owner)

    # direct (non-pipelined) calls, used by check_rts_labels
    def info(self, key):
        self.owner.direct_calls.append(("info", key))
        return _FakeInfo(dict(self.owner.existing.get(key, {})))

    def alter(self, key, labels=None):
        self.owner.direct_calls.append(("alter", key, labels))
        self.owner.existing[key] = dict(labels)
        return True


class _FakeRTS:
    def __init__(
        self,
        existing=None,
        failing_adds=(),
        failing_creates=None,
        failing_infos=None,
        raise_on_execution=None,
    ):
        self.existing = existing or {}
        self.failing_adds = set(failing_adds)
        # key -> error message returned for that TS.CREATE / TS.INFO
        self.failing_creates = dict(failing_creates or {})
        self.failing_infos = dict(failing_infos or {})
        # 1-based execute() call -> exception it raises (timeout, reset, ...)
        self.raise_on_execution = dict(raise_on_execution or {})
        self.executions = []
        self.direct_calls = []

    def ts(self):
        return _FakeTSNamespace(self)


def _series(labels, data):
    return {"labels": dict(labels), "data": dict(data)}


def test_push_uses_two_round_trips_regardless_of_series_count():
    for n_series in (1, 5, 40):
        tsd = {
            f"key/{i}": _series({"arch": "x86_64"}, {1000 + i: float(i)})
            for i in range(n_series)
        }
        rts = _FakeRTS()
        errors, inserts = push_data_to_redistimeseries(rts, tsd)
        assert errors == 0
        assert inserts == n_series
        # the whole point: cost does not scale with the number of series
        assert (
            len(rts.executions) == 2
        ), f"{n_series} series took {len(rts.executions)} round trips"


def test_push_creates_missing_and_skips_create_for_existing():
    labels = {"arch": "x86_64", "test_name": "t"}
    tsd = {
        "exists/1": _series(labels, {1000: 1.0}),
        "missing/1": _series(labels, {1000: 2.0}),
    }
    rts = _FakeRTS(existing={"exists/1": labels})
    errors, inserts = push_data_to_redistimeseries(rts, tsd)
    assert (errors, inserts) == (0, 2)
    writer = rts.executions[1]
    kinds = [(c[0], c[1]) for c in writer]
    assert ("create", "missing/1") in kinds
    assert ("create", "exists/1") not in kinds
    # matching labels must not trigger a needless TS.ALTER
    assert ("alter", "exists/1") not in kinds


def test_push_alters_when_labels_drifted():
    tsd = {"k": _series({"arch": "x86_64", "branch": "new"}, {1000: 1.0})}
    rts = _FakeRTS(existing={"k": {"arch": "x86_64", "branch": "old"}})
    push_data_to_redistimeseries(rts, tsd)
    kinds = [(c[0], c[1]) for c in rts.executions[1]]
    assert ("alter", "k") in kinds


def test_push_counts_failed_datapoints_rather_than_reporting_success():
    tsd = {
        "good": _series({}, {1000: 1.0}),
        "bad": _series({}, {1000: 2.0, 2000: 3.0}),
    }
    rts = _FakeRTS(failing_adds={"bad"})
    errors, inserts = push_data_to_redistimeseries(rts, tsd)
    assert errors == 2, "both rejected datapoints must be counted"
    assert inserts == 1


def test_push_drops_none_labels_and_qualifies_aarch64_keys():
    tsd = {
        "plain/key": _series({"arch": "aarch64", "empty": None}, {1000: 1.0}),
        "already/aarch64/key": _series({"arch": "aarch64"}, {1000: 1.0}),
    }
    rts = _FakeRTS()
    push_data_to_redistimeseries(rts, tsd)
    created = {c[1]: c[2]["labels"] for c in rts.executions[1] if c[0] == "create"}
    assert "plain/key/arch/aarch64" in created, created
    assert (
        "already/aarch64/key" in created
    ), "key already naming the arch must not be rewritten"
    assert "empty" not in created["plain/key/arch/aarch64"]


def test_push_auto_timestamp_sends_star_not_the_value():
    tsd = {"k": _series({}, {None: 7.5})}
    rts = _FakeRTS()
    errors, inserts = push_data_to_redistimeseries(rts, tsd)
    assert (errors, inserts) == (0, 1)
    adds = [c for c in rts.executions[1] if c[0] == "add"]
    assert adds == [("add", "k", "*", 7.5)], adds


def test_push_is_a_noop_without_client_or_data():
    assert push_data_to_redistimeseries(None, {"k": _series({}, {1: 1.0})}) == (0, 0)
    assert push_data_to_redistimeseries(_FakeRTS(), None) == (0, 0)
    rts = _FakeRTS()
    assert push_data_to_redistimeseries(rts, {}) == (0, 0)
    assert rts.executions == [], "an empty push must not talk to the database"


def _timeout():
    return redis.exceptions.TimeoutError("Timeout reading from socket")


def test_push_timeout_on_probe_is_counted_not_raised():
    tsd = {"a": _series({}, {1000: 1.0}), "b": _series({}, {1000: 2.0, 2000: 3.0})}
    rts = _FakeRTS(raise_on_execution={1: _timeout()})
    assert push_data_to_redistimeseries(rts, tsd) == (3, 0)
    assert len(rts.executions) == 1, "nothing may be written after a failed probe"


def test_push_timeout_on_write_is_counted_not_raised():
    tsd = {"a": _series({}, {1000: 1.0}), "b": _series({}, {1000: 2.0, 2000: 3.0})}
    rts = _FakeRTS(raise_on_execution={2: _timeout()})
    assert push_data_to_redistimeseries(rts, tsd) == (3, 0)


def test_push_connection_error_propagates():
    # An unreachable datasink must reach the caller (and whatever error policy
    # it has), exactly as it did before the push was pipelined.
    import pytest

    tsd = {"a": _series({}, {1000: 1.0})}
    for execution in (1, 2):
        rts = _FakeRTS(
            raise_on_execution={
                execution: redis.exceptions.ConnectionError("Connection reset")
            }
        )
        with pytest.raises(redis.exceptions.ConnectionError):
            push_data_to_redistimeseries(rts, tsd)
        assert len(rts.executions) == execution


def test_push_connection_refused_propagates_with_real_client():
    import socket

    import pytest

    # grab a port nobody is listening on
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    rts = redis.Redis(host="127.0.0.1", port=port, socket_connect_timeout=1)
    with pytest.raises(redis.exceptions.ConnectionError):
        push_data_to_redistimeseries(rts, {"a": _series({}, {1000: 1.0})})


def test_push_skips_non_numeric_values_and_still_writes_the_rest():
    tsd = {
        "none": _series({}, {1000: None}),
        "bool": _series({}, {1000: True}),
        "obj": _series({}, {1000: object()}),
        "ok": _series({}, {1000: 1.5}),
    }
    rts = _FakeRTS()
    errors, inserts = push_data_to_redistimeseries(rts, tsd)
    assert (errors, inserts) == (3, 1)
    adds = [c for c in rts.executions[1] if c[0] == "add"]
    assert adds == [("add", "ok", 1000, 1.5)], adds


def test_push_casts_numpy_scalars_instead_of_losing_the_push():
    import numpy as np

    tsd = {
        "i64": _series({}, {np.int64(1000): np.int64(7)}),
        "f64": _series({}, {1000: np.float64(1.5)}),
        "f32": _series({}, {1000: np.float32(0.5)}),
        "str": _series({}, {1000: "2.5"}),
        "nbool": _series({}, {1000: np.bool_(True)}),
    }
    rts = _FakeRTS()
    errors, inserts = push_data_to_redistimeseries(rts, tsd)
    assert (errors, inserts) == (1, 4)
    adds = {c[1]: c[2:] for c in rts.executions[1] if c[0] == "add"}
    assert adds["i64"] == (1000, 7)
    assert type(adds["i64"][0]) is int and type(adds["i64"][1]) is int
    # numpy.float64 is a float subclass that redis-py would repr() as
    # "np.float64(1.5)"; it must reach the wire as a plain float
    assert adds["f64"] == (1000, 1.5) and type(adds["f64"][1]) is float
    assert adds["f32"] == (1000, 0.5) and type(adds["f32"][1]) is float
    assert adds["str"] == (1000, "2.5")
    assert "nbool" not in adds


def test_push_failed_create_propagates():
    # Before the push was pipelined, a TS.CREATE failure other than "already
    # exists" raised out of exporter_create_ts; keep that contract.
    import pytest

    tsd = {
        "k": _series({"arch": "x86_64"}, {1000: 1.0}),
        "other": _series({}, {1000: 2.0}),
    }
    rts = _FakeRTS(failing_creates={"k": "TSDB: invalid labels"})
    with pytest.raises(redis.exceptions.ResponseError, match="invalid labels"):
        push_data_to_redistimeseries(rts, tsd)
    # the rest of the pipeline was still sent and answered
    assert len(rts.executions) == 2


def test_push_unexpected_probe_error_propagates():
    import pytest

    tsd = {"k": _series({}, {1000: 1.0})}
    rts = _FakeRTS(
        failing_infos={
            "k": "WRONGTYPE Operation against a key holding the wrong kind of value"
        }
    )
    with pytest.raises(redis.exceptions.ResponseError, match="WRONGTYPE"):
        push_data_to_redistimeseries(rts, tsd)
    assert len(rts.executions) == 1, "nothing may be written after a failed probe"


def test_push_create_race_is_benign_and_reconciles_labels():
    # The key appeared between the probe and the write (a concurrent runner, or
    # the write pipeline replayed by retry_on_timeout). That is not an error,
    # but the labels on the existing series still have to be ours.
    labels = {"arch": "x86_64", "branch": "mine"}
    tsd = {"k": _series(labels, {1000: 1.0, 2000: 2.0})}
    rts = _FakeRTS(
        # what the concurrent creator left behind
        existing={"k": {"arch": "x86_64", "branch": "theirs"}},
        # ... which the probe did not see yet
        failing_infos={"k": "ERR TSDB: the key does not exist"},
        failing_creates={"k": "ERR TSDB: key already exists"},
    )
    errors, inserts = push_data_to_redistimeseries(rts, tsd)
    assert (errors, inserts) == (0, 2)
    assert ("info", "k") in rts.direct_calls
    assert ("alter", "k", labels) in rts.direct_calls
    assert rts.existing["k"] == labels


def test_push_create_race_with_matching_labels_does_not_alter():
    labels = {"arch": "x86_64"}
    tsd = {"k": _series(labels, {1000: 1.0})}
    rts = _FakeRTS(
        existing={"k": dict(labels)},
        failing_infos={"k": "ERR TSDB: the key does not exist"},
        failing_creates={"k": "ERR TSDB: key already exists"},
    )
    assert push_data_to_redistimeseries(rts, tsd) == (0, 1)
    assert [c[0] for c in rts.direct_calls] == ["info"]


def _real_rts_or_skip():
    import os

    import pytest

    if "RTS_PORT" not in os.environ:
        pytest.skip("RTS_PORT environment variable not set")
    rts = redis.Redis(port=os.environ["RTS_PORT"])
    try:
        rts.ping()
    except redis.exceptions.ConnectionError:
        pytest.skip("Could not connect to Redis")
    return rts


def test_push_real_rts_numpy_values_and_expire():
    import numpy as np

    rts = _real_rts_or_skip()
    rts.flushall()
    tsd = {
        "np/i64": _series({"metric": "a"}, {1000: np.int64(7), 2000: 8}),
        "np/f64": _series({"metric": "b"}, {1000: np.float64(1.5)}),
        "np/bad": _series({"metric": "c"}, {1000: True, 2000: 3.0}),
    }
    errors, inserts = push_data_to_redistimeseries(rts, tsd, expire_msecs=60000)
    assert (errors, inserts) == (1, 4)
    assert rts.ts().range("np/i64", "-", "+") == [(1000, 7.0), (2000, 8.0)]
    assert rts.ts().range("np/f64", "-", "+") == [(1000, 1.5)]
    assert rts.ts().range("np/bad", "-", "+") == [(2000, 3.0)]
    assert rts.ts().info("np/f64").labels == {"metric": "b"}
    assert 0 < rts.pttl("np/i64") <= 60000
    # a second push is idempotent and must not count anything new as an error
    errors, inserts = push_data_to_redistimeseries(rts, tsd, expire_msecs=60000)
    assert (errors, inserts) == (1, 4)


class _RacingRTS:
    """Real client that creates the key, with other labels, right after the probe."""

    def __init__(self, real, key, their_labels):
        self.real = real
        self.key = key
        self.their_labels = their_labels
        self.raced = False

    def ts(self):
        outer = self
        real_ts = self.real.ts()

        class _NS:
            def pipeline(self, transaction=True):
                pipe = real_ts.pipeline(transaction=transaction)
                if not outer.raced:
                    original_execute = pipe.execute

                    def execute(raise_on_error=True):
                        result = original_execute(raise_on_error=raise_on_error)
                        outer.raced = True
                        outer.real.ts().create(outer.key, labels=outer.their_labels)
                        return result

                    pipe.execute = execute
                return pipe

            def info(self, key):
                return real_ts.info(key)

            def alter(self, key, **kwargs):
                return real_ts.alter(key, **kwargs)

        return _NS()

    def __getattr__(self, name):
        return getattr(self.real, name)


def test_push_real_rts_create_race_reconciles_labels():
    rts = _real_rts_or_skip()
    rts.flushall()
    labels = {"branch": "mine", "metric": "x"}
    tsd = {"race/k": _series(labels, {1000: 1.0})}
    racing = _RacingRTS(rts, "race/k", {"branch": "theirs"})
    errors, inserts = push_data_to_redistimeseries(racing, tsd)
    assert racing.raced
    assert (errors, inserts) == (0, 1)
    assert rts.ts().info("race/k").labels == labels
    assert rts.ts().range("race/k", "-", "+") == [(1000, 1.0)]


def test_push_real_rts_wrongtype_propagates():
    import pytest

    rts = _real_rts_or_skip()
    rts.flushall()
    rts.set("plain/string", "x")
    with pytest.raises(redis.exceptions.ResponseError):
        push_data_to_redistimeseries(rts, {"plain/string": _series({}, {1000: 1.0})})
