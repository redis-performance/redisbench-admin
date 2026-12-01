#  Apache License Version 2.0
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import csv
import datetime
import datetime as dt
import logging
import os
import time
import redis

from pytablewriter import MarkdownTableWriter

from redisbench_admin.run.aibench_run_inference_redisai_vision.aibench_run_inference_redisai_vision import (
    prepare_aibench_benchmark_command,
)
from redisbench_admin.run.ann.ann import (
    prepare_ann_benchmark_command,
    ANN_MULTIRUN_PATH,
)
from redisbench_admin.run.ftsb.ftsb import prepare_ftsb_benchmark_command
from redisbench_admin.run.memtier_benchmark.memtier_benchmark import (
    prepare_memtier_benchmark_command,
)
from redisbench_admin.run.metrics import (
    CPU_USAGE_SUMMARY_METRICS,
    extract_results_table,
)
from redisbench_admin.run.redis_benchmark.redis_benchmark import (
    prepare_redis_benchmark_command,
)
from redisbench_admin.run.redisgraph_benchmark_go.redisgraph_benchmark_go import (
    prepare_redisgraph_benchmark_go_command,
)
from redisbench_admin.run.tsbs_run_queries_redistimeseries.tsbs_run_queries_redistimeseries import (
    prepare_tsbs_benchmark_command,
)
from redisbench_admin.run.ycsb.ycsb import (
    prepare_ycsb_benchmark_command,
    prepare_go_ycsb_benchmark_command,
)
from redisbench_admin.run_remote.args import OVERRIDE_MODULES
from redisbench_admin.run_remote.remote_helpers import (
    extract_module_semver_from_info_modules_cmd,
)
from redisbench_admin.utils.benchmark_config import (
    parse_exporter_timemetric,
    parse_exporter_metrics_definition,
    parse_exporter_timemetric_definition,
    check_required_modules,
    get_default_setup_names,
)
from redisbench_admin.utils.utils import _dbconfig_value, redact_command
from redisbench_admin.utils.redisgraph_benchmark_go import (
    get_redisbench_admin_remote_path,
)
from redisbench_admin.utils.remote import (
    extract_perversion_timeseries_from_results,
    extract_perbranch_timeseries_from_results,
    extract_perhash_timeseries_from_results,
    ARCH_X86,
)
from redisbench_admin.run.asm import execute_asm_commands

BENCHMARK_REPETITIONS = int(os.getenv("BENCHMARK_REPETITIONS", 1))
# circleci related info
CIRCLE_BUILD_URL = os.getenv("CIRCLE_BUILD_URL", None)
CIRCLE_JOB = os.getenv("CIRCLE_JOB", None)
WH_TOKEN = os.getenv("PERFORMANCE_WH_TOKEN", None)
PERFORMANCE_GH_TOKEN = os.getenv("PERFORMANCE_GH_TOKEN", None)
REDIS_BINARY = os.getenv("REDIS_BINARY", "redis-server")
# how often FT.INFO is polled while waiting for the secondary indices to be
# built. kept coarse enough not to perturb the very thing being measured
SEARCH_INDEXING_POLL_INTERVAL_SECS = float(
    os.getenv("SEARCH_INDEXING_POLL_INTERVAL_SECS", 1.0)
)
# the wait used to be unbounded. a ceiling turns a stuck or unreadable index into
# a failed test instead of a job that hangs until CI kills it. deliberately far
# above any real build ( 3 hours ) so that it only ever catches a genuine hang
SEARCH_INDEXING_TIMEOUT_SECS = float(
    os.getenv("SEARCH_INDEXING_TIMEOUT_SECS", 3 * 60 * 60)
)


def search_indexing_poll_interval_secs(benchmark_config=None):
    """How often FT.INFO is polled while waiting for the secondary indices.

    Precedence: an explicit `dbconfig.indexing_poll_interval_secs` in the
    benchmark yml wins first -- a benchmark's own timing requirement shouldn't
    depend on how the CI job invoking it happens to be wired. Otherwise
    SEARCH_INDEXING_POLL_INTERVAL_SECS decides it.
    """
    yaml_value = _dbconfig_value(benchmark_config, "indexing_poll_interval_secs")
    if yaml_value is not None:
        return float(yaml_value)
    return SEARCH_INDEXING_POLL_INTERVAL_SECS


# Tools that can run as background_clientconfig. A background client produces
# no results file, so only tools whose command can be prepared without one are
# accepted (e.g. ftsb_/tsbs_ require --json-out-file/--results-file).
BACKGROUND_CLIENT_TOOLS = ["memtier_benchmark", "redis-benchmark"]


def background_client_tool_sanity_check(benchmark_tool):
    if benchmark_tool not in BACKGROUND_CLIENT_TOOLS:
        raise Exception(
            "Benchmark tool {} is not supported as a background client. "
            "Supported tools: {}".format(benchmark_tool, BACKGROUND_CLIENT_TOOLS)
        )


def extract_input_file_url_from_parameters(entry, benchmark_tool):
    """
    Extract the input file URL from the parameters entry.
    Different tools use different parameter names:
    - ftsb_*: uses "input" parameter
    - tsbs_*, aibench_*: uses "file" parameter
    - memtier_benchmark: uses "monitor-input" in arguments string

    Args:
        entry: The benchmark config entry containing "parameters" or "arguments"
        benchmark_tool: The benchmark tool name

    Returns:
        The file URL if found, None otherwise
    """
    # Handle memtier_benchmark with monitor-input in arguments
    if "memtier_benchmark" in benchmark_tool:
        from redisbench_admin.run.memtier_benchmark.memtier_benchmark import (
            extract_monitor_input_from_arguments,
        )

        if "arguments" in entry:
            monitor_input = extract_monitor_input_from_arguments(entry["arguments"])
            if monitor_input and (
                monitor_input.startswith("http") or monitor_input.startswith("s3")
            ):
                return monitor_input
        return None

    if "parameters" not in entry:
        return None

    # Determine which parameter name to look for based on the tool
    if "ftsb_" in benchmark_tool:
        param_name = "input"
    elif "tsbs_" in benchmark_tool or "aibench_" in benchmark_tool:
        param_name = "file"
    else:
        return None

    parameters = entry["parameters"]

    # Handle v0.4 spec where parameters is a dict
    if isinstance(parameters, dict):
        return parameters.get(param_name)

    # Handle v0.1-0.3 spec where parameters is a list of dicts
    if isinstance(parameters, list):
        for param in parameters:
            if isinstance(param, dict) and param_name in param:
                return param[param_name]

    return None


def prepare_benchmark_parameters(
    benchmark_config,
    benchmark_tool,
    server_plaintext_port,
    server_private_ip,
    remote_results_file,
    isremote=False,
    current_workdir=None,
    cluster_api_enabled=False,
    config_key="clientconfig",
    client_public_ip=None,
    username=None,
    private_key=None,
    client_ssh_port=None,
    redis_password=None,
    log_out_file=None,
):
    command_arr = None
    command_str = None
    # v0.1 to 0.3 spec
    if type(benchmark_config[config_key]) == list:
        for entry in benchmark_config[config_key]:
            if "parameters" in entry:
                # Extract input file URL from parameters
                input_file_url = extract_input_file_url_from_parameters(
                    entry, benchmark_tool
                )
                command_arr, command_str = prepare_benchmark_parameters_specif_tooling(
                    benchmark_tool,
                    cluster_api_enabled,
                    command_arr,
                    command_str,
                    current_workdir,
                    entry,
                    isremote,
                    remote_results_file,
                    server_plaintext_port,
                    server_private_ip,
                    client_public_ip,
                    username,
                    private_key,
                    client_ssh_port,
                    redis_password,
                    input_file_url,
                    log_out_file,
                )
    # v0.4 spec
    elif type(benchmark_config[config_key]) == dict:
        entry = benchmark_config[config_key]
        # Extract input file URL from parameters
        input_file_url = extract_input_file_url_from_parameters(entry, benchmark_tool)
        command_arr, command_str = prepare_benchmark_parameters_specif_tooling(
            benchmark_tool,
            cluster_api_enabled,
            command_arr,
            command_str,
            current_workdir,
            entry,
            isremote,
            remote_results_file,
            server_plaintext_port,
            server_private_ip,
            client_public_ip,
            username,
            private_key,
            client_ssh_port,
            redis_password,
            input_file_url,
            log_out_file,
        )
    printed_command_str = redact_command(command_str, redis_password)
    printed_command_arr = redact_command(command_arr, redis_password)
    if printed_command_str is not None and len(printed_command_str) > 500:
        printed_command_str = printed_command_str[:500] + "... (trimmed output) ..."
        printed_command_arr = printed_command_arr[:1] + ["(...) trimmed output...."]
    logging.info(
        "Running the benchmark with the following parameters:\n\tArgs array: {}\n\tArgs str: {}".format(
            printed_command_arr, printed_command_str
        )
    )
    return command_arr, command_str


def prepare_benchmark_parameters_specif_tooling(
    benchmark_tool,
    cluster_api_enabled,
    command_arr,
    command_str,
    current_workdir,
    entry,
    isremote,
    remote_results_file,
    server_plaintext_port,
    server_private_ip,
    client_public_ip,
    username,
    private_key,
    client_ssh_port,
    redis_password=None,
    input_file_url=None,
    log_out_file=None,
):
    if "redis-benchmark" in benchmark_tool:
        command_arr, command_str = prepare_redis_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            cluster_api_enabled,
            current_workdir,
        )
        if isremote is True and remote_results_file is not None:
            redirect_file = "> {}".format(remote_results_file)
            command_arr.append(redirect_file)
            command_str = command_str + " " + redirect_file
    if "redisgraph-benchmark-go" in benchmark_tool:
        if isremote is True:
            benchmark_tool = "/tmp/redisgraph-benchmark-go"
        command_arr, command_str = prepare_redisgraph_benchmark_go_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            remote_results_file,
            isremote,
        )
    if "ycsb" in benchmark_tool and "go-ycsb" not in benchmark_tool:
        if isremote is True:
            benchmark_tool = "/tmp/ycsb/bin/ycsb"
            current_workdir = "/tmp/ycsb"
        command_arr, command_str = prepare_ycsb_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            current_workdir,
        )
    if "go-ycsb" in benchmark_tool:
        if isremote is True:
            benchmark_tool = "/tmp/{}".format(benchmark_tool)
        command_arr, command_str = prepare_go_ycsb_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            current_workdir,
            cluster_api_enabled,
            redis_password,
        )

    if "tsbs_" in benchmark_tool:
        input_data_file = None
        if isremote is True:
            from redisbench_admin.utils.utils import get_remote_input_file_from_url

            benchmark_tool = "/tmp/{}".format(benchmark_tool)
            input_data_file = get_remote_input_file_from_url(input_file_url)
        (
            command_arr,
            command_str,
        ) = prepare_tsbs_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            current_workdir,
            remote_results_file,
            input_data_file,
            isremote,
            cluster_api_enabled,
        )
    if "memtier_benchmark" in benchmark_tool:
        # For remote execution, get the remote path for monitor-input file
        remote_monitor_file = None
        if isremote and input_file_url:
            from redisbench_admin.utils.utils import get_remote_input_file_from_url

            remote_monitor_file = get_remote_input_file_from_url(input_file_url)
        (
            command_arr,
            command_str,
        ) = prepare_memtier_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            cluster_api_enabled,
            remote_results_file,
            redis_password,
            local_temp_dir=current_workdir if current_workdir else "/tmp",
            is_remote=isremote,
            remote_monitor_file=remote_monitor_file,
        )
    if "ann" in benchmark_tool:
        ann_path = ANN_MULTIRUN_PATH
        if isremote is True:
            [recv_exit_status, stdout, stderr] = get_redisbench_admin_remote_path(
                client_public_ip, username, private_key, client_ssh_port
            )[0]
            ann_path = stdout[0].strip() + "/run/ann/pkg/multirun.py"
            logging.info("Remote ann-benchmark path: {}".format(ann_path))

        (
            command_arr,
            command_str,
        ) = prepare_ann_benchmark_command(
            server_private_ip,
            server_plaintext_port,
            cluster_api_enabled,
            entry,
            remote_results_file,
            current_workdir,
            ann_path,
        )
    if "ftsb_" in benchmark_tool:
        input_data_file = None
        if isremote is True:
            from redisbench_admin.utils.utils import get_remote_input_file_from_url

            benchmark_tool = "/tmp/{}".format(benchmark_tool)
            input_data_file = get_remote_input_file_from_url(input_file_url)
        (
            command_arr,
            command_str,
        ) = prepare_ftsb_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            current_workdir,
            remote_results_file,
            input_data_file,
            isremote,
            cluster_api_enabled,
            redis_password,
            log_out_file,
        )
    if "aibench_" in benchmark_tool:
        input_data_file = None
        if isremote is True:
            from redisbench_admin.utils.utils import get_remote_input_file_from_url

            benchmark_tool = "/tmp/{}".format(benchmark_tool)
            input_data_file = get_remote_input_file_from_url(input_file_url)
        (
            command_arr,
            command_str,
        ) = prepare_aibench_benchmark_command(
            benchmark_tool,
            server_private_ip,
            server_plaintext_port,
            entry,
            current_workdir,
            remote_results_file,
            input_data_file,
            isremote,
        )
    return command_arr, command_str


def common_exporter_logic(
    deployment_name,
    deployment_type,
    exporter_timemetric_path,
    metrics,
    results_dict,
    test_name,
    tf_github_branch,
    tf_github_org,
    tf_github_repo,
    tf_triggering_env,
    artifact_version="N/A",
    metadata_tags={},
    build_variant_name=None,
    running_platform=None,
    datapoints_timestamp=None,
    tf_github_sha=None,
    arch=ARCH_X86,
):
    per_version_time_series_dict = {}
    per_branch_time_series_dict = {}
    per_hash_time_series_dict = {}
    testcase_metric_context_paths = []
    version_target_tables = None
    branch_target_tables = None
    hash_target_tables = None
    used_ts = datapoints_timestamp

    if exporter_timemetric_path is not None and used_ts is None:
        # extract timestamp
        used_ts = parse_exporter_timemetric(exporter_timemetric_path, results_dict)

    if used_ts is None:
        used_ts = int(datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000.0)
        logging.warning(
            "Error while trying to parse datapoints timestamp. Using current system timestamp Error: {}".format(
                used_ts
            )
        )
    assert used_ts is not None
    if (
        artifact_version is not None
        and artifact_version != ""
        and artifact_version != "N/A"
    ):
        # extract per-version datapoints
        (
            _,
            per_version_time_series_dict,
            version_target_tables,
        ) = extract_perversion_timeseries_from_results(
            used_ts,
            metrics,
            results_dict,
            artifact_version,
            tf_github_org,
            tf_github_repo,
            deployment_name,
            deployment_type,
            test_name,
            tf_triggering_env,
            metadata_tags,
            build_variant_name,
            running_platform,
            testcase_metric_context_paths,
            tf_github_sha=tf_github_sha,
            arch=arch,
        )
    if tf_github_branch is not None and tf_github_branch != "":
        # extract per branch datapoints
        (
            _,
            per_branch_time_series_dict,
            branch_target_tables,
        ) = extract_perbranch_timeseries_from_results(
            used_ts,
            metrics,
            results_dict,
            str(tf_github_branch),
            tf_github_org,
            tf_github_repo,
            deployment_name,
            deployment_type,
            test_name,
            tf_triggering_env,
            metadata_tags,
            build_variant_name,
            running_platform,
            testcase_metric_context_paths,
            tf_github_sha=tf_github_sha,
            arch=arch,
        )
    else:
        logging.error(
            "Requested to push data to RedisTimeSeries but "
            'no exporter definition was found. Missing "exporter" config.'
        )
    if tf_github_sha is not None and tf_github_sha != "":
        (
            _,
            per_hash_time_series_dict,
            hash_target_tables,
        ) = extract_perhash_timeseries_from_results(
            used_ts,
            metrics,
            results_dict,
            str(tf_github_sha),
            tf_github_org,
            tf_github_repo,
            deployment_name,
            deployment_type,
            test_name,
            tf_triggering_env,
            metadata_tags,
            build_variant_name,
            running_platform,
            testcase_metric_context_paths,
            arch=arch,
        )
    return (
        per_version_time_series_dict,
        per_branch_time_series_dict,
        testcase_metric_context_paths,
        version_target_tables,
        branch_target_tables,
        per_hash_time_series_dict,
        hash_target_tables,
    )


def get_start_time_vars(start_time=None):
    if start_time is None:
        start_time = dt.datetime.utcnow()
    start_time_ms = int((start_time - dt.datetime(1970, 1, 1)).total_seconds() * 1000)
    start_time_str = start_time.strftime("%Y-%m-%d-%H-%M-%S")
    return start_time, start_time_ms, start_time_str


def check_dbconfig_tool_requirement(benchmark_config, dbconfig_keyname="dbconfig"):
    required = False
    if dbconfig_keyname in benchmark_config:
        dbconfig = benchmark_config[dbconfig_keyname]
        # Handle both dict and list formats
        if isinstance(dbconfig, dict):
            # New format: dbconfig is a dict
            if "tool" in dbconfig:
                required = True
        elif isinstance(dbconfig, list):
            # Old format: dbconfig is a list of dicts
            for k in dbconfig:
                if isinstance(k, dict) and "tool" in k:
                    required = True
    return required


def check_dbconfig_keyspacelen_requirement(
    benchmark_config, dbconfig_keyname="dbconfig"
):
    required = False
    keyspacelen = None
    keyspacelen_min = None
    if dbconfig_keyname in benchmark_config:
        if type(benchmark_config[dbconfig_keyname]) == list:
            for k in benchmark_config[dbconfig_keyname]:
                # Handle both dict and non-dict entries in the list
                if isinstance(k, dict) and "check" in k:
                    if "keyspacelen" in k["check"]:
                        required = True
                        keyspacelen = int(k["check"]["keyspacelen"])
                    if "keyspacelen_min" in k["check"]:
                        required = True
                        keyspacelen_min = int(k["check"]["keyspacelen_min"])
        if type(benchmark_config[dbconfig_keyname]) == dict:
            if "check" in benchmark_config[dbconfig_keyname]:
                if "keyspacelen" in benchmark_config[dbconfig_keyname]["check"]:
                    required = True
                    keyspacelen = int(
                        benchmark_config[dbconfig_keyname]["check"]["keyspacelen"]
                    )
                if "keyspacelen_min" in benchmark_config[dbconfig_keyname]["check"]:
                    required = True
                    keyspacelen_min = int(
                        benchmark_config[dbconfig_keyname]["check"]["keyspacelen_min"]
                    )
    return required, keyspacelen, keyspacelen_min


# --- maxmemory cap ------------------------------------------------------------

GIB = 1024**3
MAXMEMORY_PCT_KEY = "maxmemory_pct"


def parse_maxmemory_pct(value):
    """Return `value` as an int in [0, 100]; raise ValueError otherwise."""
    if isinstance(value, bool):
        raise ValueError("expected an integer, got a boolean")
    if isinstance(value, float) and not value.is_integer():
        raise ValueError("expected an integer, got {}".format(value))
    pct = int(value)
    if not 0 <= pct <= 100:
        raise ValueError("{} is out of range [0, 100]".format(pct))
    return pct


def resolve_maxmemory_pct(cli_pct, benchmark_config, dbconfig_keyname="dbconfig"):
    """Resolve the maxmemory cap percentage for a benchmark.

    Precedence: `--maxmemory-pct` (when given) > spec `dbconfig.maxmemory_pct`
    > no cap. A value of 0 explicitly disables the cap, so `--maxmemory-pct 0`
    turns off a cap the spec asks for. An invalid value is logged and ignored
    (no cap) rather than failing the run.

    Returns the percentage as an int in (0, 100], or None when no cap applies.
    """
    if cli_pct is not None:
        source, value = "--maxmemory-pct", cli_pct
    else:
        source = "{}.{}".format(dbconfig_keyname, MAXMEMORY_PCT_KEY)
        value = _dbconfig_value(benchmark_config, MAXMEMORY_PCT_KEY, dbconfig_keyname)
        if value is None:
            return None
    try:
        pct = parse_maxmemory_pct(value)
    except (TypeError, ValueError) as e:
        logging.warning(
            "Ignoring invalid {}={!r} ({}). Not capping maxmemory.".format(
                source, value, e
            )
        )
        return None
    if pct == 0:
        logging.info("maxmemory cap disabled by {}=0".format(source))
        return None
    return pct


def _compute_maxmemory_cap_bytes(total_system_memory, pct):
    """Return the host-wide Redis memory budget: pct% of total_system_memory.

    The headroom left for the OS is the remaining (100 - pct)%, so it scales
    with the host and the budget grows monotonically with the host memory.
    """
    return int(total_system_memory * pct / 100)


def apply_maxmemory_cap(
    redis_conns, benchmark_config, cli_pct=None, dbconfig_keyname="dbconfig"
):
    """Cap `maxmemory` on every primary to its share of pct% of the host memory.

    No-op (nothing is sent to Redis) unless `--maxmemory-pct` or
    `dbconfig.maxmemory_pct` asks for a cap. Must be called once the topology
    is up and before any data is loaded or init_commands are sent.

    Every topology spun up by redisbench-admin places all of its shards on a
    single DB host (localhost, or the one remote DB server), and only
    primaries are started. The host budget is therefore split evenly across
    `redis_conns`, so N shards together never exceed pct% of the host.

    An existing non-zero maxmemory that is already at or below a shard's
    share is kept: the cap only ever lowers the limit. Failures to read or
    set the config on a shard are logged and that shard is left untouched.

    Returns the list of per-shard maxmemory values in effect after the call
    (None for a shard that was left untouched), or None when no cap applies.
    """
    pct = resolve_maxmemory_pct(cli_pct, benchmark_config, dbconfig_keyname)
    if pct is None:
        return None
    shards_on_host = len(redis_conns)
    result = []
    for shard_n, conn in enumerate(redis_conns):
        prefix = "maxmemory cap (shard #{} of {})".format(shard_n + 1, shards_on_host)
        value = None
        try:
            memory_info = conn.info("memory")
            total = int(memory_info.get("total_system_memory", 0))
            if total <= 0:
                logging.warning(
                    "{}: INFO memory has no total_system_memory. Skipping.".format(
                        prefix
                    )
                )
                result.append(value)
                continue
            host_budget = _compute_maxmemory_cap_bytes(total, pct)
            target = host_budget // shards_on_host
            if target <= 0:
                # CONFIG SET maxmemory 0 would mean "unlimited"
                logging.warning(
                    "{}: computed limit is {} bytes. Skipping.".format(prefix, target)
                )
                result.append(value)
                continue
            details = (
                "{}% of total_system_memory={} is {} bytes ( 4GiB OS reserve "
                "applied: {} ), split across {} shard(s) on the host".format(
                    pct,
                    total,
                    host_budget,
                    host_budget < int(total * pct / 100),
                    shards_on_host,
                )
            )
            existing = int(conn.config_get("maxmemory").get("maxmemory", 0))
            if 0 < existing <= target:
                logging.info(
                    "{}: keeping existing maxmemory={} as it is not above {} ({})".format(
                        prefix, existing, target, details
                    )
                )
                value = existing
            else:
                conn.config_set("maxmemory", target)
                logging.info(
                    "{}: lowered maxmemory from {} to {} ({})".format(
                        prefix,
                        existing if existing > 0 else "0 (unlimited)",
                        target,
                        details,
                    )
                )
                value = target
            used_memory = int(memory_info.get("used_memory", 0))
            if used_memory > value:
                logging.warning(
                    "{}: used_memory={} is already above maxmemory={}. Writes "
                    "will be rejected or keys evicted, as per maxmemory-policy.".format(
                        prefix, used_memory, value
                    )
                )
        except Exception as e:
            logging.warning("{}: failed to apply ({}). Skipping.".format(prefix, e))
        result.append(value)
    return result


def _execute_dbconfig_commands(
    benchmark_config,
    r,
    command_key,
    log_label,
    broadcast_ft_create,
    dbconfig_keyname="dbconfig",
):
    """Execute a list of Redis commands declared under dbconfig.<command_key>.

    Supports both dict-format (`dbconfig: {<command_key>: [...]}`) and the
    legacy list-format (`dbconfig: [- <command_key>: [...]]`). Each command
    may be a list (`["SET", "k", "v"]`) or a quoted-string form
    (`'"SET" "k" "v"'`).

    Returns the count of commands successfully sent. ConnectionError on a
    given command is logged and the loop continues.

    Parameters
    ----------
    command_key : str
        The dbconfig sub-key to read commands from ("init_commands" or
        "post_commands").
    log_label : str
        Human-readable label used in INFO log lines (e.g. "init command").
    broadcast_ft_create : bool
        If True, FT.CREATE is sent to all nodes via target_nodes="all" so it
        works on OSS Cluster. Init-commands set this; post-commands do not
        (preserved for backward compatibility).
    """
    cmds = None
    res = 0
    if dbconfig_keyname in benchmark_config:
        dbconfig = benchmark_config[dbconfig_keyname]
        # Handle both dict and list formats
        if isinstance(dbconfig, dict):
            if command_key in dbconfig:
                cmds = dbconfig[command_key]
        elif isinstance(dbconfig, list):
            for k in dbconfig:
                if isinstance(k, dict) and command_key in k:
                    cmds = k[command_key]
    if cmds is None:
        return res

    for cmd in cmds:
        is_array = False
        if type(cmd) == list:
            is_array = True
        if '"' in cmd:
            cols = []
            for lines in csv.reader(
                cmd,
                quotechar='"',
                delimiter=" ",
                quoting=csv.QUOTE_ALL,
                skipinitialspace=True,
            ):
                if lines[0] != " " and len(lines[0]) > 0:
                    cols.append(lines[0])
            cmd = cols
            is_array = True
        try:
            logging.info("Sending {}: {}".format(log_label, cmd))
            stdout = ""
            verb = cmd[0] if is_array else cmd
            if broadcast_ft_create and "FT.CREATE" in verb:
                logging.info("Detected FT.CREATE to all nodes on OSS Cluster")
                try:
                    if is_array:
                        stdout = r.execute_command(*cmd, target_nodes="all")
                    else:
                        stdout = r.execute_command(cmd, target_nodes="all")
                except redis.exceptions.ResponseError:
                    pass
            else:
                if is_array:
                    stdout = r.execute_command(*cmd)
                else:
                    stdout = r.execute_command(cmd)
            res = res + 1
            logging.info("Command reply: {}".format(stdout))
        except redis.connection.ConnectionError as e:
            logging.error(
                "Error establishing connection to Redis. Message: {}".format(
                    e.__str__()
                )
            )

    return res


def execute_init_commands(benchmark_config, r, dbconfig_keyname="dbconfig"):
    return _execute_dbconfig_commands(
        benchmark_config,
        r,
        command_key="init_commands",
        log_label="init command",
        broadcast_ft_create=True,
        dbconfig_keyname=dbconfig_keyname,
    )


def execute_post_commands(benchmark_config, r, dbconfig_keyname="dbconfig"):
    return _execute_dbconfig_commands(
        benchmark_config,
        r,
        command_key="post_commands",
        log_label="post command",
        broadcast_ft_create=False,
        dbconfig_keyname=dbconfig_keyname,
    )


def extract_test_feasible_setups(
    benchmark_config, param, default_specs, backwards_compatible=True
):
    feasible_setups_map = {}
    requested_setups = []
    if param in benchmark_config and default_specs is not None:
        requested_setups = benchmark_config[param] or []
        # fmt: off
        #  spec:
        #   setups:
        #   - name: oss-standalone
        #     type: oss-standalone
        #     redis_topology:
        #       primaries: 1
        #       replicas: 1
        #       placement: "sparse"
        #     resources:
        #       requests:
        #         cpus: "2"
        #         memory: "10g"
        #   - name: oss-standalone-threads-6
        #     type: oss-standalone
        #     redis_topology:
        #       primaries: 1
        #       replicas: 1
        #       placement: "sparse"
        #     resources:
        #       requests:
        #         cpus: "2"
        #         memory: "10g"
        #     dbconfig:
        #       module-configuration-parameters:
        #         redisearch:
        #           WORKERS: 6
        #           MIN_OPERATION_WORKERS: 6
        #         module-oss:
        #           WORKERS: 6
        #           MIN_OPERATION_WORKERS: 6
        # fmt: on
        default_setups = default_specs.get("setups") or []
        for setup_name in requested_setups:
            for setup in default_setups:
                if setup_name == setup.get("name"):
                    feasible_setups_map[setup_name] = setup
            if setup_name not in feasible_setups_map:
                # only known setups go into the map: an empty entry would
                # crash later on (KeyError: 'type') when the test is run
                logging.error(
                    f"Skipping unknown setup '{setup_name}' for test "
                    f"'{benchmark_config.get('name')}': it is not defined in "
                    f"the defaults file. Available setups: "
                    f"{get_default_setup_names(default_specs)}"
                )
    # the backwards compatible setup is only for tests that do not name any
    # setup; a test whose setups are all unknown must not silently run on it
    if (
        len(feasible_setups_map.keys()) == 0
        and len(requested_setups) == 0
        and backwards_compatible
    ):
        setup_name = "oss-standalone"
        setup_type = "oss-standalone"
        OVERRIDE_SETUP_TYPE = os.getenv("OVERRIDE_SETUP_TYPE", None)
        if OVERRIDE_SETUP_TYPE is not None:
            logging.info(
                f"Overriding SETUP_TYPE with {OVERRIDE_SETUP_TYPE} (original value was {setup_type})"
            )
            setup_type = OVERRIDE_SETUP_TYPE
        OVERRIDE_SETUP_NAME = os.getenv("OVERRIDE_SETUP_NAME", None)
        if OVERRIDE_SETUP_NAME is not None:
            logging.info(
                f"Overriding SETUP_NAME with {OVERRIDE_SETUP_NAME} (original value was {setup_name})"
            )
            setup_name = OVERRIDE_SETUP_NAME

        feasible_setups_map[setup_name] = {
            "name": setup_name,
            "type": setup_type,
            "redis_topology": {"primaries": 1, "replicas": 0},
            "resources": {"requests": {"cpu": "1000m"}, "limits": {"cpu": "2000m"}},
        }
        logging.info(
            "Using a backwards compatible 'oss-standalone' setup, with settings: {}".format(
                feasible_setups_map[setup_name]
            )
        )
    logging.info(
        f"There a total of {len(feasible_setups_map.keys())} setups. Setups: {feasible_setups_map}"
    )
    return feasible_setups_map


def get_setup_type_and_primaries_count(setup_settings):
    setup_type = setup_settings["type"]
    setup_name = setup_settings["name"]
    shard_count = setup_settings["redis_topology"]["primaries"]
    OVERRIDE_SETUP_TYPE = os.getenv("OVERRIDE_SETUP_TYPE", None)
    if OVERRIDE_SETUP_TYPE is not None:
        logging.info(
            f"Overriding SETUP_TYPE with {OVERRIDE_SETUP_TYPE} (original value was {setup_type})"
        )
        setup_type = OVERRIDE_SETUP_TYPE
    OVERRIDE_SETUP_NAME = os.getenv("OVERRIDE_SETUP_NAME", None)
    if OVERRIDE_SETUP_NAME is not None:
        logging.info(
            f"Overriding SETUP_NAME with {OVERRIDE_SETUP_NAME} (original value was {setup_name})"
        )
        setup_name = OVERRIDE_SETUP_NAME
    return setup_name, setup_type, shard_count


def merge_default_and_config_metrics(
    benchmark_config, default_metrics, exporter_timemetric_path
):
    if default_metrics is None:
        default_metrics = []
    metrics = default_metrics
    if benchmark_config is not None:
        if "exporter" in benchmark_config:
            extra_metrics = parse_exporter_metrics_definition(
                benchmark_config["exporter"]
            )
            metrics.extend(extra_metrics)
            extra_timemetric_path = parse_exporter_timemetric_definition(
                benchmark_config["exporter"]
            )
            if extra_timemetric_path is not None:
                exporter_timemetric_path = extra_timemetric_path
    return exporter_timemetric_path, metrics


def run_redis_pre_steps(benchmark_config, r, required_modules):
    """Run the pre-benchmark db steps and return (artifact_version, measurements).

    `measurements` holds the server side timings collected here -- currently the
    secondary index build time -- which the callers merge into the benchmark
    results dict so that the `exporter` yaml section can reference them.
    """
    # In case we have modules we use it's artifact version
    # otherwise we use redis version as artifact version
    version = "N/A"
    measurements = {}
    # run initialization commands before benchmark starts
    logging.info("Running initialization commands before benchmark starts.")
    execute_init_commands_start_time = datetime.datetime.now()
    execute_init_commands(benchmark_config, r)
    # a FT.CREATE among the init commands has already kicked off its background
    # scan by the time they return, so the index build clock starts here. Anything
    # after this point -- the asm commands, the info modules round trip -- runs
    # while the scan does, and would otherwise be silently left out of it
    indexing_start_time = time.time()
    execute_asm_commands(benchmark_config, r)
    execute_init_commands_duration_seconds = (
        datetime.datetime.now() - execute_init_commands_start_time
    ).seconds
    logging.info(
        "Running initialization commands took {} secs.".format(
            execute_init_commands_duration_seconds
        )
    )
    stdout = r.execute_command("info modules")
    (
        module_names,
        artifact_versions,
    ) = extract_module_semver_from_info_modules_cmd(stdout)
    if OVERRIDE_MODULES is not None:
        module_names = OVERRIDE_MODULES.split(",")
    if "search" in module_names:
        logging.info(
            "Detected redisearch module. Ensuring all indices are indexed prior benchmark"
        )
        measurements = search_specific_init(
            r, module_names, indexing_start_time, benchmark_config
        )
    if required_modules is not None and len(required_modules) > 0:
        check_required_modules(module_names, required_modules)

        version = artifact_versions[0]
    else:
        version = r.info("server")["redis_version"]

    return version, measurements


def run_redis_post_steps(benchmark_config, r):
    logging.info("Running post commands after benchmark completes.")
    execute_post_commands_start_time = datetime.datetime.now()
    execute_post_commands(benchmark_config, r)
    execute_post_commands_duration_seconds = (
        datetime.datetime.now() - execute_post_commands_start_time
    ).seconds
    logging.info(
        "Running post commands took {} secs.".format(
            execute_post_commands_duration_seconds
        )
    )


def search_specific_init(r, module_names, start_time=None, benchmark_config=None):
    """Block until every secondary index finished indexing, and time the wait.

    The wait itself is not new: the runners have always blocked here so that the
    client phase never starts against a half built index. What is new is that we
    return how long it took, which is the background indexing wall clock time
    whenever the index was created over an already loaded keyspace -- the
    dbconfig preload tool and the rdb dataset both run before the init_commands
    that create it.

    `start_time` is when the work being timed began, normally the moment the
    dbconfig init commands returned. Defaults to now, which undercounts by
    however long the caller took to get here.

    `benchmark_config` is consulted for a `dbconfig.indexing_poll_interval_secs`
    override of the FT.INFO poll interval; see search_indexing_poll_interval_secs.

    Returns a measurements dict, empty unless at least one index was actually
    caught mid scan. Benchmarks that create the index before the documents exist
    ( RediSearch registers no scan when the keyspace is empty ) get no datapoint
    rather than a misleading 0.
    """
    measurements = {}
    if "search" not in module_names:
        return measurements
    if start_time is None:
        start_time = time.time()
    poll_interval_secs = search_indexing_poll_interval_secs(benchmark_config)
    logging.info(
        "Given redisearch was detected, checking for any index that is still indexing."
    )
    pending_indices = [
        decode_if_bytes(index_name) for index_name in r.execute_command("ft._list")
    ]
    logging.info("Detected {} indices.".format(len(pending_indices)))
    caught_indexing = False
    last_seen = {}
    while len(pending_indices) > 0:
        still_pending = []
        for fts_indexname in pending_indices:
            ft_info = flat_reply_to_dict(
                r.execute_command("ft.info {}".format(fts_indexname))
            )
            # default to None, not 0: an absent field must not read as "done".
            # reply_field_is_zero(None) is False, so a reply without `indexing`
            # keeps the index pending and surfaces at the timeout, rather than
            # silently skipping the barrier the client phase relies on
            is_indexing = decode_if_bytes(ft_info.get("indexing", None))
            percent_indexed = decode_if_bytes(ft_info.get("percent_indexed", "n/a"))
            logging.info(
                "index={} indexing={} ; percent_indexed={}.".format(
                    fts_indexname, is_indexing, percent_indexed
                )
            )
            last_seen[fts_indexname] = is_indexing
            if not reply_field_is_zero(is_indexing):
                caught_indexing = True
                still_pending.append(fts_indexname)
        pending_indices = still_pending
        # only sleep while there is still work left, so the measured duration is
        # not inflated by a trailing poll interval
        if len(pending_indices) > 0:
            elapsed_secs = time.time() - start_time
            if elapsed_secs > SEARCH_INDEXING_TIMEOUT_SECS:
                raise Exception(
                    "Gave up after {:.0f} secs waiting for the secondary indices {}"
                    " to be built. Last observed indexing={}. Raise"
                    " SEARCH_INDEXING_TIMEOUT_SECS if the build legitimately takes"
                    " this long.".format(
                        elapsed_secs,
                        pending_indices,
                        {k: last_seen[k] for k in pending_indices},
                    )
                )
            logging.info(
                "There are still {} indices indexing. {}".format(
                    len(pending_indices), pending_indices
                )
            )
            time.sleep(poll_interval_secs)
    duration_secs = time.time() - start_time
    if caught_indexing:
        measurements = {
            "index_time_secs": duration_secs,
            "index_time_ms": duration_secs * 1000.0,
        }
        logging.info(
            "Loaded all secondary indices. Background indexing took {:.3f} secs.".format(
                duration_secs
            )
        )
    else:
        logging.info(
            "Loaded all secondary indices. No index was being built in the"
            " background, so no index_time is recorded."
        )
    return measurements


def decode_if_bytes(value):
    return value.decode() if type(value) == bytes else value


def reply_field_is_zero(value):
    """True when a reply field means zero, whatever type it arrives as.

    `indexing` can reach us as an int, a float ( "0.000000" ), a byte string or,
    on RESP3, a bool, and every one of those has to end the wait. Anything that
    does not parse as a number is deliberately NOT treated as zero: mistaking an
    unreadable value for "done" would record a bogus fast measurement, while
    treating it as pending merely delays until the timeout, which reports loudly.
    """
    value = decode_if_bytes(value)
    try:
        return float(value) == 0.0
    except (TypeError, ValueError):
        return str(value).strip().lower() in ["false", "no"]


def flat_reply_to_dict(reply):
    """Convert a flat key/value array reply (FT.INFO, ...) into a dict.

    Keys are decoded so that field lookups match independently of the client's
    decode_responses setting. RESP3 map replies are already dicts and only need
    their keys decoded.
    """
    if type(reply) == dict:
        return {decode_if_bytes(k): v for k, v in reply.items()}
    reply_dict = {}
    for pos in range(0, len(reply) - 1, 2):
        reply_dict[decode_if_bytes(reply[pos])] = reply[pos + 1]
    return reply_dict


def dso_check(dso, local_module_file):
    if dso is None:
        logging.warning("No dso specified for perf analysis {}".format(dso))
        if local_module_file is not None:
            if type(local_module_file) == str:
                dso = local_module_file
                logging.warning(
                    "Using provided module = {} to specify dso".format(
                        local_module_file
                    )
                )
            if type(local_module_file) == list:
                dso = local_module_file[0]
                logging.warning(
                    "Using first module = {} to specify dso".format(
                        local_module_file[0]
                    )
                )
    return dso


def dbconfig_keyspacelen_check(
    benchmark_config, redis_conns, ignore_keyspace_errors=False, timeout=60
):
    start_time = time.time()
    (
        requires_keyspacelen_check,
        keyspacelen,
        keyspacelen_min,
    ) = check_dbconfig_keyspacelen_requirement(benchmark_config)

    if not requires_keyspacelen_check:
        return True

    # Build requirement description for logging
    if keyspacelen is not None:
        requirement_desc = f"exactly {keyspacelen}"
    else:
        requirement_desc = f"at least {keyspacelen_min}"

    attempt = 0
    while time.time() - start_time < timeout:
        logging.info(
            f"Ensuring keyspace length requirement ({requirement_desc}) is met. attempt #{attempt + 1}"
        )
        total_keys = 0
        for shard_conn in redis_conns:
            keyspace_dict = shard_conn.info("keyspace")
            for _, dbdict in keyspace_dict.items():
                total_keys += dbdict.get("keys", 0)

        # Check exact match if keyspacelen is specified
        if keyspacelen is not None and total_keys == keyspacelen:
            logging.info(
                f"🟢 Keyspace check PASSED: expected={keyspacelen}, got={total_keys}"
            )
            return True

        # Check minimum if keyspacelen_min is specified
        if keyspacelen_min is not None and total_keys >= keyspacelen_min:
            logging.info(
                f"🟢 Keyspace check PASSED: expected>={keyspacelen_min}, got={total_keys}"
            )
            return True

        # Build mismatch message
        if keyspacelen is not None:
            mismatch_msg = f"Keyspace length mismatch ({total_keys} != {keyspacelen})"
        else:
            mismatch_msg = (
                f"Keyspace length below minimum ({total_keys} < {keyspacelen_min})"
            )

        logging.warning(
            "{}. Retrying in {} seconds...".format(mismatch_msg, 2**attempt)
        )
        time.sleep(2**attempt)  # Exponential backoff
        attempt += 1

    # Build error message
    if keyspacelen is not None:
        error_msg = f"The total number of keys in setup does not match the expected spec: {keyspacelen} != {total_keys}. Aborting after {attempt + 1} tries..."
    else:
        error_msg = f"The total number of keys in setup is below the minimum: {total_keys} < {keyspacelen_min}. Aborting after {attempt + 1} tries..."

    logging.error(
        f"🔴 Keyspace check FAILED: expected {requirement_desc}, got={total_keys} (after {attempt + 1} tries)"
    )

    if not ignore_keyspace_errors:
        raise Exception(error_msg)

    return False


def common_properties_log(
    tf_bin_path,
    tf_github_actor,
    tf_github_branch,
    tf_github_org,
    tf_github_repo,
    tf_github_sha,
    tf_setup_name_sufix,
    tf_triggering_env,
    private_key,
):
    logging.info("Using the following vars on deployment:")
    logging.info("\tPrivate key path: {}".format(private_key))
    logging.info("\tterraform bin path: {}".format(tf_bin_path))
    logging.info("\tgithub_actor: {}".format(tf_github_actor))
    logging.info("\tgithub_org: {}".format(tf_github_org))
    logging.info("\tgithub_repo: {}".format(tf_github_repo))
    logging.info("\tgithub_branch: {}".format(tf_github_branch))
    logging.info("\tgithub_sha: {}".format(tf_github_sha))
    logging.info("\ttriggering env: {}".format(tf_triggering_env))
    logging.info("\tsetup_name sufix: {}".format(tf_setup_name_sufix))


def print_results_table_stdout(
    benchmark_config,
    default_metrics,
    results_dict,
    setup_name,
    setup_type,
    test_name,
    cpu_usage=None,
    kv_overall={},
    metric_names=[],
):
    # check which metrics to extract
    (
        _,
        metrics,
    ) = merge_default_and_config_metrics(
        benchmark_config,
        default_metrics,
        None,
    )
    table_name = "Results for {} test-case on {} topology (type={})".format(
        test_name, setup_name, setup_type
    )
    results_matrix_headers = [
        "Metric JSON Path",
        "Metric Value",
    ]
    results_matrix = extract_results_table(metrics, results_dict)
    if cpu_usage:
        for metric_name, display_name, _ in CPU_USAGE_SUMMARY_METRICS:
            if metric_name in cpu_usage:
                results_matrix.append([display_name, "", "", cpu_usage[metric_name]])
    for metric_name in metric_names:
        if metric_name in kv_overall:
            metric_value = kv_overall[metric_name]
            results_matrix.append([f"Total shards {metric_name}", "", "", metric_value])

    results_matrix = [[x[0], "{:.3f}".format(x[3])] for x in results_matrix]
    writer = MarkdownTableWriter(
        table_name=table_name,
        headers=results_matrix_headers,
        value_matrix=results_matrix,
    )
    writer.write_table()
