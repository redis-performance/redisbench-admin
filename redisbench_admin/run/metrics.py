#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import logging
import datetime as dt
import re
import redis
from jsonpath_ng import parse

CPU_USAGE_SUMMARY_METRICS = (
    ("total_shards_used_cpu_pct", "Total shards CPU usage %", "sum"),
    ("shards_count", "Shard count", "count"),
    ("shards_cpu_usage_min_pct", "Minimum shard CPU usage %", "min"),
    ("shards_cpu_usage_max_pct", "Maximum shard CPU usage %", "max"),
    ("shards_cpu_usage_avg_pct", "Average shard CPU usage %", "mean"),
    ("shards_cpu_usage_median_pct", "Median shard CPU usage %", "median"),
)
CPU_USAGE_SUMMARY_METRIC_NAMES = tuple(
    metric_name for metric_name, _, _ in CPU_USAGE_SUMMARY_METRICS
)


def extract_results_table(
    metrics,
    results_dict,
):
    results_matrix = []
    cleaned_metrics = []
    already_present_metrics = []
    # insert first the dict metrics
    for jsonpath in metrics:
        if type(jsonpath) == dict:
            cleaned_metrics.append(jsonpath)
            metric_jsonpath = list(jsonpath.keys())[0]
            already_present_metrics.append(metric_jsonpath)
    for jsonpath in metrics:
        if type(jsonpath) == str:
            if jsonpath not in already_present_metrics:
                already_present_metrics.append(jsonpath)
                cleaned_metrics.append(jsonpath)

    for jsonpath in cleaned_metrics:
        test_case_targets_dict = {}
        metric_jsonpath = jsonpath
        find_res = None
        try:
            if type(jsonpath) == str:
                jsonpath_expr = parse(jsonpath)
            if type(jsonpath) == dict:
                metric_jsonpath = list(jsonpath.keys())[0]
                test_case_targets_dict = jsonpath[metric_jsonpath]
                jsonpath_expr = parse(metric_jsonpath)
            find_res = jsonpath_expr.find(results_dict)
        except Exception:
            pass
        finally:
            if find_res is not None:
                use_metric_context_path = False
                if len(find_res) > 1:
                    use_metric_context_path = True
                for metric in find_res:
                    metric_name = str(metric.path)
                    if metric.value is None:
                        logging.warning(
                            "Skipping metric {} (path: {}) because its value is None".format(
                                metric_jsonpath, metric_name
                            )
                        )
                        continue
                    try:
                        metric_value = float(metric.value)
                    except (TypeError, ValueError):
                        logging.warning(
                            "Skipping metric {} (path: {}) because its value {!r} is not numeric".format(
                                metric_jsonpath, metric_name, metric.value
                            )
                        )
                        continue
                    metric_context_path = str(metric.context.path)
                    if metric_jsonpath[0] == "$":
                        metric_jsonpath = metric_jsonpath[1:]
                    if metric_jsonpath[0] == ".":
                        metric_jsonpath = metric_jsonpath[1:]

                    # retro-compatible naming
                    if use_metric_context_path is False:
                        metric_name = metric_jsonpath

                    metric_name = metric_name.replace("'", "")
                    metric_name = metric_name.replace('"', "")
                    metric_name = metric_name.replace("(", "")
                    metric_name = metric_name.replace(")", "")
                    metric_name = metric_name.replace(" ", "_")

                    results_matrix.append(
                        [
                            metric_jsonpath,
                            metric_context_path,
                            metric_name,
                            metric_value,
                            test_case_targets_dict,
                            use_metric_context_path,
                        ]
                    )

            else:
                logging.warning(
                    "Unable to find metric path {} in result dict".format(jsonpath)
                )
    return results_matrix


def collect_redis_metrics(
    redis_conns,
    sections=["memory", "cpu", "commandstats", "latencystats"],
    section_filter=None,
    ignore_shard_errors=False,
):
    """Read the INFO sections of every connection and sum them across shards.

    With `ignore_shard_errors` any error while reading a section from a shard is
    logged and that section is left out for that shard, instead of only the
    ConnectionError, so the other shards still report.
    """
    start_time = dt.datetime.utcnow()
    start_time_ms = int((start_time - dt.datetime(1970, 1, 1)).total_seconds() * 1000)
    res = []
    overall = {}
    multi_shard = False
    if len(redis_conns) > 1:
        multi_shard = True
    for conn_n, conn in enumerate(redis_conns):
        conn_res = {}
        for section in sections:
            try:
                info = conn.info(section)
                conn_res[section] = info
                if section not in overall:
                    overall[section] = {}
                for k, v in info.items():
                    collect = True
                    if section_filter is not None:
                        if section in section_filter:
                            if k not in section_filter[section]:
                                collect = False
                    if collect and (type(v) is float or type(v) is int):
                        if k not in overall[section]:
                            overall[section][k] = 0
                        overall[section][k] += v
                    if collect and type(v) is dict:
                        for inner_k, inner_v in v.items():
                            if type(inner_v) is float or type(inner_v) is int:
                                final_str_k = "{}_{}".format(k, inner_k)
                                if multi_shard:
                                    final_str_k += "_shard_{}".format(conn_n + 1)
                                if final_str_k not in overall[section]:
                                    overall[section][final_str_k] = inner_v
            except redis.exceptions.ConnectionError as e:
                logging.warning(
                    f"Unable to collect section {section} from redis. error: {e.__str__}"
                )
            except Exception as e:
                if not ignore_shard_errors:
                    raise
                logging.warning(
                    f"Unable to collect section {section} from shard {conn_n + 1}. error: {e}"
                )

        res.append(conn_res)

    kv_overall = {}
    for sec, kv_detail in overall.items():
        for k, metric_value in kv_detail.items():
            metric_name = "{}_{}".format(sec, k)
            kv_overall[metric_name] = metric_value

    return start_time_ms, res, kv_overall


# Prefixes collect_redis_metrics produces for the per-command INFO sections:
# "<section>_<info field>_<inner key>[_shard_<n>]", e.g.
# "commandstats_cmdstat_get_calls" or "latencystats_latency_percentiles_usec_get_p50".
COMMANDSTATS_METRIC_PREFIX = "commandstats_cmdstat_"
LATENCYSTATS_METRIC_PREFIX = "latencystats_latency_percentiles_usec_"

# Inner keys Redis emits per cmdstat_<command> entry, longest first so that
# "usec_per_call" is matched before "usec". latencystats emits percentile keys
# ("p50", "p99", "p99.9", ...) instead, matched by _PERCENTILE_METRIC_RE since the
# percentile set is configurable (latency-tracking-info-percentiles).
COMMANDSTATS_METRIC_SUFFIXES = (
    "usec_per_call",
    "rejected_calls",
    "failed_calls",
    "calls",
    "usec",
)
_PERCENTILE_METRIC_RE = re.compile(r"^p\d+(?:\.\d+)?$")

# Labels derived from a commandstats/latencystats metric name. "metric" is not here:
# the caller sets it for every metric, so it is never stale.
COMMAND_METRIC_DERIVED_LABELS = (
    "command",
    "command_and_metric",
    "command_and_metric_and_setup",
    "command_and_setup",
    "shard",
    "metric_and_shard",
    "command_and_metric_and_version",
    "command_and_metric_and_setup_and_version",
    "command_and_metric_and_branch",
    "command_and_metric_and_setup_and_branch",
)


def parse_command_metric_name(metric_name, prefix):
    """Split "<prefix><command>_<metric>[_shard_<n>]" into its parts.

    Returns (command, metric, shard, metric_and_shard), or None when the name does
    not start with `prefix` or cannot be split. Never raises.

    The command is separated from the metric on the known metric vocabulary,
    matched from the right, not on the first "_": command names may contain "_"
    themselves (SORT_RO, EVAL_RO, EVALSHA_RO, FCALL_RO, BITFIELD_RO, GEORADIUS_RO,
    GEORADIUSBYMEMBER_RO, module commands such as FT._LIST, and any "#" or ":"
    Redis rewrites to "_" when emitting these stats).
    """
    # startswith, not `in`: the slice below is only correct with the prefix at offset 0
    if not metric_name.startswith(prefix):
        return None
    remainder = metric_name[len(prefix) :]
    if not remainder:
        return None

    # collect_redis_metrics appends "_shard_<conn_n + 1>" last, so the shard is
    # always the trailing component and always numeric. Requiring digits keeps a
    # command or metric that merely contains "_shard_" from being mistaken for one.
    command_and_metric = remainder
    shard = "1"
    head, sep, tail = remainder.rpartition("_shard_")
    if sep and head and tail.isdigit():
        command_and_metric, shard = head, tail

    command = metric = ""
    for candidate in COMMANDSTATS_METRIC_SUFFIXES:
        if command_and_metric.endswith("_" + candidate):
            command = command_and_metric[: -(len(candidate) + 1)]
            metric = candidate
            break
    else:
        head, sep, tail = command_and_metric.rpartition("_")
        if sep and _PERCENTILE_METRIC_RE.match(tail):
            command, metric = head, tail
    if not command:
        # Unknown metric: fall back to the historical split on the first "_" after
        # the leading character, so a command starting with "_" (e.g. _FT.SEARCH)
        # keeps it.
        head, sep, tail = command_and_metric[1:].partition("_")
        if not sep or not tail:
            return None
        command = command_and_metric[0] + head
        metric = tail

    metric_and_shard = metric if shard == "1" else "{}_shard_{}".format(metric, shard)
    return command, metric, shard, metric_and_shard


def commandstats_latencystats_process_name(
    metric_name, prefix, setup_name, variant_labels_dict
):
    """Derive the per-command labels of `metric_name` into `variant_labels_dict`.

    Does nothing when `metric_name` does not start with `prefix`. When it does but
    cannot be parsed, the derived labels are removed instead, so the metric is not
    exported under the labels of a previous metric sharing the same dict.
    """
    if not metric_name.startswith(prefix):
        return
    parsed = parse_command_metric_name(metric_name, prefix)
    if parsed is None:
        for label in COMMAND_METRIC_DERIVED_LABELS:
            variant_labels_dict.pop(label, None)
        return
    command, metric, shard, metric_and_shard = parsed
    variant_labels_dict["metric"] = metric
    variant_labels_dict["command"] = command
    variant_labels_dict["command_and_metric"] = "{} - {}".format(command, metric)
    variant_labels_dict["command_and_metric_and_setup"] = "{} - {} - {}".format(
        command, metric, setup_name
    )
    variant_labels_dict["command_and_setup"] = "{} - {}".format(command, setup_name)
    variant_labels_dict["shard"] = shard
    variant_labels_dict["metric_and_shard"] = metric_and_shard

    version = variant_labels_dict.get("version")
    branch = variant_labels_dict.get("branch")
    if version is not None:
        variant_labels_dict["command_and_metric_and_version"] = "{} - {} - {}".format(
            command, metric, version
        )
        variant_labels_dict["command_and_metric_and_setup_and_version"] = (
            "{} - {} - {} - {}".format(command, metric, setup_name, version)
        )
    if branch is not None:
        variant_labels_dict["command_and_metric_and_branch"] = "{} - {} - {}".format(
            command, metric, branch
        )
        variant_labels_dict["command_and_metric_and_setup_and_branch"] = (
            "{} - {} - {} - {}".format(command, metric, setup_name, branch)
        )


def set_server_side_metric_labels(metric_name, setup_name, variant_labels_dict):
    """Set the labels of one server-side metric on a dict reused across metrics.

    The export loops bind one `variant_labels_dict` per variant and reuse it for
    every metric, so the labels a previous commandstats/latencystats metric derived
    are dropped first; otherwise e.g. a memory metric following it would be
    exported tagged with that command.
    """
    for label in COMMAND_METRIC_DERIVED_LABELS:
        variant_labels_dict.pop(label, None)
    variant_labels_dict["metric"] = metric_name
    for prefix in (COMMANDSTATS_METRIC_PREFIX, LATENCYSTATS_METRIC_PREFIX):
        commandstats_latencystats_process_name(
            metric_name, prefix, setup_name, variant_labels_dict
        )


def from_info_to_overall_shard_cpu(benchmark_cpu_stats):
    """Summarize Redis process CPU usage over time and across shards.

    Consecutive INFO samples provide one CPU utilization interval. Each shard is
    represented by its p75 utilization over time. The summary preserves the
    established sum and describes the distribution of those per-shard values
    with their minimum, maximum, average, and median.

    Returns an empty summary when no shard has at least two samples. This keeps
    short runs from reporting a misleading zero.
    """
    import numpy as np

    res = {}
    for shard_n, cpu_stats_arr in benchmark_cpu_stats.items():
        avg_cpu_pct = None
        shard_cpu_intervals = []
        # Two cumulative CPU samples are required to calculate one interval.
        if len(cpu_stats_arr) >= 2:
            for start_pos in range(0, len(cpu_stats_arr) - 1):
                avg_cpu_pct = get_avg_cpu_pct(
                    avg_cpu_pct, cpu_stats_arr[start_pos], cpu_stats_arr[start_pos + 1]
                )
                if avg_cpu_pct is not None:
                    shard_cpu_intervals.append(avg_cpu_pct)
            if len(shard_cpu_intervals) > 0:
                avg_cpu_pct = np.percentile(shard_cpu_intervals, 75)

        res[shard_n] = avg_cpu_pct

    shard_cpu_values = [value for value in res.values() if value is not None]
    summary = {}
    if shard_cpu_values:
        aggregations = {
            "sum": np.sum,
            "count": len,
            "min": np.min,
            "max": np.max,
            "mean": np.mean,
            "median": np.median,
        }
        summary = {
            metric_name: aggregations[aggregation](shard_cpu_values)
            for metric_name, _, aggregation in CPU_USAGE_SUMMARY_METRICS
        }
    return summary, res


def get_avg_cpu_pct(avg_cpu_pct, stats_start_pos, stats_end_pos):
    avg_cpu_pct = None
    if "server_time_usec" in stats_end_pos and "server_time_usec" in stats_start_pos:
        start_ts_micros = stats_start_pos["server_time_usec"]
        end_ts_micros = stats_end_pos["server_time_usec"]
        start_total_cpu = get_total_cpu(stats_start_pos)
        end_total_cpu = get_total_cpu(stats_end_pos)
        total_secs = (end_ts_micros - start_ts_micros) / 1000000
        total_cpu_usage = end_total_cpu - start_total_cpu
        avg_cpu_pct = 100.0 * (total_cpu_usage / total_secs)
    return avg_cpu_pct


def get_total_cpu(info_data):
    total_cpu = 0.0
    total_cpu = total_cpu + info_data["used_cpu_sys"]
    total_cpu = total_cpu + info_data["used_cpu_user"]
    return total_cpu


def collect_search_and_bigredis_metrics(redis_conns):
    """Collect the 4 atomic search/memory metrics from Redis INFO sections.

    Returns a flat dict with:
      - bigredis_used_ram
      - bigredis_used_disk
      - search_memory_search_used_memory_indexes
      - search_disk_search_disk_usage

    Any section that is unavailable (e.g. no bigredis module) is silently
    skipped; the corresponding keys will simply be absent from the result.
    """

    _, _, bigredis_kv = collect_redis_metrics(
        redis_conns,
        ["bigredis"],
        {"bigredis": ["used_ram", "used_disk"]},
    )
    _, _, search_mem_kv = collect_redis_metrics(
        redis_conns,
        ["search_memory"],
        {"search_memory": ["search_used_memory_indexes"]},
    )
    _, _, search_disk_kv = collect_redis_metrics(
        redis_conns,
        ["search_disk"],
        {"search_disk": ["search_disk_usage"]},
    )

    merged = {}
    merged.update(bigredis_kv)
    merged.update(search_mem_kv)
    merged.update(search_disk_kv)

    return merged


def collect_info_metrics(redis_conns, info_metrics):
    """Read the INFO fields a benchmark definition asks for with `info_metrics`.

    `info_metrics` is a list of {"section": <INFO section>, "fields": [<field>, ...]}
    entries, for example the vector index counters of the RediSearch module:

        info_metrics:
          - section: search_vector_index
            fields: [search_hnsw_direct_main_thread_insertions]

    Numeric scalar values are summed across shards, like the other end of run INFO
    metrics, and returned as {"<section>_<field>": value}. Malformed entries are
    skipped with a warning, a missing section or field is simply absent from the
    result, and an error while reading INFO is logged, so a benchmark never fails
    because of this measurement. When a shard fails, the shards that answered are
    still reported.
    """
    if not info_metrics:
        return {}
    if not isinstance(info_metrics, list):
        logging.warning(
            "Ignoring info_metrics: expected a list of section and fields entries, got {}".format(
                type(info_metrics).__name__
            )
        )
        return {}
    section_filter = {}
    for entry in info_metrics:
        section = entry.get("section") if isinstance(entry, dict) else None
        fields = entry.get("fields") if isinstance(entry, dict) else None
        if (
            not isinstance(section, str)
            or not isinstance(fields, list)
            or not all(isinstance(field, str) for field in fields)
        ):
            logging.warning(
                "Ignoring malformed info_metrics entry (expected a section and a list of fields): {}".format(
                    entry
                )
            )
            continue
        section_filter.setdefault(section, []).extend(fields)
    if not section_filter:
        return {}
    _, _, kv_overall = collect_redis_metrics(
        redis_conns, list(section_filter), section_filter, ignore_shard_errors=True
    )
    return kv_overall


BENCHMARK_RUNNING_GLOBAL = False
BENCHMARK_CPU_STATS_GLOBAL = {}


def reset_cpu_stats():
    """Discard samples from previous benchmarks before starting a new run."""
    BENCHMARK_CPU_STATS_GLOBAL.clear()


def collect_cpu_data(redis_conns=[], delta_secs: float = 5.0, delay_start: float = 1.0):
    import time

    counter = 0
    time.sleep(delay_start)
    while BENCHMARK_RUNNING_GLOBAL:
        for shard_n, redis_conn in enumerate(redis_conns, 1):
            keyname = "{}".format(shard_n)
            if keyname not in BENCHMARK_CPU_STATS_GLOBAL:
                BENCHMARK_CPU_STATS_GLOBAL[keyname] = []
            BENCHMARK_CPU_STATS_GLOBAL[keyname].append(redis_conn.info())
        time.sleep(delta_secs)
        counter += 1
