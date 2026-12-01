#  Apache License Version 2.0
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#

import logging
import os
import pathlib
import re

import yaml
from jsonpath_ng import parse

from redisbench_admin.utils.remote import (
    validate_result_expectations,
    fetch_remote_id_from_config,
)

CONFIG_PARAMS_KEY = "module-configuration-parameters"


def extract_input_file_url_from_config(
    benchmark_config, param_name, config_key="clientconfig"
):
    """
    Extract the input file URL from the benchmark config.
    Handles both v0.4 spec (clientconfig is a dict) and v0.1-0.3 spec (clientconfig is a list).

    Args:
        benchmark_config: The full benchmark configuration
        param_name: The parameter name to look for (e.g., "input" for ftsb, "file" for tsbs/aibench)
        config_key: The config key to look under (default: "clientconfig")

    Returns:
        The file URL if found, None otherwise
    """
    config_entry = benchmark_config[config_key]
    file_link = None

    # Handle v0.4 spec where clientconfig is a dict
    if isinstance(config_entry, dict):
        if "parameters" in config_entry:
            parameters = config_entry["parameters"]
            # v0.4 spec: parameters is a dict
            if isinstance(parameters, dict):
                file_link = parameters.get(param_name)
            # v0.1-0.3 spec: parameters is a list of dicts
            elif isinstance(parameters, list):
                for parameter in parameters:
                    if isinstance(parameter, dict) and param_name in parameter:
                        file_link = parameter[param_name]
                        break

    # Handle v0.1-0.3 spec where clientconfig is a list
    elif isinstance(config_entry, list):
        for entry in config_entry:
            if isinstance(entry, dict) and "parameters" in entry:
                parameters = entry["parameters"]
                # v0.4 spec: parameters is a dict
                if isinstance(parameters, dict):
                    file_link = parameters.get(param_name)
                # v0.1-0.3 spec: parameters is a list of dicts
                elif isinstance(parameters, list):
                    for parameter in parameters:
                        if isinstance(parameter, dict) and param_name in parameter:
                            file_link = parameter[param_name]
                            break
                if file_link is not None:
                    break

    return file_link


def parse_exporter_metrics_definition(
    benchmark_config: dict, configkey: str = "redistimeseries"
):
    metrics = []
    if configkey in benchmark_config:
        if "metrics" in benchmark_config[configkey]:
            for metric_name in benchmark_config[configkey]["metrics"]:
                metrics.append(metric_name)
    return metrics


def parse_exporter_timemetric_definition(
    benchmark_config: dict, configkey: str = "redistimeseries"
):
    metric_path = None
    if "timemetric" in benchmark_config[configkey]:
        metric_path = benchmark_config[configkey]["timemetric"]
    return metric_path


def parse_exporter_timemetric(metric_path: str, results_dict: dict):
    datapoints_timestamp = None
    try:
        jsonpath_expr = parse(metric_path)
        find_res = jsonpath_expr.find(results_dict)
        if len(find_res) > 0:
            datapoints_timestamp = int(find_res[0].value)
    except Exception as e:
        logging.error(
            "Unable to parse time-metric {}. Error: {}".format(metric_path, e.__str__())
        )
        pass
    return datapoints_timestamp


def prepare_benchmark_definitions(args):
    benchmark_definitions = {}
    result = True
    defaults_filename = args.defaults_filename
    files = get_testfiles_to_process(
        args.test_glob,
        args.test,
        defaults_filename,
        args.test_regex,
        args.runner_group_member_id,
        args.runner_group_total_members,
    )

    (
        default_kpis,
        default_remote,
        default_metrics,
        exporter_timemetric_path,
        default_specs,
        clusterconfig,
    ) = get_defaults(defaults_filename)
    # test name -> file that first defined it, to detect duplicated test names
    test_name_files = {}
    duplicated_test_names = set()
    for usecase_filename in files:
        with open(usecase_filename, "r", encoding="utf8") as stream:
            test_result, benchmark_config, test_name = get_final_benchmark_config(
                default_kpis, default_remote, stream, usecase_filename
            )
            result &= test_result
            if not test_result:
                continue
            if test_name in test_name_files:
                previous_filename = test_name_files[test_name]
                if os.path.realpath(previous_filename) == os.path.realpath(
                    usecase_filename
                ):
                    logging.warning(
                        "Benchmark file {} was requested more than once. Using it only once.".format(
                            usecase_filename
                        )
                    )
                    continue
                logging.error(
                    "Test named: {} is defined in more than one file: {} and {}. "
                    "Test names must be unique. Skipping all definitions of this test.".format(
                        test_name, previous_filename, usecase_filename
                    )
                )
                duplicated_test_names.add(test_name)
                result = False
                continue
            test_name_files[test_name] = usecase_filename
            benchmark_definitions[test_name] = benchmark_config
            unknown_setups = get_unknown_test_setups(
                benchmark_config, "setups", default_specs
            )
            if len(unknown_setups) > 0:
                # keep the test so its known setups still run, but flag
                # the run as failed like any other invalid test file
                logging.error(
                    f"Test file {usecase_filename} (test {test_name}) uses "
                    f"setup(s) {unknown_setups} that are not defined in the "
                    f"defaults file {defaults_filename}. Those setups will "
                    f"be skipped. Available setups: "
                    f"{get_default_setup_names(default_specs)}"
                )
                result = False
    # a duplicated name is ambiguous: none of its definitions is run
    for test_name in duplicated_test_names:
        del benchmark_definitions[test_name]
    return (
        result,
        benchmark_definitions,
        default_metrics,
        exporter_timemetric_path,
        default_specs,
        clusterconfig,
    )


def get_default_setup_names(default_specs):
    setup_names = []
    if default_specs is not None:
        for setup in default_specs.get("setups") or []:
            if "name" in setup:
                setup_names.append(setup["name"])
    return setup_names


def get_unknown_test_setups(benchmark_config, param, default_specs):
    # without a defaults spec the setup names are not resolved at all and the
    # backwards compatible oss-standalone setup is used, so none are unknown
    if default_specs is None or param not in benchmark_config:
        return []
    known_setup_names = get_default_setup_names(default_specs)
    unknown_setups = []
    for setup_name in benchmark_config[param] or []:
        if setup_name not in known_setup_names:
            unknown_setups.append(setup_name)
    return unknown_setups


def process_benchmark_definitions_remote_timeouts(benchmark_definitions):
    remote_envs_timeout = {}
    # prepare the timeout for each different remote type
    for test_name, benchmark_config in benchmark_definitions.items():
        if "remote" in benchmark_config:
            remote_id = fetch_remote_id_from_config(benchmark_config["remote"])
            termination_timeout_secs = get_termination_timeout_secs(benchmark_config)
            if remote_id not in remote_envs_timeout:
                remote_envs_timeout[remote_id] = 0
            remote_envs_timeout[remote_id] = (
                remote_envs_timeout[remote_id] + termination_timeout_secs
            )
    return remote_envs_timeout


def get_defaults(defaults_filename):
    default_metrics = []
    exporter_timemetric_path = None
    default_kpis = None
    default_remote = None
    default_specs = None
    cluster_config = None
    if os.path.exists(defaults_filename):
        with open(defaults_filename, "r") as stream:
            logging.info(
                "Loading default specifications from file: {}".format(defaults_filename)
            )
            (
                default_kpis,
                default_remote,
                default_metrics,
                exporter_timemetric_path,
                default_specs,
                cluster_config,
            ) = process_default_yaml_properties_file(
                default_kpis,
                default_remote,
                default_metrics,
                defaults_filename,
                exporter_timemetric_path,
                stream,
            )
    return (
        default_kpis,
        default_remote,
        default_metrics,
        exporter_timemetric_path,
        default_specs,
        cluster_config,
    )


def get_final_benchmark_config(default_kpis, default_remote, stream, usecase_filename):
    result = False
    benchmark_config = None
    test_name = None
    try:
        os.path.dirname(os.path.abspath(usecase_filename))
        benchmark_config = yaml.safe_load(stream)
        kpis_keyname = "kpis"
        if default_kpis is not None:
            merge_default_and_specific_properties_dict_type(
                benchmark_config, default_kpis, kpis_keyname, usecase_filename
            )
        kpis_keyname = "remote"
        if default_remote is not None:
            merge_default_and_specific_properties_dict_type(
                benchmark_config, default_remote, kpis_keyname, usecase_filename
            )
        test_name = benchmark_config["name"]
        result = True
    except Exception as e:
        logging.error(
            "while loading file {} and error was returned: {}".format(
                usecase_filename, e.__str__()
            )
        )
        pass

    return result, benchmark_config, test_name


def merge_default_and_specific_properties_dict_type(
    benchmark_config, default_properties, propertygroup_keyname, usecase_filename
):
    if propertygroup_keyname not in benchmark_config:
        benchmark_config[propertygroup_keyname] = default_properties
        pg_len = 0
        if type(benchmark_config[propertygroup_keyname]) == list:
            pg_len = len(benchmark_config[propertygroup_keyname])
        elif type(benchmark_config[propertygroup_keyname]) == dict:
            pg_len = len(benchmark_config[propertygroup_keyname].keys())
        logging.info(
            "Using exclusively default '{}' properties (total={}) given the file {} had no '{}' property group".format(
                propertygroup_keyname,
                pg_len,
                usecase_filename,
                propertygroup_keyname,
            )
        )
    else:
        # Special handling for remote configs
        if propertygroup_keyname == "remote":
            # For remote, merge by adding missing keys from defaults
            use_case_specific_properties = benchmark_config[propertygroup_keyname]
            existing_keys = set()
            for item in use_case_specific_properties:
                existing_keys.update(item.keys())

            for default_property in default_properties:
                for key in default_property.keys():
                    if key not in existing_keys:
                        use_case_specific_properties.append(default_property)
                        logging.info(
                            "Adding a default '{}' property ({}) given the file {} did not have the specific property".format(
                                propertygroup_keyname,
                                default_property,
                                usecase_filename,
                            )
                        )
                        break
        else:
            # Original logic for kpis and other properties
            usecase_kpi = None
            use_case_specific_properties = benchmark_config[propertygroup_keyname]
            for default_property in default_properties:
                default_rule, default_details = list(default_property.items())[0]
                if isinstance(default_details, dict):
                    default_condition = list(default_details.values())[0]
                else:
                    default_condition = default_details
                comparison_key = "{}{}".format(default_rule, default_condition)
                found = False
                for usecase_kpi in use_case_specific_properties:
                    usecase_rule, usecase_details = list(usecase_kpi.items())[0]
                    usecase_condition = list(usecase_details.values())[0]
                    usecase_comparison_key = "{}{}".format(
                        usecase_rule, usecase_condition
                    )
                    if comparison_key == usecase_comparison_key:
                        found = True
                if found:
                    logging.info(
                        "Skipping to add default '{}' property ({}) given the file {}"
                        " had the same specific property ({})".format(
                            propertygroup_keyname,
                            default_property,
                            usecase_filename,
                            usecase_kpi,
                        )
                    )
                else:
                    use_case_specific_properties.append(default_property)
                    logging.info(
                        "Adding a default '{}' property ({}) given the file {} did not have the specific property".format(
                            propertygroup_keyname, default_property, usecase_filename
                        )
                    )


def extract_redis_dbconfig_parameters(benchmark_config, dbconfig_keyname):

    redis_configuration_parameters = {}
    modules_configuration_parameters_map = {}
    dataset_load_timeout_secs = 120
    dataset_name = None
    dbconfig_present = False
    if dbconfig_keyname in benchmark_config:
        dbconfig_present = True
        if type(benchmark_config[dbconfig_keyname]) == list:
            for k in benchmark_config[dbconfig_keyname]:
                if CONFIG_PARAMS_KEY in k:
                    modules_configuration_parameters_map = k[CONFIG_PARAMS_KEY]
                if "configuration-parameters" in k:
                    cp = k["configuration-parameters"]
                    for item in cp:
                        for k, v in item.items():
                            redis_configuration_parameters[k] = v
                if "dataset_load_timeout_secs" in k:
                    dataset_load_timeout_secs = k["dataset_load_timeout_secs"]
                if "dataset_name" in k:
                    dataset_name = k["dataset_name"]
        if type(benchmark_config[dbconfig_keyname]) == dict:
            if CONFIG_PARAMS_KEY in benchmark_config[dbconfig_keyname]:
                modules_configuration_parameters_map = benchmark_config[
                    dbconfig_keyname
                ][CONFIG_PARAMS_KEY]
            if "configuration-parameters" in benchmark_config[dbconfig_keyname]:
                cp = benchmark_config[dbconfig_keyname]["configuration-parameters"]
                for k, v in cp.items():
                    redis_configuration_parameters[k] = v
            if "dataset_load_timeout_secs" in benchmark_config[dbconfig_keyname]:
                dataset_load_timeout_secs = benchmark_config[dbconfig_keyname][
                    "dataset_load_timeout_secs"
                ]
            if "dataset_name" in benchmark_config[dbconfig_keyname]:
                dataset_name = benchmark_config[dbconfig_keyname]["dataset_name"]

    return (
        dbconfig_present,
        dataset_name,
        redis_configuration_parameters,
        dataset_load_timeout_secs,
        modules_configuration_parameters_map,
    )


def process_default_yaml_properties_file(
    default_kpis,
    default_remote,
    default_metrics,
    defaults_filename,
    exporter_timemetric_path,
    stream,
):
    default_config = yaml.safe_load(stream)
    default_specs = None
    cluster_config = None
    default_metrics, exporter_timemetric_path = extract_exporter_metrics(default_config)
    if "remote" in default_config:
        logging.info(
            "Loading default REMOTE specifications from file: {}".format(
                defaults_filename
            )
        )
        default_remote = default_config["remote"]
    if "kpis" in default_config:
        logging.info(
            "Loading default KPIs specifications from file: {}".format(
                defaults_filename
            )
        )
        default_kpis = default_config["kpis"]
    if "spec" in default_config:
        logging.info(
            "Loading default setup SPECs from file: {}".format(defaults_filename)
        )
        default_specs = default_config["spec"]
    if "clusterconfig" in default_config:
        logging.info(
            "Loading cluster-config default steps from file: {}".format(
                defaults_filename
            )
        )
        cluster_config = default_config["clusterconfig"]
    return (
        default_kpis,
        default_remote,
        default_metrics,
        exporter_timemetric_path,
        default_specs,
        cluster_config,
    )


def extract_exporter_metrics(default_config):
    default_metrics = []
    exporter_timemetric_path = None
    if "exporter" in default_config:
        default_metrics = parse_exporter_metrics_definition(default_config["exporter"])
        if len(default_metrics) > 0:
            logging.info(
                "Found RedisTimeSeries default metrics specification."
                " Will include the following metrics on all benchmarks {}".format(
                    " ".join(default_metrics)
                )
            )
        exporter_timemetric_path = parse_exporter_timemetric_definition(
            default_config["exporter"]
        )
        if exporter_timemetric_path is not None:
            logging.info(
                "Found RedisTimeSeries default time metric specification."
                " Will use the following JSON path to retrieve the test time {}".format(
                    exporter_timemetric_path
                )
            )
    return default_metrics, exporter_timemetric_path


def get_metadata_tags(benchmark_config):
    metadata_tags = {}
    if "metadata" in benchmark_config:
        metadata_tags = benchmark_config["metadata"]
    if "labels" in metadata_tags:
        if type(metadata_tags["labels"]) == dict:
            metadata_tags = metadata_tags["labels"]
    return metadata_tags


def get_metadata_tags_from_file(spec_filename):
    """Read the `metadata` section of a YAML spec file as time-series tags.

    Uses the same rules as get_metadata_tags (a `labels` dict, when present,
    takes the place of the whole section). Returns {} if the file is missing,
    can't be parsed, or has no usable `metadata` mapping.
    """
    if spec_filename is None or not os.path.exists(spec_filename):
        return {}
    try:
        with open(spec_filename, "r") as stream:
            spec = yaml.safe_load(stream)
    except yaml.YAMLError as e:
        logging.error(
            "Unable to parse spec file {} while reading its metadata: {}".format(
                spec_filename, e.__str__()
            )
        )
        return {}
    if not isinstance(spec, dict) or not isinstance(spec.get("metadata"), dict):
        return {}
    metadata_tags = get_metadata_tags(spec)
    return {str(k): str(v) for k, v in metadata_tags.items()}


def get_termination_timeout_secs(benchmark_config):
    timeout_seconds = 600
    if "timeout_seconds" in benchmark_config:
        timeout_seconds = int(benchmark_config["timeout_seconds"])
    return timeout_seconds


def extract_benchmark_type_from_config(
    benchmark_config,
    config_key="clientconfig",
    benchmark_type_key="benchmark_type",
    default_benchmark_type="mixed",
):
    benchmark_config_present = False
    benchmark_type = None
    if config_key in benchmark_config:
        if type(benchmark_config[config_key]) == list:
            for entry in benchmark_config[config_key]:
                if benchmark_type_key in entry:
                    benchmark_type = entry[benchmark_type_key]
                    benchmark_config_present = True
        elif type(benchmark_config[config_key]) == dict:
            if benchmark_type_key in benchmark_config[config_key]:
                benchmark_type = benchmark_config[config_key][benchmark_type_key]
                benchmark_config_present = True
    if benchmark_type is None:
        logging.info(
            "Given the '{}' info was not present on {} we will assume the most inclusive default: '{}'".format(
                benchmark_type_key, config_key, default_benchmark_type
            )
        )
        benchmark_type = default_benchmark_type
    return benchmark_config_present, benchmark_type


def extract_client_dataset_name(
    benchmark_config,
    config_key="clientconfig",
):
    """
    Extract dataset_name from clientconfig.
    This allows benchmarks to specify which dataset they want to use
    without needing a full dbconfig section.

    Args:
        benchmark_config: The benchmark configuration dictionary
        config_key: The key to look for (default: "clientconfig")

    Returns:
        dataset_name: The dataset name if found, None otherwise
    """
    dataset_name = None
    if config_key in benchmark_config:
        if type(benchmark_config[config_key]) == list:
            for entry in benchmark_config[config_key]:
                if isinstance(entry, dict) and "dataset_name" in entry:
                    dataset_name = entry["dataset_name"]
        elif type(benchmark_config[config_key]) == dict:
            if "dataset_name" in benchmark_config[config_key]:
                dataset_name = benchmark_config[config_key]["dataset_name"]
    return dataset_name


def extract_benchmark_tool_settings(benchmark_config, config_key="clientconfig"):
    benchmark_tool = None
    benchmark_tool_source = None
    benchmark_tool_source_inner_path = None
    benchmark_min_tool_version = None
    benchmark_min_tool_version_major = None
    benchmark_min_tool_version_minor = None
    benchmark_min_tool_version_patch = None
    benchmark_tool_property_map = benchmark_config[config_key]
    if type(benchmark_tool_property_map) == dict:
        (
            benchmark_min_tool_version,
            benchmark_min_tool_version_major,
            benchmark_min_tool_version_minor,
            benchmark_min_tool_version_patch,
            benchmark_tool,
            benchmark_tool_source,
            benchmark_tool_source_inner_path,
        ) = tool_entry_check(
            benchmark_min_tool_version_major,
            benchmark_min_tool_version_minor,
            benchmark_min_tool_version_patch,
            benchmark_tool,
            benchmark_tool_source,
            benchmark_tool_source_inner_path,
            benchmark_tool_property_map,
        )
    elif type(benchmark_tool_property_map) == list:
        for entry in benchmark_config[config_key]:
            (
                benchmark_min_tool_version,
                benchmark_min_tool_version_major,
                benchmark_min_tool_version_minor,
                benchmark_min_tool_version_patch,
                benchmark_tool,
                benchmark_tool_source,
                benchmark_tool_source_inner_path,
            ) = tool_entry_check(
                benchmark_min_tool_version_major,
                benchmark_min_tool_version_minor,
                benchmark_min_tool_version_patch,
                benchmark_tool,
                benchmark_tool_source,
                benchmark_tool_source_inner_path,
                entry,
            )
    return (
        benchmark_min_tool_version,
        benchmark_min_tool_version_major,
        benchmark_min_tool_version_minor,
        benchmark_min_tool_version_patch,
        benchmark_tool,
        benchmark_tool_source,
        benchmark_tool_source_inner_path,
        benchmark_tool_property_map,
    )


def tool_entry_check(
    benchmark_min_tool_version_major,
    benchmark_min_tool_version_minor,
    benchmark_min_tool_version_patch,
    benchmark_tool,
    benchmark_tool_source,
    benchmark_tool_source_inner_path,
    entry,
):
    benchmark_min_tool_version = None
    if "tool" in entry:
        benchmark_tool = entry["tool"]
    if "tool_source" in entry:
        for inner_entry in entry["tool_source"]:
            if "remote" in inner_entry:
                benchmark_tool_source = inner_entry["remote"]
            if "bin_path" in inner_entry:
                benchmark_tool_source_inner_path = inner_entry["bin_path"]
    if "min-tool-version" in entry:
        benchmark_min_tool_version = entry["min-tool-version"]
        (
            benchmark_min_tool_version,
            benchmark_min_tool_version_major,
            benchmark_min_tool_version_minor,
            benchmark_min_tool_version_patch,
        ) = min_ver_check(
            benchmark_min_tool_version,
            benchmark_min_tool_version_major,
            benchmark_min_tool_version_minor,
            benchmark_min_tool_version_patch,
        )
    return (
        benchmark_min_tool_version,
        benchmark_min_tool_version_major,
        benchmark_min_tool_version_minor,
        benchmark_min_tool_version_patch,
        benchmark_tool,
        benchmark_tool_source,
        benchmark_tool_source_inner_path,
    )


def min_ver_check(
    benchmark_min_tool_version,
    benchmark_min_tool_version_major,
    benchmark_min_tool_version_minor,
    benchmark_min_tool_version_patch,
):
    p = re.compile(r"(\d+)\.(\d+)\.(\d+)")
    m = p.match(benchmark_min_tool_version)
    if m is None:
        logging.error(
            "Unable to extract semversion from 'min-tool-version'."
            " Will not enforce version"
        )
        benchmark_min_tool_version = None
    else:
        benchmark_min_tool_version_major = m.group(1)
        benchmark_min_tool_version_minor = m.group(2)
        benchmark_min_tool_version_patch = m.group(3)
    return (
        benchmark_min_tool_version,
        benchmark_min_tool_version_major,
        benchmark_min_tool_version_minor,
        benchmark_min_tool_version_patch,
    )


def get_testfiles_to_process(
    test_glob,
    test_name,
    defaults_filename,
    test_regex=".*",
    runner_group_member_id=1,
    runner_group_total_members=1,
):
    if test_name == "":
        files = pathlib.Path().glob(test_glob)
        files = [str(x) for x in files]
        for file in files:
            if defaults_filename in file:
                files.remove(file)
        final_files = []
        for file in files:
            a = re.search(test_regex, file)
            if a is not None:
                final_files.append(a.string)
        files = final_files
        logging.info(
            "Running a total of {} benchmarks: {}".format(
                len(files), " ".join([str(x) for x in files])
            )
        )

    else:
        files = test_name.split(",")
        logging.info("Running specific benchmark in file: {}".format(files))

    if runner_group_total_members > 1:
        tests_per_member = round(len(files) / runner_group_total_members)
        member_test_start_pos = (runner_group_member_id - 1) * tests_per_member
        member_test_end_pos = runner_group_member_id * tests_per_member
        if runner_group_member_id == runner_group_total_members:
            member_test_end_pos = len(files)
        final_files = files[member_test_start_pos:member_test_end_pos]
        logging.info(
            "Detected a benchmark runner group. Splitting tests evenly. Non-zero remainder will be attributed to the last member. Member ID: {}. Total members: {}. Benchmarks per runner {}.".format(
                runner_group_member_id, runner_group_total_members, tests_per_member
            )
        )
        logging.info("Tests for this runner: {}".format(",".join(final_files)))
        files = final_files

    return files


def check_required_modules(module_names, required_modules):
    if required_modules is not None:
        if len(required_modules) > 0:
            logging.info(
                "Checking if the following required modules {} are present".format(
                    required_modules
                )
            )
            for required_module in required_modules:
                if required_module not in module_names:
                    raise Exception(
                        "Unable to detect required module {} in {}. Aborting...".format(
                            required_module,
                            module_names,
                        )
                    )


def results_dict_kpi_check(benchmark_config, results_dict, return_code):
    result = True
    if "kpis" in benchmark_config:
        result = validate_result_expectations(
            benchmark_config,
            results_dict,
            result,
            expectations_key="kpis",
        )
        if result is not True:
            return_code |= 1
    return return_code
