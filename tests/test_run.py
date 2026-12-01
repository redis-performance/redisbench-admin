#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import datetime
import time
import yaml

from redisbench_admin.run.run import calculate_client_tool_duration_and_check
from redisbench_admin.run.common import get_setup_type_and_primaries_count
from redisbench_admin.run.run import define_benchmark_plan
from redisbench_admin.utils.benchmark_config import process_default_yaml_properties_file


def test_calculate_client_tool_duration_and_check():
    sleep_time = 1
    benchmark_start_time = datetime.datetime.now()
    time.sleep(sleep_time)
    benchmark_end_time = datetime.datetime.now()
    benchmark_duration_seconds = calculate_client_tool_duration_and_check(
        benchmark_end_time, benchmark_start_time, "benchmark", True
    )
    assert benchmark_duration_seconds >= sleep_time


def test_define_benchmark_plan():
    benchmark_definitions = {
        "test1": {
            "dbconfig": {"dataset_name": "dataset1"},
            "setups": ["oss-standalone", "oss-standalone-threads-6"],
        },
        "test2": {
            "setups": ["oss-standalone", "oss-standalone-threads-6"],
        },
    }
    default_specs = {}
    with open("./tests/test_data/defaults-with-dbconfig.yml", "r") as yml_file:
        (
            _,
            _,
            _,
            _,
            default_specs,
            _,
        ) = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )

    expected_output = {
        # "performance": {
        #     "dataset1": {
        #         "setup1": {
        #             "setup_settings": {
        #                 "config1": "value1",
        #                 "dbconfig": {"host": "localhost"},
        #             },
        #             "benchmarks": {
        #                 "test1": {
        #                     "type": "performance",
        #                     "dbconfig": {
        #                         "dataset_name": "dataset1",
        #                         "host": "localhost",
        #                     },
        #                     "setups": {
        #                         "setup1": {
        #                             "config1": "value1",
        #                             "dbconfig": {"host": "localhost"},
        #                         }
        #                     },
        #                 }
        #             },
        #         }
        #     }
        # }
    }

    benchmark_plan = define_benchmark_plan(benchmark_definitions, default_specs)

    # ensure we merge properly the 2 configs
    assert (
        benchmark_plan["mixed"]["dataset1"]["oss-standalone"]["benchmarks"]["test1"][
            "dbconfig"
        ]["dataset_name"]
        == "dataset1"
    )

    assert (
        benchmark_plan["mixed"]["dataset1"]["oss-standalone"]["benchmarks"]["test1"][
            "dbconfig"
        ]["dataset_name"]
        == "dataset1"
    )
    assert (
        benchmark_plan["mixed"]["dataset1"]["oss-standalone-threads-6"]["benchmarks"][
            "test1"
        ]["dbconfig"]["dataset_name"]
        == "dataset1"
    )
    assert (
        benchmark_plan["mixed"]["dataset1"]["oss-standalone-threads-6"]["benchmarks"][
            "test1"
        ]["dbconfig"]["module-configuration-parameters"]["redisearch"]["WORKERS"]
        == 6
    )
    assert "module-configuration-parameters" not in (
        benchmark_plan["mixed"]["dataset1"]["oss-standalone"]["benchmarks"]["test1"][
            "dbconfig"
        ]
    )
    assert len(benchmark_plan["mixed"]["dataset1"].keys()) == 2


def test_define_benchmark_plan_unknown_setup_name():
    # issue #214: a test listing a setup that the defaults file does not
    # define used to end up in the plan with empty setup settings, and
    # run-local/run-remote then crashed with KeyError: 'type'
    benchmark_definitions = {
        "test1": {
            "name": "test1",
            "dbconfig": {"dataset_name": "dataset1"},
            "setups": ["oss-standalone", "oss-standalone-does-not-exist"],
        },
        "test2": {
            "name": "test2",
            "dbconfig": {"dataset_name": "dataset2"},
            "setups": ["oss-standalone-does-not-exist"],
        },
    }
    with open("./tests/test_data/defaults-with-dbconfig.yml", "r") as yml_file:
        _, _, _, _, default_specs, _ = process_default_yaml_properties_file(
            None, None, None, "1.yml", None, yml_file
        )

    benchmark_plan = define_benchmark_plan(benchmark_definitions, default_specs)

    # same traversal run-local/run-remote do before running each test
    for dataset_plan in benchmark_plan["mixed"].values():
        for setup_details in dataset_plan.values():
            n, t, c = get_setup_type_and_primaries_count(
                setup_details["setup_settings"]
            )
            assert (n, t, c) == ("oss-standalone", "oss-standalone", 1)
    # the unknown setup is skipped, the known one of the same test still runs,
    # and a test with only unknown setups is not silently run on oss-standalone
    assert list(benchmark_plan["mixed"]["dataset1"].keys()) == ["oss-standalone"]
    assert benchmark_plan["mixed"]["dataset2"] == {}
