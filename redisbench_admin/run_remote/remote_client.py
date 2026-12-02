#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import datetime
import logging
import threading

import redisbench_admin
from redisbench_admin.run.common import (
    background_client_tool_sanity_check,
    prepare_benchmark_parameters,
)
from redisbench_admin.run.metrics import (
    collect_cpu_data,
    from_info_to_overall_shard_cpu,
    reset_cpu_stats,
)
from redisbench_admin.run.run import calculate_client_tool_duration_and_check
from redisbench_admin.run_remote.remote_helpers import (
    benchmark_tools_sanity_check,
    remote_tool_pre_bench_step,
    post_process_remote_run,
)
from redisbench_admin.utils.benchmark_config import extract_benchmark_tool_settings
from redisbench_admin.utils.redisgraph_benchmark_go import (
    get_redisbench_admin_remote_path,
)
from redisbench_admin.utils.remote import (
    execute_remote_commands,
    fetch_file_from_remote_setup,
)
from redisbench_admin.utils.utils import redact_command


def concurrent_benchmark_command(primary_command, background_command):
    """Build one remote shell command that succeeds only when both clients do.

    The background client is exec'd so that $! is the benchmark process itself.
    Without exec, bash forks the client under a subshell and killing $! after a
    primary failure leaves the client running against the DB.
    """
    return (
        "{{ exec {background} > /dev/null 2>&1; }} & background_pid=$!; "
        "{{ {primary}; }} & primary_pid=$!; "
        'wait "$primary_pid"; primary_status=$?; '
        'if [ "$primary_status" -ne 0 ]; then '
        'kill "$background_pid" 2>/dev/null; '
        'wait "$background_pid" 2>/dev/null; '
        'echo "Primary client exit status: $primary_status"; '
        'echo "Background client terminated after primary failure"; '
        "exit 1; fi; "
        'if kill -0 "$background_pid" 2>/dev/null; then '
        'echo "Primary client finished while the background client is still running; waiting" >&2; '
        "fi; "
        'wait "$background_pid"; background_status=$?; '
        'echo "Primary client exit status: $primary_status"; '
        'echo "Background client exit status: $background_status"; '
        'if [ "$background_status" -ne 0 ]; '
        "then exit 1; fi"
    ).format(background=background_command, primary=primary_command)


def setup_remote_benchmark_tool(
    benchmark_config,
    allowed_tools,
    config_key,
    client_public_ip,
    username,
    os_str,
    arch_str,
    client_ssh_port,
    private_key,
    architecture,
):
    (
        benchmark_min_tool_version,
        benchmark_min_tool_version_major,
        benchmark_min_tool_version_minor,
        benchmark_min_tool_version_patch,
        benchmark_tool,
        benchmark_tool_source,
        _,
        _,
    ) = extract_benchmark_tool_settings(benchmark_config, config_key)
    benchmark_tools_sanity_check(allowed_tools, benchmark_tool)
    remote_tool_pre_bench_step(
        benchmark_config,
        benchmark_min_tool_version,
        benchmark_min_tool_version_major,
        benchmark_min_tool_version_minor,
        benchmark_min_tool_version_patch,
        benchmark_tool,
        client_public_ip,
        username,
        benchmark_tool_source,
        config_key,
        os_str,
        arch_str,
        client_ssh_port,
        private_key,
        architecture,
    )
    return benchmark_tool


def run_remote_client_tool(
    allowed_tools,
    artifact_version,
    benchmark_config,
    client_public_ip,
    cluster_api_enabled,
    local_bench_fname,
    remote_results_file,
    return_code,
    server_plaintext_port,
    server_private_ip,
    start_time_ms,
    start_time_str,
    username,
    config_key,
    os_str,
    arch_str,
    step_name,
    warn_min_duration,
    client_ssh_port,
    private_key,
    collect_cpu_stats_thread=False,
    redis_conns=[],
    do_post_process=True,
    redis_password=None,
    architecture="x86_64",
    extra_results=None,
):
    benchmark_tool = setup_remote_benchmark_tool(
        benchmark_config,
        allowed_tools,
        config_key,
        client_public_ip,
        username,
        os_str,
        arch_str,
        client_ssh_port,
        private_key,
        architecture,
    )
    local_output_artifacts = []
    remote_output_artifacts = []
    if "ann-benchmarks" in benchmark_tool:
        logging.info(
            "Ensuring that the ann-benchmark being used is the latest version release within the redisbench-admin package"
        )
        setup_remote_benchmark_ann(
            client_public_ip, username, private_key, client_ssh_port
        )

    # For ftsb tools, set up log file paths for collection
    remote_log_out_file = None
    if "ftsb_" in benchmark_tool:
        # Create log file path using same pattern as json output file
        remote_log_out_file = remote_results_file.replace(".out", ".log")
        local_log_out_file = local_bench_fname.replace(".json", ".log")
        remote_output_artifacts.append(remote_log_out_file)
        local_output_artifacts.append(local_log_out_file)
        logging.info(
            "FTSB log file will be stored remotely at {} and fetched to {}".format(
                remote_log_out_file, local_log_out_file
            )
        )

    command, command_str = prepare_benchmark_parameters(
        benchmark_config,
        benchmark_tool,
        server_plaintext_port,
        server_private_ip,
        remote_results_file,
        True,
        None,
        cluster_api_enabled,
        config_key,
        client_public_ip,
        username,
        private_key,
        client_ssh_port,
        redis_password,
        remote_log_out_file,
    )
    if config_key == "clientconfig" and "background_clientconfig" in benchmark_config:
        background_tool = setup_remote_benchmark_tool(
            benchmark_config,
            allowed_tools,
            "background_clientconfig",
            client_public_ip,
            username,
            os_str,
            arch_str,
            client_ssh_port,
            private_key,
            architecture,
        )
        background_client_tool_sanity_check(background_tool)
        _, background_command_str = prepare_benchmark_parameters(
            benchmark_config,
            background_tool,
            server_plaintext_port,
            server_private_ip,
            None,
            True,
            None,
            cluster_api_enabled,
            "background_clientconfig",
            client_public_ip,
            username,
            private_key,
            client_ssh_port,
            redis_password,
        )
        command_str = concurrent_benchmark_command(command_str, background_command_str)
    tmp = None
    if benchmark_tool == "redis-benchmark":
        tmp = local_bench_fname
        local_bench_fname = "result.csv"
    commands = [command_str]
    post_commands = []
    if "ann" in benchmark_tool:
        pkg_path = get_ann_remote_pkg_path(
            client_public_ip, client_ssh_port, private_key, username
        )
        (
            create_website_command,
            mkdir_command,
            results_outputdir_zip,
            results_outputdir_zip_local,
            website_outputdir_zip,
            website_outputdir_zip_local,
            zip_results_command,
            zip_website_command,
        ) = ann_benchmark_remote_cmds(local_bench_fname, pkg_path)
        post_commands.append(mkdir_command)
        post_commands.append(create_website_command)
        post_commands.append(zip_website_command)
        post_commands.append(zip_results_command)

        local_output_artifacts.append(website_outputdir_zip_local)
        local_output_artifacts.append(results_outputdir_zip_local)
        remote_output_artifacts.append(website_outputdir_zip)
        remote_output_artifacts.append(results_outputdir_zip)
    cpu_stats_thread = None
    if collect_cpu_stats_thread is True:
        # run the benchmark
        reset_cpu_stats()
        cpu_stats_thread = threading.Thread(
            target=collect_cpu_data,
            args=(redis_conns, 5.0, 1.0),
        )
        redisbench_admin.run.metrics.BENCHMARK_RUNNING_GLOBAL = True
        logging.info("Starting CPU collecing thread")
        cpu_stats_thread.start()

    benchmark_start_time = datetime.datetime.now()
    # run the benchmark
    remote_run_result, stdout, _ = run_remote_benchmark(
        client_public_ip,
        username,
        private_key,
        remote_results_file,
        local_bench_fname,
        commands,
        client_ssh_port,
        do_post_process,
    )
    benchmark_end_time = datetime.datetime.now()
    if cpu_stats_thread is not None:
        logging.info("Stopping CPU collecting thread")
        redisbench_admin.run.metrics.BENCHMARK_RUNNING_GLOBAL = False
        cpu_stats_thread.join()
        logging.info("CPU collecting thread stopped")
        cpu_usage_summary, _ = from_info_to_overall_shard_cpu(
            redisbench_admin.run.metrics.BENCHMARK_CPU_STATS_GLOBAL
        )
        if cpu_usage_summary:
            extra_results = dict(extra_results or {})
            extra_results.update(cpu_usage_summary)
    if len(post_commands) > 0:
        res = execute_remote_commands(
            client_public_ip, username, private_key, post_commands, client_ssh_port
        )
        recv_exit_status, _, _ = res[0]

        if recv_exit_status != 0:
            logging.error(
                "Exit status of remote command execution {}. Printing stdout and stderr".format(
                    recv_exit_status
                )
            )
            stderr, stdout = print_commands_outputs(post_commands, True, res)
        else:
            logging.info(
                "Remote process exited normally. Exit code {}. Printing stdout.".format(
                    recv_exit_status
                )
            )
            stderr, stdout = print_commands_outputs(post_commands, False, res)

    benchmark_duration_seconds = calculate_client_tool_duration_and_check(
        benchmark_end_time, benchmark_start_time, step_name, warn_min_duration
    )
    results_dict = None
    if remote_run_result is True:
        if do_post_process is True:
            (
                artifact_version,
                local_bench_fname,
                results_dict,
                return_code,
            ) = post_process_remote_run(
                artifact_version,
                benchmark_config,
                benchmark_tool,
                local_bench_fname,
                return_code,
                start_time_ms,
                start_time_str,
                stdout,
                tmp,
                extra_results=extra_results,
            )
    else:
        logging.error(
            "Given the remote tool failed, inspecting the remote results file content ({})".format(
                remote_results_file
            )
        )
        command = ["cat {}".format(remote_results_file)]
        recv_exit_status, stdout, stderr = execute_remote_commands(
            client_public_ip, username, private_key, command, client_ssh_port
        )[0]
        logging.warning("Remote results file content: {}".format(stdout))

    final_local_output_artifacts = []
    if do_post_process is True:
        if len(remote_output_artifacts) > 0:
            logging.info(
                "Retrieving a total of {} remote client artifacts".format(
                    len(remote_output_artifacts)
                )
            )
        for client_artifact_n, client_remote_artifact in enumerate(
            remote_output_artifacts
        ):
            client_local_artifact = local_output_artifacts[client_artifact_n]
            logging.info(
                "Retrieving remote client artifact: {} into local file {}".format(
                    client_remote_artifact, client_local_artifact
                )
            )
            fetch_file_from_remote_setup(
                client_public_ip,
                username,
                private_key,
                client_local_artifact,
                client_remote_artifact,
                port=client_ssh_port,
            )
            final_local_output_artifacts.append(client_local_artifact)

    return (
        artifact_version,
        benchmark_duration_seconds,
        local_bench_fname,
        remote_run_result,
        results_dict,
        return_code,
        final_local_output_artifacts,
    )


def ann_benchmark_remote_cmds(local_bench_fname, pkg_path):
    benchmark_suffix = local_bench_fname[: len(local_bench_fname) - 5]
    create_website_path = pkg_path + "/run/ann/pkg/"
    logging.info("Remote create website path: {}".format(create_website_path))
    website_outputdir = "website-{}".format(benchmark_suffix)
    website_outputdir_zip = "/tmp/website-{}.zip".format(benchmark_suffix)
    website_outputdir_zip_local = "website-{}.zip".format(benchmark_suffix)
    results_outputdir = pkg_path + "/run/ann/pkg"
    results_outputdir_zip = "/tmp/results-{}.zip".format(benchmark_suffix)
    results_outputdir_zip_local = "results-{}.zip".format(benchmark_suffix)
    mkdir_command = "mkdir -p /tmp/{}".format(website_outputdir)
    create_website_command = (
        "cd {} && sudo python3 create_website.py --scatter --outputdir /tmp/{}".format(
            create_website_path, website_outputdir
        )
    )
    zip_website_command = "cd /tmp && zip -r {} {}/*".format(
        website_outputdir_zip, website_outputdir
    )
    zip_results_command = "cd {} && zip -r {} results/*".format(
        results_outputdir, results_outputdir_zip
    )
    return (
        create_website_command,
        mkdir_command,
        results_outputdir_zip,
        results_outputdir_zip_local,
        website_outputdir_zip,
        website_outputdir_zip_local,
        zip_results_command,
        zip_website_command,
    )


def setup_remote_benchmark_ann(
    client_public_ip, username, private_key, client_ssh_port
):
    # commands = [
    #     "sudo apt install python3-pip -y",
    #     "sudo pip3 install redisbench-admin>=0.7.0",
    # ]
    # # last argument (get_pty) needs to be set to true
    # # check: https://stackoverflow.com/questions/5785353/paramiko-and-sudo
    # execute_remote_commands(
    #     client_public_ip, username, private_key, commands, client_ssh_port, True
    # )
    pkg_path = get_ann_remote_pkg_path(
        client_public_ip, client_ssh_port, private_key, username
    )
    logging.info("ensuring there is a clean results folder on ann-benchmarks pkg")
    commands = [
        "sudo rm -rf {}/run/ann/pkg/results/*".format(pkg_path),
    ]
    execute_remote_commands(
        client_public_ip, username, private_key, commands, client_ssh_port, True
    )


def get_ann_remote_pkg_path(client_public_ip, client_ssh_port, private_key, username):
    [recv_exit_status, stdout, stderr] = get_redisbench_admin_remote_path(
        client_public_ip, username, private_key, client_ssh_port
    )[0]
    pkg_path = stdout[0].strip()
    return pkg_path


def extract_duration_from_command(command_str):
    """
    Extract duration value from command string if --duration is present.
    Returns duration in seconds or None if not found.
    Supports formats like: 60s, 5m, 1h, or just seconds as integer.
    """
    import re

    match = re.search(r"--duration\s+(\S+)", command_str)
    if match:
        duration_str = match.group(1)
        # Parse duration string (e.g., "60s", "5m", "1h", or just "60")
        time_match = re.match(r"^(\d+)(s|m|h)?$", duration_str)
        if time_match:
            value = int(time_match.group(1))
            unit = time_match.group(2)
            if unit == "m":
                return value * 60
            elif unit == "h":
                return value * 3600
            else:  # seconds or no unit
                return value
    return None


def run_remote_benchmark(
    client_public_ip,
    username,
    private_key,
    remote_results_files,
    local_results_files,
    commands,
    ssh_port=22,
    do_post_process=True,
    timeout=None,
):
    remote_run_result = False
    # If no explicit timeout, try to extract from ftsb --duration parameter
    effective_timeout = timeout
    if effective_timeout is None and len(commands) > 0:
        for cmd in commands:
            if "ftsb_" in cmd:
                duration = extract_duration_from_command(cmd)
                if duration is not None:
                    # Add large buffer to the duration for SSH timeout
                    effective_timeout = duration * 10
                    logging.info(
                        "Detected ftsb --duration parameter. Setting SSH timeout to {} seconds (duration*10 buffer)".format(
                            effective_timeout
                        )
                    )
                break
    res = execute_remote_commands(
        client_public_ip,
        username,
        private_key,
        commands,
        ssh_port,
        timeout=effective_timeout,
    )
    recv_exit_status, _, _ = res[0]

    if recv_exit_status != 0:
        logging.error(
            "Exit status of remote command execution {}. Printing stdout and stderr".format(
                recv_exit_status
            )
        )
        stderr, stdout = print_commands_outputs(commands, True, res)
    else:
        logging.info(
            "Remote process exited normally. Exit code {}. Printing stdout.".format(
                recv_exit_status
            )
        )
        stderr, stdout = print_commands_outputs(commands, False, res)

        logging.info("Extracting the benchmark results")
        remote_run_result = True
        if do_post_process is True and is_ycsb_java(commands) is False:
            if type(local_results_files) == str:
                local_results_file = local_results_files
                remote_results_file = remote_results_files
                fetch_file_from_remote_setup(
                    client_public_ip,
                    username,
                    private_key,
                    local_results_file,
                    remote_results_file,
                    port=ssh_port,
                )
            if type(local_results_files) == list:
                assert len(local_results_files) == len(remote_results_files)
                for pos, local_results_file in enumerate(local_results_files):
                    remote_results_file = remote_results_files[pos]
                    fetch_file_from_remote_setup(
                        client_public_ip,
                        username,
                        private_key,
                        local_results_file,
                        remote_results_file,
                        port=ssh_port,
                    )
        else:
            logging.info(
                "Given the bellow commands list:\n\t{}\nwe've skipped result fetching".format(
                    redact_command(commands)
                )
            )
    return remote_run_result, stdout, stderr


def is_ycsb_java(commands):
    res = False
    if len(commands) > 0:
        tool = commands[0].split(" ")[0]
        if "ycsb" in tool:
            if "go-ycsb" not in tool:
                res = True
    return res


def print_commands_outputs(commands, print_err, res):
    bench_stdout = ""
    bench_stderr = ""
    for pos, res_tuple in enumerate(res):
        recv_exit_status, stdout, stderr = res_tuple
        if pos == 0:
            stderr, stdout = stderr, stdout
        logging.info(
            "Exit status for command {}: {}".format(
                redact_command(commands[pos]), recv_exit_status
            )
        )
        logging.info("\tremote process stdout:")
        for line in stdout:
            print(line.strip())
        if print_err:
            logging.error("\tremote process stderr:")
            for line in stderr:
                print(line.strip())
    return bench_stderr, bench_stdout
