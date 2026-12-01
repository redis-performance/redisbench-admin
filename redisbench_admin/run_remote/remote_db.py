#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
import datetime
import logging
import redis

from redisbench_admin.environments.oss_cluster import setup_redis_cluster_from_conns
from redisbench_admin.run.cluster import (
    spin_up_redis_cluster_remote_redis,
    debug_reload_rdb,
    cluster_init_steps,
)
from redisbench_admin.run.common import (
    apply_maxmemory_cap,
    check_dbconfig_tool_requirement,
    get_start_time_vars,
    dbconfig_keyspacelen_check,
    run_redis_pre_steps,
)
from redisbench_admin.run.ssh import ssh_tunnel_redisconn
from redisbench_admin.run_remote.consts import (
    remote_module_file_dir,
)
from redisbench_admin.run_remote.remote_client import run_remote_client_tool
from redisbench_admin.run_remote.remote_failures import failed_remote_run_artifact_store
from redisbench_admin.run_remote.standalone import (
    cp_local_dbdir_to_remote,
    remote_module_files_cp,
    spin_up_standalone_remote_redis,
)
from redisbench_admin.utils.benchmark_config import extract_redis_dbconfig_parameters
from redisbench_admin.utils.remote import (
    execute_remote_commands,
    check_dataset_remote_requirements,
    get_run_full_filename,
)
from redisbench_admin.utils.utils import (
    setup_search_clusterset,
    search_create_before_load,
)


def remote_tmpdir_prune(
    server_public_ip, ssh_port, remote_temporary_dir, username, private_key
):
    execute_remote_commands(
        server_public_ip,
        username,
        private_key,
        [
            "mkdir -p {}".format(remote_temporary_dir),
            "rm -rf {}/*.log".format(remote_temporary_dir),
            "rm -rf {}/*.config".format(remote_temporary_dir),
            "rm -rf {}/*.rdb".format(remote_temporary_dir),
            "rm -rf {}/*.out".format(remote_temporary_dir),
            "rm -rf {}/*.data".format(remote_temporary_dir),
            "pkill -9 redis-server",
        ],
        ssh_port,
    )


def is_single_endpoint(setup_type):
    res = True
    if setup_type == "oss-cluster":
        res = False
    return res


def remote_db_spin(
    allowed_tools,
    benchmark_config,
    client_public_ip,
    clusterconfig,
    dbdir_folder,
    remote_db_dir,
    local_output_dir,
    local_module_files,
    logname,
    required_modules,
    return_code,
    server_plaintext_port,
    server_private_ip,
    server_public_ip,
    setup_name,
    setup_type,
    shard_count,
    db_ssh_port,
    client_ssh_port,
    remote_temporary_dir,
    test_name,
    testcase_start_time_str,
    tf_github_branch,
    tf_github_org,
    tf_github_repo,
    tf_github_sha,
    username,
    private_key,
    s3_bucket_name,
    s3_bucket_path,
    redis_7=True,
    skip_redis_setup=False,
    cluster_start_port=20000,
    redis_password=None,
    flushall_on_every_test_start=False,
    ignore_keyspace_errors=False,
    continue_on_module_check_error=False,
    keyspace_check_timeout=60,
    architecture="x86_64",
    remote_symlinks=None,
    ld_library_paths=None,
    extra_libs=None,
    custom_redis_server_path=None,
    maxmemory_pct=None,
):
    """Spin up Redis on the remote DB server and prepare it for benchmarking.

    Args:
        remote_db_dir: Base directory on the *remote DB server* where Redis
            stores its working data (e.g. ``/mnt/flash``).  Used to locate
            dataset files that already exist on the DB server.
        local_output_dir: Directory on the *local driver* machine where
            error artifacts will be saved when something goes wrong.
        remote_temporary_dir: Random subdirectory under *remote_db_dir* on the
            remote DB server used as the Redis working directory
            (e.g. ``/mnt/flash/<random>``).
        maxmemory_pct: ``--maxmemory-pct`` CLI value (None when not given),
            which takes precedence over the spec's ``dbconfig.maxmemory_pct``.
    """
    (
        _,
        _,
        redis_configuration_parameters,
        dataset_load_timeout_secs,
        modules_configuration_parameters_map,
    ) = extract_redis_dbconfig_parameters(benchmark_config, "dbconfig")

    full_logfiles = []
    # on SEARCH_CLUSTERSET the pre steps run before the data load, so no index
    # build is timed and this stays empty
    index_measurements = {}
    cluster_enabled = False
    if setup_type == "oss-cluster":
        cluster_enabled = True
    if skip_redis_setup is False:
        cp_local_dbdir_to_remote(
            dbdir_folder,
            private_key,
            server_public_ip,
            remote_temporary_dir,
            username,
        )
        logging.info("Checking if there are modules we need to cp to remote host...")
        remote_module_files = remote_module_files_cp(
            local_module_files,
            db_ssh_port,
            private_key,
            remote_module_file_dir,
            server_public_ip,
            username,
            continue_on_module_check_error,
        )
        logging.info(f"final remote module files {remote_module_files}...")
        # Copy extra library files to remote (these are NOT passed to redis-server)
        if extra_libs:
            logging.info(
                f"Copying {len(extra_libs)} extra library files to remote host..."
            )
            # Reuse remote_module_files_cp but discard the result (we don't pass these to redis)
            remote_module_files_cp(
                extra_libs,
                db_ssh_port,
                private_key,
                remote_module_file_dir,
                server_public_ip,
                username,
                continue_on_module_check_error,
            )
            logging.info(
                "Extra library files copied successfully (not passed to redis-server)"
            )
    # setup Redis
    redis_setup_result = True
    redis_conns = []
    topology_setup_start_time = datetime.datetime.now()
    if setup_type == "oss-cluster":
        if skip_redis_setup is False:
            logfiles = spin_up_redis_cluster_remote_redis(
                server_public_ip,
                server_private_ip,
                username,
                private_key,
                remote_module_files,
                redis_configuration_parameters,
                remote_temporary_dir,
                shard_count,
                cluster_start_port,
                db_ssh_port,
                modules_configuration_parameters_map,
                logname,
                redis_7,
                remote_symlinks,
                ld_library_paths,
                custom_redis_server_path,
            )
        try:
            for p in range(cluster_start_port, cluster_start_port + shard_count):
                local_redis_conn, ssh_tunnel = ssh_tunnel_redisconn(
                    p,
                    server_private_ip,
                    server_public_ip,
                    username,
                    db_ssh_port,
                    private_key,
                    redis_password,
                )
                local_redis_conn.ping()
                redis_conns.append(local_redis_conn)
        except redis.exceptions.ConnectionError as e:
            logging.error("A error occurred while spinning DB: {}".format(e.__str__()))
            logfile = logfiles[0]

            remote_file = "{}/{}".format(remote_temporary_dir, logfile)
            logging.error(
                "Trying to fetch DB remote log {} into {}".format(remote_file, logfile)
            )
            db_error_artifacts(
                db_ssh_port,
                local_output_dir,
                full_logfiles,
                logname,
                private_key,
                s3_bucket_name,
                s3_bucket_path,
                server_public_ip,
                remote_temporary_dir,
                True,
                username,
            )

    if is_single_endpoint(setup_type):
        try:
            if skip_redis_setup is False:
                full_logfile = spin_up_standalone_remote_redis(
                    remote_temporary_dir,
                    server_public_ip,
                    username,
                    private_key,
                    remote_module_files,
                    logname,
                    redis_configuration_parameters,
                    db_ssh_port,
                    modules_configuration_parameters_map,
                    redis_7,
                    remote_symlinks,
                    ld_library_paths,
                    custom_redis_server_path,
                )
                full_logfiles.append(full_logfile)
            local_redis_conn, ssh_tunnel = ssh_tunnel_redisconn(
                server_plaintext_port,
                server_private_ip,
                server_public_ip,
                username,
                db_ssh_port,
                private_key,
                redis_password,
            )
            redis_conns.append(local_redis_conn)
        except redis.exceptions.ConnectionError as e:
            logging.error("A error occurred while spinning DB: {}".format(e.__str__()))
            db_error_artifacts(
                db_ssh_port,
                local_output_dir,
                full_logfiles,
                logname,
                private_key,
                s3_bucket_name,
                s3_bucket_path,
                server_public_ip,
                remote_temporary_dir,
                True,
                username,
            )
            raise Exception(
                "A error occurred while spinning DB: {}. Aborting...".format(
                    e.__str__()
                )
            )

    if cluster_enabled and skip_redis_setup is False:
        setup_redis_cluster_from_conns(
            redis_conns,
            shard_count,
            server_private_ip,
            cluster_start_port,
        )
        server_plaintext_port = cluster_start_port

    # Validate we have Redis connections before proceeding
    if len(redis_conns) == 0:
        raise Exception(
            "No Redis connections available. Cannot proceed with benchmark setup."
        )

    # Setup BigRedis CLUSTERSET if enabled (after all servers are started and cluster is set up)
    setup_search_clusterset(
        redis_conns,
        server_private_ip,
        cluster_start_port if cluster_enabled else server_plaintext_port,
        redis_password,
    )

    topology_setup_end_time = datetime.datetime.now()
    topology_setup_duration_seconds = (
        topology_setup_end_time - topology_setup_start_time
    ).seconds
    logging.info(
        "Topology setup duration {} secs.".format(topology_setup_duration_seconds)
    )
    if flushall_on_every_test_start:
        logging.info(
            "FLUSHING ALL given you've specified to do it on every write test start"
        )
        for redis_conn in redis_conns:
            redis_conn.flushall()
    # Opt-in maxmemory cap: before any data load or init_commands
    apply_maxmemory_cap(redis_conns, benchmark_config, maxmemory_pct)
    # Run pre-steps before data loading when SEARCH_CREATE_BEFORE_LOAD is enabled
    create_before_load = search_create_before_load(benchmark_config)
    if create_before_load:
        logging.info(
            "SEARCH_CREATE_BEFORE_LOAD is enabled. Running run_redis_pre_steps for each shard before data loading"
        )
        for conn in redis_conns:
            # the indices are created here, before the data load, so there is no
            # background index build to time
            artifact_version, _ = run_redis_pre_steps(
                benchmark_config, conn, required_modules
            )
    logging.info("Starting dataset loading...")
    dataset_load_start_time = datetime.datetime.now()
    # common steps to cluster and standalone
    # copy the rdb to DB machine
    _, dataset, _, _ = check_dataset_remote_requirements(
        benchmark_config,
        server_public_ip,
        username,
        private_key,
        remote_temporary_dir,
        remote_db_dir,
        shard_count,
        cluster_enabled,
        cluster_start_port,
        db_ssh_port,
    )
    if dataset is not None and skip_redis_setup is False:
        # force debug reload nosave to replace the current database with the
        # contents of an existing RDB file
        debug_reload_rdb(dataset_load_timeout_secs, redis_conns)

    if setup_type == "oss-cluster":
        cluster_init_steps(clusterconfig, redis_conns, local_module_files)
        redis_setup_result = True

    if check_dbconfig_tool_requirement(benchmark_config):
        logging.info("Detected the requirements to load data via client tool")
        (
            start_time,
            start_time_ms,
            start_time_str,
        ) = get_start_time_vars()
        remote_load_out_file = "/tmp/benchmark-result-{}_{}.out".format(
            test_name, testcase_start_time_str
        )
        local_bench_fname = get_run_full_filename(
            start_time_str,
            setup_name,
            tf_github_org,
            tf_github_repo,
            tf_github_branch,
            test_name,
            tf_github_sha,
        )
        (
            _,
            loading_duration_seconds,
            local_bench_fname,
            remote_run_result,
            results_dict,
            return_code,
            _,
        ) = run_remote_client_tool(
            allowed_tools,
            None,
            benchmark_config,
            client_public_ip,
            cluster_enabled,
            local_bench_fname,
            remote_load_out_file,
            return_code,
            server_plaintext_port,
            server_private_ip,
            start_time_ms,
            start_time_str,
            username,
            "dbconfig",
            "linux",
            "amd64",
            "Loading data via client tool",
            False,
            client_ssh_port,
            private_key,
            False,
            [],
            False,
            redis_password,
            architecture,
        )
        logging.info(
            "Finished loading the data via client tool. Took {} seconds. Result={}".format(
                loading_duration_seconds, remote_run_result
            )
        )
        redis_setup_result &= remote_run_result
    dataset_load_end_time = datetime.datetime.now()
    if redis_setup_result is True:
        logging.info("Redis available")
    else:
        logging.error("Remote redis is not available")
        db_error_artifacts(
            db_ssh_port,
            local_output_dir,
            full_logfiles,
            logname,
            private_key,
            s3_bucket_name,
            s3_bucket_path,
            server_public_ip,
            remote_temporary_dir,
            True,
            username,
        )
        raise Exception("Remote redis is not available. Aborting...")
    dataset_load_duration_seconds = (
        dataset_load_end_time - dataset_load_start_time
    ).seconds
    logging.info(
        "Dataset loading duration {} secs.".format(dataset_load_duration_seconds)
    )
    dbconfig_keyspacelen_check(
        benchmark_config,
        redis_conns,
        ignore_keyspace_errors,
        keyspace_check_timeout,
    )
    # Only run pre_steps here if create-before-load is disabled (otherwise it was already run before data loading)
    if not create_before_load:
        artifact_version, index_measurements = run_redis_pre_steps(
            benchmark_config, redis_conns[0], required_modules
        )
    return (
        artifact_version,
        cluster_enabled,
        dataset_load_duration_seconds,
        full_logfiles,
        redis_conns,
        return_code,
        server_plaintext_port,
        ssh_tunnel,
        index_measurements,
    )


def db_error_artifacts(
    db_ssh_port,
    local_output_dir,
    full_logfiles,
    logname,
    private_key,
    s3_bucket_name,
    s3_bucket_path,
    server_public_ip,
    remote_temporary_dir,
    upload_s3,
    username,
):
    """Fetch error artifacts from the remote DB server and optionally upload to S3.

    Args:
        db_ssh_port: SSH port of the DB server.
        local_output_dir: Local (driver) directory where fetched artifacts will
            be stored.  Must be a path on the machine running redisbench-admin.
        full_logfiles: List of remote log file paths on the DB server.
        logname: Base log name used for the zip / log filenames.
        private_key: SSH private key path.
        s3_bucket_name: S3 bucket name.
        s3_bucket_path: S3 key prefix.
        server_public_ip: Public IP of the DB server.
        remote_temporary_dir: Working directory on the *remote DB server*
            (e.g. ``/mnt/flash/<random>``).
        upload_s3: Whether to upload to S3.
        username: SSH user for the DB server.
    """
    # Import the zip check function
    from redisbench_admin.run_remote.standalone import ensure_zip_available

    # Ensure zip is available before trying to use it
    ensure_zip_available(server_public_ip, username, private_key, db_ssh_port)

    local_zipfile = "{}.zip".format(logname)
    remote_zipfile = "/home/{}/{}".format(username, local_zipfile)

    # Create zip file
    zip_result = execute_remote_commands(
        server_public_ip,
        username,
        private_key,
        [
            "zip -r {} {}/*".format(remote_zipfile, remote_temporary_dir),
        ],
        db_ssh_port,
    )

    # Check if zip creation was successful
    zip_success = True
    for pos, res_pos in enumerate(zip_result):
        [recv_exit_status, stdout, stderr] = res_pos
        if recv_exit_status != 0:
            logging.warning(
                "Zip creation failed with exit code {}. stdout: {}. stderr: {}".format(
                    recv_exit_status, stdout, stderr
                )
            )
            zip_success = False

    # Only try to upload if zip was created successfully
    if zip_success:
        try:
            failed_remote_run_artifact_store(
                upload_s3,
                server_public_ip,
                local_output_dir,
                remote_zipfile,
                local_zipfile,
                s3_bucket_name,
                s3_bucket_path,
                username,
                private_key,
            )
        except Exception as e:
            logging.warning(
                "Failed to upload zip file to S3: {}. Continuing without upload.".format(
                    e
                )
            )
    else:
        logging.warning("Skipping S3 upload due to zip creation failure")
    if len(full_logfiles) > 0:
        try:
            failed_remote_run_artifact_store(
                upload_s3,
                server_public_ip,
                local_output_dir,
                full_logfiles[0],
                logname,
                s3_bucket_name,
                s3_bucket_path,
                username,
                private_key,
            )
        except Exception as e:
            logging.warning(
                "Failed to upload logfile to S3: {}. Continuing without upload.".format(
                    e
                )
            )
