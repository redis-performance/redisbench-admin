#  Apache License Version 2.0
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#

import configparser
import contextlib
import logging
import numbers
import os
import sys
import tempfile
import threading
import time
import git
import paramiko
import redis
from git import Repo
from jsonpath_ng import parse
from python_terraform import Terraform

from redisbench_admin.environments.oss_cluster import get_cluster_dbfilename
from redisbench_admin.run.metrics import extract_results_table
from redisbench_admin.utils.local import check_dataset_local_requirements
from redisbench_admin.utils.utils import (
    get_ts_metric_name,
    EC2_REGION,
    EC2_SECRET_KEY,
    EC2_ACCESS_KEY,
)

ARCH_X86 = "x86_64"
ARCH_ARM = "aarch64"
VALID_ARCHS = [ARCH_X86, ARCH_ARM]
ARCH = os.getenv("ARCH", ARCH_X86)


def detect_target_arch(redis_conn):
    """Detect the architecture of the Redis server behind `redis_conn`.

    Parses the `os` field returned by `INFO server`. A typical value looks
    like `Linux 6.8.0-1015-aws aarch64` — the last whitespace-separated
    token is the machine architecture.

    Returns one of VALID_ARCHS (`x86_64` / `aarch64`) on success.
    Returns None if the server is unreachable, the field is missing, or
    the arch token is unknown — callers should fall back to a safe default
    (ARCH_X86) so existing behavior is preserved.

    Never raises.
    """
    try:
        info = redis_conn.info("server")
    except Exception as err:  # redis.RedisError + connection edge cases
        logging.debug("INFO server failed while detecting arch: %s", err)
        return None
    os_field = info.get("os") if isinstance(info, dict) else None
    if not os_field:
        return None
    tokens = str(os_field).split()
    if not tokens:
        return None
    arch_token = tokens[-1].strip().lower()
    aliases = {
        "x86_64": ARCH_X86,
        "amd64": ARCH_X86,
        "aarch64": ARCH_ARM,
        "arm64": ARCH_ARM,
    }
    return aliases.get(arch_token)


# environment variables
PERFORMANCE_RTS_PUSH = bool(int(os.getenv("PUSH_RTS", "0")))
PERFORMANCE_RTS_AUTH = os.getenv("PERFORMANCE_RTS_AUTH", None)
PERFORMANCE_RTS_USER = os.getenv("PERFORMANCE_RTS_USER", None)
PERFORMANCE_RTS_HOST = os.getenv("PERFORMANCE_RTS_HOST", "localhost")
PERFORMANCE_RTS_PORT = os.getenv("PERFORMANCE_RTS_PORT", 6379)
# DB used to authenticate ( read-only/non-dangerous access only )
REDIS_AUTH_SERVER_HOST = os.getenv("REDIS_AUTH_SERVER_HOST", "localhost")
REDIS_AUTH_SERVER_PORT = int(os.getenv("REDIS_AUTH_SERVER_PORT", "6380"))
REDIS_HEALTH_CHECK_INTERVAL = int(os.getenv("REDIS_HEALTH_CHECK_INTERVAL", "15"))
REDIS_SOCKET_TIMEOUT = int(os.getenv("REDIS_SOCKET_TIMEOUT", "300"))
TERRAFORM_BIN_PATH = os.getenv("TERRAFORM_BIN_PATH", "terraform")
SSH_FETCH_MAX_RETRIES = int(os.getenv("SSH_FETCH_MAX_RETRIES", "3"))
SSH_CONNECT_MAX_RETRIES = int(os.getenv("SSH_CONNECT_MAX_RETRIES", "5"))
# Bounds each connection attempt; without it an unreachable host (dropped SYNs)
# waits for the OS TCP connect timeout (~127s on Linux) on every retry.
SSH_CONNECT_TIMEOUT = float(os.getenv("SSH_CONNECT_TIMEOUT", "30"))

# Transient failure modes seen on an otherwise-healthy remote host: a dropped
# packet or momentary network blip on a freshly opened SSH/SFTP connection.
# None of these indicate the remote file is missing or the host is down.
TRANSIENT_SSH_ERRORS = (
    paramiko.SSHException,
    EOFError,
    ConnectionError,
    TimeoutError,
    OSError,
)


def get_git_root(path):
    git_repo = git.Repo(path, search_parent_directories=True)
    git_root = git_repo.git.rev_parse("--show-toplevel")
    return git_root


def view_bar_simple(a, b):
    res = a / int(b) * 100
    sys.stdout.write("\r    Complete percent: %.2f %%" % res)
    sys.stdout.flush()


def copy_file_to_remote_setup(
    server_public_ip,
    username,
    private_key,
    local_file,
    remote_file,
    dirname=None,
    port=22,
    continue_on_module_check_error=False,
):
    full_local_path = local_file
    res = False
    if dirname is not None:
        full_local_path = "{}/{}".format(dirname, local_file)
    logging.info(
        "Copying local file {} to remote server {}".format(full_local_path, remote_file)
    )
    logging.info(
        "Checking if local file {} exists: {}.".format(
            full_local_path, os.path.exists(full_local_path)
        )
    )
    if os.path.exists(full_local_path):
        with open_remote_sftp(server_public_ip, username, private_key, port) as srv:
            if remote_file_exists(srv, remote_file):
                print(f"Remote file {remote_file} already exists. Skipping the copy.")
            else:
                uploaded_file = srv.put(
                    full_local_path, remote_file, callback=view_bar_simple
                )
                print(f"File uploaded to: {uploaded_file}")
            logging.info(
                "Finished Copying file {} to remote server {} ".format(
                    full_local_path, remote_file
                )
            )
            file_info = srv.stat(remote_file)
            print(f"Remote file size: {file_info.st_size} bytes")
            print(f"Remote file permissions: {oct(file_info.st_mode)[-3:]}")
        res = True
    else:
        if continue_on_module_check_error:
            logging.warning(
                "Continuing running benchmarks after module check failed on file: {}. Full path {}".format(
                    local_file, full_local_path
                )
            )
        else:
            logging.error(
                "Local file {} does not exists. aborting...".format(full_local_path)
            )

            raise Exception(
                "Local file {} does not exists. aborting...".format(full_local_path)
            )
    return res


def fetch_file_from_remote_setup(
    server_public_ip,
    username,
    private_key,
    local_file,
    remote_file,
    max_retries=SSH_FETCH_MAX_RETRIES,
    port=22,
):
    """Fetch a file from a remote server over SFTP.

    A single dropped connection here used to be treated as fatal, even when
    the remote host was otherwise healthy (see the benchmark run that failed
    on "Error reading SSH protocol banner" seconds after its own benchmark
    tool had exited successfully). Retries with exponential backoff on
    TRANSIENT_SSH_ERRORS before giving up, mirroring the backoff pattern
    already used for keyspace-check retries in run/common.py. Each attempt
    opens a new SSH connection to `port`, so callers on a non-default SSH
    port must pass the same port they use for remote commands.
    """
    logging.info(
        "Retrieving remote file {} from remote server {} ".format(
            remote_file, server_public_ip
        )
    )
    attempt = 0
    while True:
        try:
            with open_remote_sftp(server_public_ip, username, private_key, port) as srv:
                srv.get(remote_file, local_file, callback=view_bar_simple)
            break
        except TRANSIENT_SSH_ERRORS as e:
            if attempt >= max_retries:
                logging.error(
                    "Giving up retrieving remote file {} from {} after {} attempts: {}".format(
                        remote_file, server_public_ip, attempt + 1, e
                    )
                )
                raise
            logging.warning(
                "Transient error retrieving remote file {} from {} (attempt {}/{}): {}. "
                "Retrying in {} seconds...".format(
                    remote_file,
                    server_public_ip,
                    attempt + 1,
                    max_retries + 1,
                    e,
                    2**attempt,
                )
            )
            time.sleep(2**attempt)
            attempt += 1
    logging.info(
        "Finished retrieving remote file {} from remote server {} ".format(
            remote_file, server_public_ip
        )
    )


@contextlib.contextmanager
def open_remote_sftp(server_public_ip, username, private_key, port=22):
    """Yield a paramiko SFTPClient over a fresh SSH connection.

    Replaces pysftp, which is unmaintained and imports paramiko.DSSKey
    (removed in paramiko 4.0). The connection goes through
    connect_remote_ssh so host key handling (not verified) and key loading
    (RSA only) match the SSH command path. Connection retries are disabled
    here: callers that retry (fetch_file_from_remote_setup) wrap the whole
    connect + transfer, so retrying the connect as well would multiply the
    number of attempts. Both the SFTP channel and the SSH client are always
    closed, also when the transfer fails.
    """
    ssh_client = connect_remote_ssh(
        port, private_key, server_public_ip, username, max_retries=0
    )
    try:
        sftp = ssh_client.open_sftp()
        try:
            yield sftp
        finally:
            sftp.close()
    finally:
        ssh_client.close()


def remote_file_exists(sftp, remote_path):
    """Return whether remote_path exists, as pysftp.Connection.exists did.

    Any IOError (missing file, permission denied) is reported as False.
    """
    try:
        sftp.stat(remote_path)
    except IOError:
        return False
    return True


def execute_remote_commands(
    server_public_ip,
    username,
    private_key,
    commands,
    port,
    get_pty=False,
    limit_output_print=False,
    timeout=None,
):
    res = []
    c = connect_remote_ssh(port, private_key, server_public_ip, username)
    for command in commands:
        logging.info('Executing remote command "{}"'.format(command))
        if timeout is not None:
            logging.info("Using SSH command timeout of {} seconds".format(timeout))
        stdin, stdout, stderr = c.exec_command(
            command, get_pty=get_pty, timeout=timeout
        )
        channel = stdout.channel
        # Read stdout/stderr in background threads to avoid deadlock
        # when output exceeds the SSH transport window size
        # (see https://github.com/paramiko/paramiko/issues/448)
        stdout_lines = []
        stderr_lines = []

        def _read_stdout():
            stdout_lines.extend(stdout.readlines())

        def _read_stderr():
            stderr_lines.extend(stderr.readlines())

        stdout_thread = threading.Thread(target=_read_stdout)
        stderr_thread = threading.Thread(target=_read_stderr)
        stdout_thread.daemon = True
        stderr_thread.daemon = True
        stdout_thread.start()
        stderr_thread.start()
        if timeout is not None:
            # Poll for exit status with timeout instead of blocking forever
            # (recv_exit_status uses threading Event.wait() which ignores
            # the channel socket timeout)
            start_time = time.time()
            while not channel.exit_status_ready():
                elapsed = time.time() - start_time
                if elapsed >= timeout:
                    logging.error(
                        "SSH command timed out after %s seconds: %s",
                        timeout,
                        command,
                    )
                    channel.close()
                    break
                time.sleep(1)
            if channel.exit_status_ready():
                recv_exit_status = channel.recv_exit_status()
            else:
                recv_exit_status = -1
        else:
            recv_exit_status = channel.recv_exit_status()
        stdout_thread.join(timeout=10)
        stderr_thread.join(timeout=10)
        stdout = stdout_lines
        stderr = stderr_lines
        if recv_exit_status != 0:
            if not limit_output_print:
                logging.warning(
                    "Exit status: {} for command {}.\n\tSTDERR: {}\n\tSTDOUT: {}".format(
                        recv_exit_status, command, stdout, stderr
                    )
                )
            else:
                # Take first 10 lines, truncate each to 200 chars to avoid huge logs
                stdout_limited = [line[:100] for line in stdout[:10]]
                stderr_limited = [line[:100] for line in stderr[:10]]
                logging.info(
                    "Exit status: {} for command {}.\n\tSTDERR: {}\n\tSTDOUT: {}".format(
                        recv_exit_status, command, stderr_limited, stdout_limited
                    )
                )
        res.append([recv_exit_status, stdout, stderr])
    c.close()
    return res


def connect_remote_ssh(
    port,
    private_key,
    server_public_ip,
    username,
    max_retries=SSH_CONNECT_MAX_RETRIES,
    timeout=SSH_CONNECT_TIMEOUT,
):
    """Open an SSH connection, retrying transient connection failures.

    A brief SSH outage on an otherwise healthy host ("NoValidConnectionsError:
    Unable to connect to port 22") used to fail the test outright, even though
    the previous and next benchmarks on the same host ran fine (MOD-19933).
    Each attempt is bounded by `timeout` (TCP connect and SSH banner), so the
    worst case is (max_retries + 1) * timeout plus the backoff, about 3.5
    minutes with the defaults; refused connections fail immediately. Only establishing the connection is retried: no remote
    command has run yet, so a retry can never replay a setup step or a
    benchmark measurement. Authentication failures are not retried.
    """
    k = paramiko.RSAKey.from_private_key_file(private_key)
    logging.info("Connecting to remote server {}".format(server_public_ip))
    attempt = 0
    while True:
        c = paramiko.SSHClient()
        c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        try:
            c.connect(
                hostname=server_public_ip,
                port=port,
                username=username,
                pkey=k,
                timeout=timeout,
                banner_timeout=timeout,
            )
            break
        except paramiko.AuthenticationException:
            c.close()
            raise
        except TRANSIENT_SSH_ERRORS as e:
            c.close()
            if attempt >= max_retries:
                # max_retries=0 means the caller owns the retry policy
                # (see open_remote_sftp); don't log a misleading give-up.
                if max_retries > 0:
                    logging.error(
                        "Giving up connecting to remote server {} after {} attempts: {}".format(
                            server_public_ip, attempt + 1, e
                        )
                    )
                raise
            logging.warning(
                "Transient error connecting to remote server {} (attempt {}/{}): {}. "
                "Retrying in {} seconds...".format(
                    server_public_ip, attempt + 1, max_retries + 1, e, 2**attempt
                )
            )
            time.sleep(2**attempt)
            attempt += 1
    transport = c.get_transport()
    transport.set_keepalive(10)  # Send keepalive every 10 seconds
    logging.info("Connected to remote server {}".format(server_public_ip))
    return c


def check_dataset_remote_requirements(
    benchmark_config,
    server_public_ip,
    username,
    private_key,
    remote_dataset_folder,
    dirname,
    number_primaries,
    is_cluster,
    start_port,
    db_ssh_port=22,
):
    res = True
    dataset, dataset_name, fullpath, tmppath = check_dataset_local_requirements(
        benchmark_config,
        ".",
        dirname,
        "./datasets",
        "dbconfig",
        number_primaries,
        False,
        True,
    )
    if dataset is not None:
        logging.info(
            'Detected dataset config. Will copy file to remote setup... "{}"'.format(
                dataset
            )
        )
        if is_cluster:
            primary_port = start_port
            remote_dataset_file = "{}/{}".format(
                remote_dataset_folder, get_cluster_dbfilename(primary_port)
            )
        else:
            remote_dataset_file = "{}/dump.rdb".format(remote_dataset_folder)
        logging.info(
            "Copying rdb from {} to remote machine(eip={}) into :{}".format(
                fullpath, server_public_ip, remote_dataset_file
            )
        )
        if "https" in dataset:
            logging.info(
                "Given dataset is a remote one ( {} ), copying it directly to DB machine ( {} ).".format(
                    dataset,
                    remote_dataset_file,
                )
            )
            commands = []
            commands.append("wget -O {} {}".format(remote_dataset_file, dataset))
            execute_remote_commands(
                server_public_ip, username, private_key, commands, db_ssh_port
            )
        else:
            res = copy_file_to_remote_setup(
                server_public_ip,
                username,
                private_key,
                fullpath,
                remote_dataset_file,
                None,
                db_ssh_port,
            )
        if is_cluster:
            commands = []
            for master_shard_id in range(2, number_primaries + 1):
                primary_port = master_shard_id + start_port - 1
                second_forward_remote_dataset_file = "{}/{}".format(
                    remote_dataset_folder, get_cluster_dbfilename(primary_port)
                )
                logging.info(
                    "For primary #{}, reusing the already present rdb in {} and duplicating it into :{}".format(
                        master_shard_id,
                        remote_dataset_file,
                        second_forward_remote_dataset_file,
                    )
                )
                # start redis-server
                commands.append(
                    "cp {} {}".format(
                        remote_dataset_file, second_forward_remote_dataset_file
                    )
                )
            execute_remote_commands(
                server_public_ip, username, private_key, commands, db_ssh_port
            )

    return res, dataset, fullpath, tmppath


def setup_remote_environment(
    tf: Terraform,
    tf_github_sha,
    tf_github_actor,
    tf_setup_name,
    tf_github_org,
    tf_github_repo,
    tf_triggering_env,
    tf_timeout_secs=7200,
):
    _, _, _ = tf.init(
        capture_output=True,
        backend_config={
            "key": "benchmarks/infrastructure/{}.tfstate".format(
                tf_setup_name.replace("/", "-")
            )
        },
    )
    _, _, _ = tf.refresh()
    tf_output = tf.output()
    server_private_ip = tf_output_or_none(tf_output, "server_private_ip")
    server_public_ip = tf_output_or_none(tf_output, "server_public_ip")
    client_private_ip = tf_output_or_none(tf_output, "client_private_ip")
    client_public_ip = tf_output_or_none(tf_output, "client_public_ip")
    if (
        server_private_ip is not None
        or server_public_ip is not None
        or client_private_ip is not None
        or client_public_ip is not None
    ):
        logging.warning("Destroying previous setup")
        tf.destroy()

    # Capture output to provide better error messages
    try:
        return_code, stdout, stderr = tf.apply(
            skip_plan=True,
            capture_output=True,  # Changed to True to capture error details
            refresh=True,
            var={
                "github_sha": tf_github_sha,
                "github_actor": tf_github_actor,
                "setup_name": tf_setup_name,
                "github_org": tf_github_org,
                "Project": tf_github_org,
                "project": tf_github_org,
                "Environment": tf_github_org,
                "environment": tf_github_org,
                "github_repo": tf_github_repo,
                "triggering_env": tf_triggering_env,
                "timeout_secs": tf_timeout_secs,
            },
            raise_on_error=True,
        )
        # Log successful output for debugging
        if stdout:
            logging.info(f"Terraform apply stdout:\n{stdout}")
        if stderr:
            logging.warning(f"Terraform apply stderr:\n{stderr}")
    except Exception as e:
        # Provide detailed error information
        logging.error("=" * 80)
        logging.error("TERRAFORM APPLY FAILED")
        logging.error("=" * 80)
        logging.error(f"Error type: {type(e).__name__}")
        logging.error(f"Error message: {str(e)}")

        # Try to get the terraform command details
        try:
            if hasattr(e, "cmd"):
                logging.error(f"Failed command: {e.cmd}")
            if hasattr(e, "returncode"):
                logging.error(f"Return code: {e.returncode}")
            if hasattr(e, "stdout") and e.stdout:
                logging.error(f"STDOUT:\n{e.stdout}")
            if hasattr(e, "stderr") and e.stderr:
                logging.error(f"STDERR:\n{e.stderr}")
        except:
            pass

        logging.error("=" * 80)
        logging.error("Terraform setup details:")
        logging.error(f"  - Setup name: {tf_setup_name}")
        logging.error(f"  - GitHub org: {tf_github_org}")
        logging.error(f"  - GitHub repo: {tf_github_repo}")
        logging.error(f"  - GitHub SHA: {tf_github_sha}")
        logging.error(f"  - Triggering env: {tf_triggering_env}")
        logging.error(f"  - Timeout: {tf_timeout_secs}s")
        logging.error("=" * 80)

        # Re-raise the exception with more context
        raise

    infra_wait_secs = 60
    logging.warning(f"Infra ready wait... for {infra_wait_secs} secs")
    time.sleep(infra_wait_secs)
    return retrieve_tf_connection_vars(return_code, tf)


def retrieve_tf_connection_vars(return_code, tf):
    tf_output = tf.output()
    server_private_ip = tf_output["server_private_ip"]["value"][0]
    server_public_ip = tf_output["server_public_ip"]["value"][0]
    server_plaintext_port = 6379
    client_private_ip = tf_output["client_private_ip"]["value"][0]
    client_public_ip = tf_output["client_public_ip"]["value"][0]
    username = "ubuntu"
    return (
        return_code,
        username,
        server_private_ip,
        server_public_ip,
        server_plaintext_port,
        client_private_ip,
        client_public_ip,
    )


def tf_output_or_none(tf_output, output_prop):
    res = None
    if output_prop in tf_output:
        res = tf_output[output_prop]["value"][0]
    return res


def extract_git_vars(path=None, github_url=None):
    github_org_name = None
    github_repo_name = None
    github_sha = None
    github_actor = None
    github_branch = None
    github_branch_detached = None
    try:
        if path is None:
            path = get_git_root(".")
        github_repo = Repo(path)
        if github_url is None:
            github_url = github_repo.remotes[0].config_reader.get("url")
        if "/" in github_url[-1:]:
            github_url = github_url[:-1]
        if "http" in github_url:
            github_org_name = github_url.split("/")[-2]
            github_repo_name = github_url.split("/")[-1].split(".")[0]
        else:
            github_url = github_url.replace(".git", "")
            github_org_name = github_url.split(":")[1].split("/")[0]
            github_repo_name = github_url.split(":")[1].split("/")[1]
        github_sha = github_repo.head.object.hexsha
        github_branch = None
        github_branch_detached = False
        try:
            github_branch = github_repo.active_branch
        except TypeError as e:
            logging.debug(
                "Unable to detected github_branch. caught the following error: {}".format(
                    e.__str__()
                )
            )
            github_branch_detached = True

        github_actor = None
        try:
            github_actor = github_repo.config_reader().get_value("user", "name")
        except configparser.NoSectionError as e:
            logging.debug(
                "Unable to detected github_actor. caught the following error: {}".format(
                    e.__str__()
                )
            )
            github_branch_detached = True
    except git.exc.InvalidGitRepositoryError as e:
        logging.debug(
            "Unable to fill git vars. caught the following error: {}".format(
                e.__str__()
            )
        )
        github_branch_detached = True
    return (
        github_org_name,
        github_repo_name,
        github_sha,
        github_actor,
        github_branch,
        github_branch_detached,
    )


def validate_result_expectations(
    benchmark_config, results_dict, result, expectations_key="kpis"
):
    for expectation in benchmark_config[expectations_key]:
        for comparison_mode, rules in expectation.items():
            for jsonpath, expected_value in rules.items():
                try:
                    jsonpath_expr = parse(jsonpath)
                except Exception:
                    pass
                finally:
                    r = jsonpath_expr.find(results_dict)
                    if len(r) > 0:
                        actual_value = float(r[0].value)
                        expected_value = float(expected_value)
                        if comparison_mode == "eq":
                            if actual_value != expected_value:
                                result &= False
                                logging.error(
                                    "Condition on {} {} {} {} is False. Failing test expectations".format(
                                        jsonpath,
                                        actual_value,
                                        comparison_mode,
                                        expected_value,
                                    )
                                )
                            else:
                                logging.info(
                                    "Condition on {} {} {} {} is True.".format(
                                        jsonpath,
                                        actual_value,
                                        comparison_mode,
                                        expected_value,
                                    )
                                )
                        if comparison_mode == "le":
                            if actual_value > expected_value:
                                result &= False
                                logging.error(
                                    "Condition on {} {} {} {} is False. Failing test expectations".format(
                                        jsonpath,
                                        actual_value,
                                        comparison_mode,
                                        expected_value,
                                    )
                                )
                            else:
                                logging.info(
                                    "Condition on {} {} {} {} is True.".format(
                                        jsonpath,
                                        actual_value,
                                        comparison_mode,
                                        expected_value,
                                    )
                                )
                        if comparison_mode == "ge":
                            if actual_value < expected_value:
                                result &= False
                                logging.error(
                                    "Condition on {} {} {} {} is False. Failing test expectations".format(
                                        jsonpath,
                                        actual_value,
                                        comparison_mode,
                                        expected_value,
                                    )
                                )
                            else:
                                logging.info(
                                    "Condition on {} {} {} {} is True.".format(
                                        jsonpath,
                                        actual_value,
                                        comparison_mode,
                                        expected_value,
                                    )
                                )
    return result


def check_and_fix_pem_str(ec2_private_pem: str):
    if "RSA" in ec2_private_pem:
        print("Detected RSA private key")
        pem_str = ec2_private_pem.replace("-----BEGIN RSA PRIVATE KEY-----", "")
        pem_str = pem_str.replace("-----END RSA PRIVATE KEY-----", "")
        pem_str = pem_str.replace(" ", "\n")
        pem_str = "-----BEGIN RSA PRIVATE KEY-----\n" + pem_str
        pem_str = pem_str + "-----END RSA PRIVATE KEY-----\n"
    if "OPENSSH" in ec2_private_pem:
        print("Detected OPENSSH private key")
        pem_str = ec2_private_pem.replace("-----BEGIN OPENSSH PRIVATE KEY-----", "")
        pem_str = pem_str.replace("-----END OPENSSH PRIVATE KEY-----", "")
        pem_str = pem_str.replace(" ", "\n")
        pem_str = "-----BEGIN OPENSSH PRIVATE KEY-----\n" + pem_str
        pem_str = pem_str + "-----END OPENSSH PRIVATE KEY-----\n"
        # remove any dangling whitespace
    pem_str = os.linesep.join([s for s in pem_str.splitlines() if s])
    # add a final newline
    pem_str = pem_str + "\n"
    return pem_str


def get_run_full_filename(
    start_time_str,
    deployment_type,
    github_org,
    github_repo,
    github_branch,
    test_name,
    github_sha,
):
    # Sanitize branch name: replace '/' with '-' so it can safely be used
    # in a flat filename (e.g. "feature/foo" -> "feature-foo").
    safe_branch = github_branch.replace("/", "-")
    benchmark_output_filename = (
        "{start_time_str}-{github_org}-{github_repo}-{github_branch}"
        "-{test_name}-{deployment_type}-{github_sha}.json".format(
            start_time_str=start_time_str,
            github_org=github_org,
            github_repo=github_repo,
            github_branch=safe_branch,
            test_name=test_name,
            deployment_type=deployment_type,
            github_sha=github_sha,
        )
    )
    return benchmark_output_filename


def fetch_remote_id_from_config(
    remote_setup_config,
):
    setup = None
    for remote_setup_property in remote_setup_config:
        if "setup" in remote_setup_property:
            setup = remote_setup_property["setup"]
    return setup


def fetch_remote_setup_git_url(git_url, temporary_dir=None, destroy=False):
    setup_type = None
    setup = None
    branch = "master"
    path = "/"
    # a plain repo URL (no /tree/<branch>/<path> suffix) is cloned as-is
    repo = git_url

    tree_pos = git_url.find("tree")
    if tree_pos > 0:
        repo = git_url[: tree_pos - 1]
        remaining = git_url[tree_pos + 5 :].split("/")
        if len(remaining) > 0:
            branch = remaining[0]
        if len(remaining) > 1:
            path = path + "/".join(remaining[1:])

    terraform_working_dir = common_tf(branch, path, repo, temporary_dir, destroy)
    return terraform_working_dir, setup_type, setup


def common_tf(branch, path, repo, temporary_dir=None, destroy=False):
    if temporary_dir is None:
        temporary_dir = tempfile.mkdtemp()
    if destroy is False:
        logging.info(
            "Fetching infrastructure definition from git repo {}/{} (branch={}). Using local dir {} to store state".format(
                repo, path, branch, temporary_dir
            )
        )
        git.Repo.clone_from(repo, temporary_dir, branch=branch, depth=1)
    terraform_working_dir = temporary_dir + path
    return terraform_working_dir


def check_remote_setup_spot_instance(
    remote_setup_config,
):
    logging.info(f"Checking for spot instance config within... {remote_setup_config}")
    spot_path = None
    contains_spot_instance = False
    for remote_setup_property in remote_setup_config:
        if "spot_instance" in remote_setup_property:
            spot_path = "/terraform/" + remote_setup_property["spot_instance"]
            contains_spot_instance = True
            logging.info(f"Detected spot instance config. Setup path: {spot_path}")

    return contains_spot_instance, spot_path


def fetch_remote_setup_from_config(
    remote_setup_config,
    repo="https://github.com/redis-performance/testing-infrastructure.git",
    branch="master",
    path=None,
    architecture=ARCH_X86,
):
    setup_type = "oss-standalone"
    logging.info(f"fetch_remote_setup_from_config, architecture={architecture}")
    setup = None
    if path is None:
        for remote_setup_property in remote_setup_config:
            if "type" in remote_setup_property:
                setup_type = remote_setup_property["type"]
            if "setup" in remote_setup_property:
                setup = remote_setup_property["setup"]
        # fetch terraform folder
        path = "/terraform/{}-{}".format(setup_type, setup)
    if architecture != ARCH_X86:
        logging.info(
            f"Checking if the architecture info is specified on the terraform path {path}"
        )
        if architecture == ARCH_ARM and ARCH_ARM not in path:
            logging.info(f"adding suffix '-{ARCH_ARM}' to {path}")
            path = f"{path}-{ARCH_ARM}"
        else:
            logging.info(f"'-{ARCH_ARM}' suffix already in {path}")
    terraform_working_dir = common_tf(branch, path, repo)

    return terraform_working_dir, setup_type, setup


def _prepare_timeseries_entries(time_series_dict: dict):
    """Resolve final key names and labels without touching the network.

    Two things the push has to settle before it can write, both of which used to
    happen inside the per-series round-trip loop:

    * labels whose value is None cannot be sent, so they are dropped here rather
      than failing the TS.CREATE.
    * an aarch64 series whose key does not already say so gets the architecture
      appended, so the two architectures do not share one series.
    """
    entries = []
    for timeseries_name, time_series in time_series_dict.items():
        final_labels = {}
        for label_name, value in time_series.get("labels", {}).items():
            if value is not None:
                final_labels[label_name] = value
            else:
                logging.warning(
                    f"The label {label_name} value was None. skipping it..."
                )
        time_series["labels"] = final_labels

        arch = final_labels.get("arch", "x86_64")
        if arch == "aarch64" and "aarch64" not in timeseries_name:
            original_timeseries_name = timeseries_name
            timeseries_name = f"{timeseries_name}/arch/{arch}"
            logging.warning(
                f"overriding key named {original_timeseries_name} given it does not "
                f"contain arch and it's not x86_64. new key={timeseries_name}"
            )
        entries.append((timeseries_name, time_series))
    return entries


def _is_missing_key_error(error):
    # TS.INFO on a key that does not exist; the wording has been stable across
    # RedisTimeSeries releases ("ERR TSDB: the key does not exist").
    return "does not exist" in str(error).lower()


def _is_already_exists_error(error):
    return "already exists" in str(error).lower()


def _normalize_ts_number(value):
    """Return a value redis-py will encode as the number it represents, or None.

    The pipeline packs every queued command before sending any of them, so a
    single value the encoder rejects (numpy.int64, Decimal, ...) would raise
    DataError and lose the whole push, where the old per-call path lost only that
    datapoint. Numeric types are therefore cast to plain int/float first. That
    also matters for float subclasses such as numpy.float64, which redis-py
    encodes with repr() -- "np.float64(1.5)" under numpy 2 -- and the server
    rejects. Strings are passed through for the server to parse, as before.
    bool and anything else non-numeric is refused, matching the DataError the
    encoder used to raise for those per datapoint.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (str, bytes)):
        return value
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real):
        return float(value)
    return None


def push_data_to_redistimeseries(rts, time_series_dict: dict, expire_msecs=0):
    """Write every series and datapoint in two round trips.

    This used to cost 2-4 round trips *per series*: EXISTS, then TS.INFO to
    compare labels or TS.CREATE, then one TS.ADD per datapoint, then an optional
    PEXPIRE -- all sequential. That is only cheap when the exporter is next to
    the database. Measured against a remote RedisTimeSeries at 108 ms RTT, one
    benchmark's 8 datapoints took 6.0 s in ~28 sequential round trips.

    The obstacle to batching was the conditional: you cannot pipeline
    "TS.CREATE only if it does not exist" because the decision needs the answer.
    So the work is split at the decision instead:

      1. one pipelined TS.INFO per series -- a missing key comes back as a
         ResponseError inside the results rather than raising, which is the same
         signal EXISTS was being spent on, so EXISTS is no longer needed.
      2. one pipeline carrying every TS.CREATE, TS.ALTER, TS.ADD and PEXPIRE.

    Two round trips total, independent of how many series there are.

    Error contract (the same one the per-series loop this replaces had; only
    the granularity differs, since a raise now happens per pipeline rather than
    part-way through the series):

    * returns (datapoint_errors, datapoint_inserts).
    * a socket timeout is logged and counted, not raised; every datapoint of
      the failed pipeline counts as an error. Unlike the single commands of
      the old loop, a pipeline is not retried on timeout: redis-py (4.x) only
      replays single commands under retry_on_timeout.
    * datasink-level failures -- ConnectionError and anything else execute()
      raises that is not a timeout -- propagate, so the caller decides whether
      the run fails.
    * a failed TS.INFO (other than "key does not exist"), TS.CREATE (other than
      "already exists"), TS.ALTER or PEXPIRE is raised, after the datapoints of
      the same pipeline have been counted and logged.
    * a TS.CREATE answered with "already exists" (a concurrent runner created
      the series between the two round trips) is benign: the labels of that
      series are reconciled with TS.INFO/TS.ALTER, as the old code did.
    * a rejected or unencodable datapoint costs only that datapoint.
    """
    datapoint_errors = 0
    datapoint_inserts = 0
    if rts is None or time_series_dict is None:
        return datapoint_errors, datapoint_inserts

    entries = _prepare_timeseries_entries(time_series_dict)
    if len(entries) == 0:
        return datapoint_errors, datapoint_inserts
    total_datapoints = sum(len(ts.get("data", {})) for _, ts in entries)

    # --- round trip 1: which series exist, and with which labels ---
    probe = rts.ts().pipeline(transaction=False)
    for timeseries_name, _ in entries:
        probe.info(timeseries_name)
    try:
        infos = probe.execute(raise_on_error=False)
    except redis.exceptions.TimeoutError as e:
        # raise_on_error=False only covers per-command ResponseErrors; transport
        # errors still raise out of execute(). The old per-series loop counted
        # timeouts and carried on, so do the same. Any other error (connection
        # refused/reset, ...) propagates, as it did before.
        logging.error(
            "Timeout while probing {} timeseries, no datapoints were pushed: "
            "{}".format(len(entries), e)
        )
        return total_datapoints, 0
    if len(infos) != len(entries):
        logging.error(
            "Probe returned {} results for {} series; skipping the push.".format(
                len(infos), len(entries)
            )
        )
        return total_datapoints, 0
    for (timeseries_name, _), info in zip(entries, infos):
        if isinstance(info, Exception) and not _is_missing_key_error(info):
            # e.g. WRONGTYPE, or the module is not loaded. The old code raised
            # here too (TS.INFO/TS.CREATE outside any handler).
            logging.error(
                "Error on TS.INFO for timeseries named {}: {}".format(
                    timeseries_name, info
                )
            )
            raise info

    # --- round trip 2: create or realign, then write every datapoint ---
    writer = rts.ts().pipeline(transaction=False)
    # what each queued command was, so a failure can be attributed and counted
    planned = []
    for (timeseries_name, time_series), info in zip(entries, infos):
        labels = time_series["labels"]
        if isinstance(info, Exception):
            logging.debug(
                "Creating timeseries named {} with labels {}".format(
                    timeseries_name, labels
                )
            )
            writer.create(timeseries_name, labels=labels, chunk_size=128)
            planned.append(("create", timeseries_name, time_series))
        else:
            existing_labels = dict(getattr(info, "labels", None) or {})
            if existing_labels != labels:
                logging.info(
                    "Given the labels don't match using TS.ALTER on {} to update "
                    "labels to {}".format(timeseries_name, labels)
                )
                writer.alter(timeseries_name, labels=labels)
                planned.append(("alter", timeseries_name, None))

        for timestamp, value in time_series.get("data", {}).items():
            normalized_value = _normalize_ts_number(value)
            if timestamp is None:
                # "*" is the auto-timestamp form. Passing the value where the
                # timestamp belongs, as this branch used to, drops the value
                # argument entirely and raises TypeError -- which the old
                # per-call handler did not catch.
                logging.warning("The provided timestamp is null. Using auto-ts")
                normalized_timestamp = "*"
            else:
                normalized_timestamp = _normalize_ts_number(timestamp)
            if normalized_value is None or normalized_timestamp is None:
                logging.warning(
                    "Skipping datapoint ({} : {}) in timeseries named {}: "
                    "timestamp or value is not numeric ({}, {}).".format(
                        timestamp,
                        value,
                        timeseries_name,
                        type(timestamp).__name__,
                        type(value).__name__,
                    )
                )
                datapoint_errors += 1
                continue
            writer.add(
                timeseries_name,
                normalized_timestamp,
                normalized_value,
                duplicate_policy="last",
            )
            planned.append(("add", timeseries_name, (timestamp, value)))

        if expire_msecs > 0:
            writer.pexpire(timeseries_name, expire_msecs)
            planned.append(("pexpire", timeseries_name, None))

    queued_adds = sum(1 for kind, _, _ in planned if kind == "add")
    try:
        results = writer.execute(raise_on_error=False)
    except redis.exceptions.TimeoutError as e:
        # transaction=False: some of the writes may well have been applied
        # before the reply timed out, so the outcome is unknown, not "nothing".
        logging.error(
            "Timeout while writing {} datapoint(s) across {} series; unknown how "
            "many were pushed: {}".format(queued_adds, len(entries), e)
        )
        return datapoint_errors + queued_adds, datapoint_inserts

    raced_creates = []
    first_fatal_error = None
    for (kind, timeseries_name, extra), result in zip(planned, results):
        if isinstance(result, Exception):
            if kind == "add":
                timestamp, value = extra
                logging.warning(
                    "Error while inserting datapoint ({} : {}) in timeseries "
                    "named {}. {}".format(
                        timestamp, value, timeseries_name, result.__str__()
                    )
                )
                datapoint_errors += 1
            elif kind == "create" and _is_already_exists_error(result):
                logging.debug(
                    "Timeseries named {} was created concurrently; checking "
                    "its labels.".format(timeseries_name)
                )
                raced_creates.append((timeseries_name, extra))
            else:
                logging.error(
                    "Error on TS.{} for timeseries named {}: {}".format(
                        kind.upper(), timeseries_name, result.__str__()
                    )
                )
                if first_fatal_error is None:
                    first_fatal_error = result
        elif kind == "add":
            datapoint_inserts += 1

    if len(results) != len(planned):
        # A truncated reply means commands we queued were never answered; count
        # those datapoints as errors so the push cannot look clean.
        unanswered_adds = sum(
            1 for kind, _, _ in planned[len(results) :] if kind == "add"
        )
        datapoint_errors += unanswered_adds
        logging.error(
            "Pipeline returned {} results for {} queued commands; {} datapoint(s) "
            "are unaccounted for.".format(len(results), len(planned), unanswered_adds)
        )

    logging.info(
        "Pushed {} datapoint(s) across {} series in 2 round trips ({} error(s), "
        "{} datapoint(s) in total).".format(
            datapoint_inserts, len(entries), datapoint_errors, total_datapoints
        )
    )

    # Benign create race: the key exists, but maybe not with our labels. Same
    # reconciliation the old "already exists" handler ran; costs a round trip
    # per raced series, which only happens when another runner raced us.
    for timeseries_name, time_series in raced_creates:
        check_rts_labels(rts, time_series, timeseries_name)

    if first_fatal_error is not None:
        # Unlike the old loop, the datapoints were already sent alongside the
        # failed command; for a failed TS.CREATE, TS.ADD will have auto-created
        # the series without labels. Raising keeps that from passing as clean.
        raise first_fatal_error

    return datapoint_errors, datapoint_inserts


def exporter_create_ts(rts, time_series, timeseries_name):
    updated_create = False
    final_labels = {}
    for label_name, value in time_series["labels"].items():
        if value is not None:
            final_labels[label_name] = value
        else:
            logging.warning(f"The label {label_name} value was None. skipping it...")

    time_series["labels"] = final_labels
    try:
        if rts.exists(timeseries_name):
            updated_create = check_rts_labels(rts, time_series, timeseries_name)
        else:
            logging.debug(
                "Creating timeseries named {} with labels {}".format(
                    timeseries_name, time_series["labels"]
                )
            )

            rts.ts().create(
                timeseries_name, labels=time_series["labels"], chunk_size=128
            )
            updated_create = True
    except redis.exceptions.DataError as e:
        logging.error(
            "While creating timeseries named {} with the following labels: {} this error ocurred: {}".format(
                timeseries_name, time_series["labels"], e.__str__()
            )
        )
        raise Exception(
            "While creating timeseries named {} with the following labels: {} this error ocurred: {}".format(
                timeseries_name, time_series["labels"], e.__str__()
            )
        )
    except redis.exceptions.ResponseError as e:
        if "already exists" in e.__str__():
            updated_create = check_rts_labels(rts, time_series, timeseries_name)
            pass
        else:
            logging.error(
                "While creating timeseries named {} with the following labels: {} this error ocurred: {}".format(
                    timeseries_name, time_series["labels"], e.__str__()
                )
            )
            raise
    return updated_create


def check_rts_labels(rts, time_series, timeseries_name):
    updated_create = False
    logging.debug(
        "Timeseries named {} already exists. Checking that the labels match.".format(
            timeseries_name
        )
    )
    set1 = set(time_series["labels"].items())
    set2 = set(rts.ts().info(timeseries_name).labels.items())
    if len(set1 - set2) > 0 or len(set2 - set1) > 0:
        logging.info(
            "Given the labels don't match using TS.ALTER on {} to update labels to {}".format(
                timeseries_name, time_series["labels"]
            )
        )
        updated_create = True
        rts.ts().alter(timeseries_name, labels=time_series["labels"])
    return updated_create


def extract_redisgraph_version_from_resultdict(results_dict: dict):
    version = None
    if "DBSpecificConfigs" in results_dict:
        if "RedisGraphVersion" in results_dict["DBSpecificConfigs"]:
            version = results_dict["DBSpecificConfigs"]["RedisGraphVersion"]
    return version


def extract_perversion_timeseries_from_results(
    datapoints_timestamp: int,
    metrics: list,
    results_dict: dict,
    project_version: str,
    tf_github_org: str,
    tf_github_repo: str,
    deployment_name: str,
    deployment_type: str,
    test_name: str,
    tf_triggering_env: str,
    metadata_tags={},
    build_variant_name=None,
    running_platform=None,
    testcase_metric_context_paths=[],
    tf_github_sha=None,
    arch=ARCH_X86,
):
    break_by_key = "version"
    break_by_str = "by.{}".format(break_by_key)
    (
        branch_time_series_dict,
        target_tables,
    ) = common_timeseries_extraction(
        break_by_key,
        break_by_str,
        datapoints_timestamp,
        deployment_name,
        deployment_type,
        metrics,
        project_version,
        results_dict,
        test_name,
        tf_github_org,
        tf_github_repo,
        tf_triggering_env,
        metadata_tags,
        build_variant_name,
        running_platform,
        testcase_metric_context_paths,
        tf_github_sha=tf_github_sha,
        arch=arch,
    )
    return True, branch_time_series_dict, target_tables


def common_timeseries_extraction(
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
    metadata_tags={},
    build_variant_name=None,
    running_platform=None,
    testcase_metric_context_paths=[],
    tf_github_sha=None,
    arch=ARCH_X86,
):
    time_series_dict = {}
    target_tables = {}
    cleaned_metrics_arr = extract_results_table(metrics, results_dict)
    for cleaned_metric in cleaned_metrics_arr:
        metric_jsonpath = cleaned_metric[0]
        metric_context_path = cleaned_metric[1]
        metric_name = cleaned_metric[2]
        metric_value = cleaned_metric[3]
        test_case_targets_dict = cleaned_metric[4]
        use_metric_context_path = cleaned_metric[5]

        target_table_keyname, target_table_dict = from_metric_kv_to_timeserie(
            break_by_key,
            break_by_str,
            break_by_value,
            build_variant_name,
            datapoints_timestamp,
            deployment_name,
            deployment_type,
            metadata_tags,
            metric_context_path,
            metric_jsonpath,
            metric_name,
            metric_value,
            running_platform,
            test_case_targets_dict,
            test_name,
            testcase_metric_context_paths,
            tf_github_org,
            tf_github_repo,
            tf_triggering_env,
            time_series_dict,
            use_metric_context_path,
            tf_github_sha=tf_github_sha,
            arch=arch,
        )
        target_tables[target_table_keyname] = target_table_dict

    return time_series_dict, target_tables


def from_metric_kv_to_timeserie(
    break_by_key,
    break_by_str,
    break_by_value,
    build_variant_name,
    datapoints_timestamp,
    deployment_name,
    deployment_type,
    metadata_tags,
    metric_context_path,
    metric_jsonpath,
    metric_name,
    metric_value,
    running_platform,
    test_case_targets_dict,
    test_name,
    testcase_metric_context_paths,
    tf_github_org,
    tf_github_repo,
    tf_triggering_env,
    time_series_dict,
    use_metric_context_path,
    tf_github_sha=None,
    arch=ARCH_X86,
):
    timeserie_tags, ts_name = get_ts_tags_and_name(
        break_by_key,
        break_by_str,
        break_by_value,
        build_variant_name,
        deployment_name,
        deployment_type,
        metadata_tags,
        metric_context_path,
        metric_jsonpath,
        metric_name,
        running_platform,
        test_name,
        testcase_metric_context_paths,
        tf_github_org,
        tf_github_repo,
        tf_triggering_env,
        use_metric_context_path,
        arch=arch,
        tf_github_sha=tf_github_sha,
    )
    time_series_dict[ts_name] = {
        "labels": timeserie_tags.copy(),
        "data": {datapoints_timestamp: metric_value},
    }
    original_ts_name = ts_name
    target_table_keyname = "target_tables:{triggering_env}:ci.benchmarks.redislabs/{break_by_key}/{break_by_str}/{tf_github_org}/{tf_github_repo}/{deployment_type}/{deployment_name}/{test_name}/{metric_name}".format(
        triggering_env=tf_triggering_env,
        break_by_key=break_by_key,
        break_by_str=break_by_str,
        tf_github_org=tf_github_org,
        tf_github_repo=tf_github_repo,
        deployment_name=deployment_name,
        deployment_type=deployment_type,
        test_name=test_name,
        metric_name=metric_name,
    )
    target_table_dict = {
        "test-case": test_name,
        "metric-name": metric_name,
        tf_github_repo: metric_value,
        "contains-target": False,
    }
    for target_name, target_value in test_case_targets_dict.items():
        target_table_dict["contains-target"] = True
        ts_name = original_ts_name + "/target/{}".format(target_name)
        timeserie_tags_target = timeserie_tags.copy()
        timeserie_tags_target["is_target"] = "true"
        timeserie_tags_target["{}+{}".format("target", break_by_key)] = "{} {}".format(
            break_by_value, target_name
        )
        time_series_dict[ts_name] = {
            "labels": timeserie_tags_target,
            "data": {datapoints_timestamp: target_value},
        }
        if "overallQuantiles" in metric_name:
            comparison_type = "(lower-better)"
        else:
            comparison_type = "(higher-better)"
        if comparison_type == "(higher-better)":
            target_value_pct = (
                (float(metric_value) / float(target_value)) - 1.0
            ) * 100.0
        else:
            target_value_pct = (
                (float(target_value) / float(metric_value)) - 1.0
            ) * 100.0

        target_value_pct_str = "{:.2f}".format(target_value_pct)

        target_table_dict[target_name] = target_value

        target_table_dict["{}:percent {}".format(target_name, comparison_type)] = (
            target_value_pct_str
        )
    return target_table_keyname, target_table_dict


def get_ts_tags_and_name(
    break_by_key,
    break_by_str,
    break_by_value,
    build_variant_name,
    deployment_name,
    deployment_type,
    metadata_tags,
    metric_context_path,
    metric_jsonpath,
    metric_name,
    running_platform,
    test_name,
    testcase_metric_context_paths,
    tf_github_org,
    tf_github_repo,
    tf_triggering_env,
    use_metric_context_path,
    arch=ARCH_X86,
    tf_github_sha=None,
):
    # prepare tags
    timeserie_tags = get_project_ts_tags(
        tf_github_org,
        tf_github_repo,
        deployment_name,
        deployment_type,
        tf_triggering_env,
        metadata_tags,
        build_variant_name,
        running_platform,
        tf_github_sha,
    )
    timeserie_tags[break_by_key] = break_by_value
    timeserie_tags["{}+{}".format("deployment_name", break_by_key)] = "{} {}".format(
        deployment_name, break_by_value
    )
    timeserie_tags[break_by_key] = break_by_value
    timeserie_tags["{}+{}".format("target", break_by_key)] = "{} {}".format(
        break_by_value, tf_github_repo
    )
    timeserie_tags["test_name"] = str(test_name)
    if build_variant_name is not None:
        timeserie_tags["test_name:build_variant"] = "{}:{}".format(
            test_name, build_variant_name
        )
    timeserie_tags["metric"] = str(metric_name)
    timeserie_tags["metric_name"] = metric_name
    timeserie_tags["arch"] = arch
    timeserie_tags["metric_context_path"] = metric_context_path
    if metric_context_path is not None:
        timeserie_tags["test_name:metric_context_path"] = "{}:{}".format(
            test_name, metric_context_path
        )
    timeserie_tags["metric_jsonpath"] = metric_jsonpath
    if metric_context_path not in testcase_metric_context_paths:
        testcase_metric_context_paths.append(metric_context_path)
    ts_name = get_ts_metric_name(
        break_by_str,
        break_by_value,
        tf_github_org,
        tf_github_repo,
        deployment_name,
        deployment_type,
        test_name,
        tf_triggering_env,
        metric_name,
        metric_context_path,
        use_metric_context_path,
        build_variant_name,
        running_platform,
        arch,
    )
    return timeserie_tags, ts_name


def get_project_ts_tags(
    tf_github_org: str,
    tf_github_repo: str,
    deployment_name: str,
    deployment_type: str,
    tf_triggering_env: str,
    metadata_tags={},
    build_variant_name=None,
    running_platform=None,
    tf_github_sha=None,
):
    tags = {
        "github_org": tf_github_org,
        "github_repo": tf_github_repo,
        "Project": tf_github_org,
        "project": tf_github_org,
        "Environment": tf_github_org,
        "environment": tf_github_org,
        "github_org/github_repo": "{}/{}".format(tf_github_org, tf_github_repo),
        "deployment_type": deployment_type,
        "deployment_name": deployment_name,
        "triggering_env": tf_triggering_env,
    }
    if build_variant_name is not None:
        tags["build_variant"] = build_variant_name
    if running_platform is not None:
        tags["running_platform"] = running_platform
    if tf_github_sha:
        tags["github_sha"] = str(tf_github_sha)
    for k, v in metadata_tags.items():
        tags[k] = str(v)
    return tags


def extract_perbranch_timeseries_from_results(
    datapoints_timestamp: int,
    metrics: list,
    results_dict: dict,
    tf_github_branch: str,
    tf_github_org: str,
    tf_github_repo: str,
    deployment_name: str,
    deployment_type: str,
    test_name: str,
    tf_triggering_env: str,
    metadata_tags={},
    build_variant_name=None,
    running_platform=None,
    testcase_metric_context_paths=[],
    tf_github_sha=None,
    arch=ARCH_X86,
):
    break_by_key = "branch"
    break_by_str = "by.{}".format(break_by_key)
    branch_time_series_dict, target_tables = common_timeseries_extraction(
        break_by_key,
        break_by_str,
        datapoints_timestamp,
        deployment_name,
        deployment_type,
        metrics,
        tf_github_branch,
        results_dict,
        test_name,
        tf_github_org,
        tf_github_repo,
        tf_triggering_env,
        metadata_tags,
        build_variant_name,
        running_platform,
        testcase_metric_context_paths,
        tf_github_sha=tf_github_sha,
        arch=arch,
    )
    return True, branch_time_series_dict, target_tables


def extract_perhash_timeseries_from_results(
    datapoints_timestamp: int,
    metrics: list,
    results_dict: dict,
    tf_github_sha: str,
    tf_github_org: str,
    tf_github_repo: str,
    deployment_name: str,
    deployment_type: str,
    test_name: str,
    tf_triggering_env: str,
    metadata_tags={},
    build_variant_name=None,
    running_platform=None,
    testcase_metric_context_paths=[],
    arch=ARCH_X86,
):
    break_by_key = "hash"
    break_by_str = "by.{}".format(break_by_key)
    hash_time_series_dict, target_tables = common_timeseries_extraction(
        break_by_key,
        break_by_str,
        datapoints_timestamp,
        deployment_name,
        deployment_type,
        metrics,
        tf_github_sha,
        results_dict,
        test_name,
        tf_github_org,
        tf_github_repo,
        tf_triggering_env,
        metadata_tags,
        build_variant_name,
        running_platform,
        testcase_metric_context_paths,
        tf_github_sha=tf_github_sha,
        arch=arch,
    )
    return True, hash_time_series_dict, target_tables


def get_overall_dashboard_keynames(
    tf_github_org,
    tf_github_repo,
    tf_triggering_env,
    build_variant_name=None,
    running_platform=None,
    test_name=None,
):
    build_variant_str = ""
    if build_variant_name is not None:
        build_variant_str = "/{}".format(build_variant_name)
    running_platform_str = ""
    if running_platform is not None:
        running_platform_str = "/{}".format(running_platform)
    sprefix = (
        "ci.benchmarks.redislabs/"
        + "{triggering_env}/{github_org}/{github_repo}".format(
            triggering_env=tf_triggering_env,
            github_org=tf_github_org,
            github_repo=tf_github_repo,
        )
    )
    testcases_setname = "{}:testcases".format(sprefix)
    deployment_name_setname = "{}:deployment_names".format(sprefix)
    project_archs_setname = "{}:archs".format(sprefix)
    project_oss_setname = "{}:oss".format(sprefix)
    project_branches_setname = "{}:branches".format(sprefix)
    project_versions_setname = "{}:versions".format(sprefix)
    project_compilers_setname = "{}:compilers".format(sprefix)
    running_platforms_setname = "{}:platforms".format(sprefix)
    build_variant_setname = "{}:build_variants".format(sprefix)
    build_variant_prefix = "{sprefix}{build_variant_str}".format(
        sprefix=sprefix,
        build_variant_str=build_variant_str,
    )
    prefix = "{build_variant_prefix}{running_platform_str}".format(
        build_variant_prefix=build_variant_prefix,
        running_platform_str=running_platform_str,
    )
    tsname_project_total_success = "{}:total_success".format(
        prefix,
    )
    tsname_project_total_failures = "{}:total_failures".format(
        prefix,
    )
    testcases_metric_context_path_setname = ""
    if test_name is not None:
        testcases_metric_context_path_setname = (
            "{testcases_setname}:metric_context_path:{test_name}".format(
                testcases_setname=testcases_setname, test_name=test_name
            )
        )
    testcases_and_metric_context_path_setname = (
        "{testcases_setname}_AND_metric_context_path".format(
            testcases_setname=testcases_setname
        )
    )
    return (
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
    )


def check_ec2_env():
    status = True
    error_message = ""
    if EC2_ACCESS_KEY is None or EC2_ACCESS_KEY == "":
        error_message = "missing required AWS_ACCESS_KEY_ID env variable"
        status = False

    if EC2_REGION is None or EC2_REGION == "":
        error_message = "missing required AWS_DEFAULT_REGION env variable"
        status = False

    if EC2_SECRET_KEY is None or EC2_SECRET_KEY == "":
        error_message = "missing required AWS_SECRET_ACCESS_KEY env variable"
        status = False

    if status is False:
        logging.error(error_message)

    return status, error_message


def perform_connectivity_test(redis_conns, test_description=""):
    """Perform PING test on all Redis connections"""
    logging.info(f"🔍 Performing connectivity test: {test_description}")

    success_count = 0
    total_count = len(redis_conns)

    for i, conn in enumerate(redis_conns):
        try:
            result = conn.ping()
            if result:
                logging.info(f"✅ Connection {i}: PING successful")
                success_count += 1
            else:
                logging.error(f"❌ Connection {i}: PING returned False")
        except Exception as e:
            logging.error(f"❌ Connection {i}: PING failed - {e}")

    if success_count == total_count:
        logging.info(f"🎉 All {total_count} connectivity tests passed!")
        return True
    else:
        logging.error(
            f"💥 {total_count - success_count}/{total_count} connectivity tests failed!"
        )
        return False
