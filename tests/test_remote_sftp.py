#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
"""Tests for the paramiko SFTP helpers that replaced pysftp.

pysftp imports paramiko.DSSKey, which paramiko 4.0 removed, so SFTP now runs
over a paramiko SSHClient opened by connect_remote_ssh. These tests pin the
pysftp-compatible semantics (exists/put/stat, return values) and that every
SFTP channel and SSH connection is closed, also on failure.
"""
import errno
from unittest.mock import MagicMock, patch

import pytest

from redisbench_admin.utils import remote as remote_module
from redisbench_admin.utils.remote import (
    copy_file_to_remote_setup,
    open_remote_sftp,
    remote_file_exists,
    view_bar_simple,
)


@pytest.fixture
def ssh_client():
    client = MagicMock()
    with patch.object(
        remote_module, "connect_remote_ssh", return_value=client
    ) as mocked_connect:
        yield client, mocked_connect


def test_open_remote_sftp_connects_without_nested_retries(ssh_client):
    client, mocked_connect = ssh_client
    with open_remote_sftp("1.2.3.4", "ubuntu", "key.pem", port=2222) as sftp:
        assert sftp is client.open_sftp.return_value
    mocked_connect.assert_called_once_with(
        2222, "key.pem", "1.2.3.4", "ubuntu", max_retries=0
    )
    sftp.close.assert_called_once_with()
    client.close.assert_called_once_with()


def test_open_remote_sftp_closes_everything_when_body_fails(ssh_client):
    client, _ = ssh_client
    with pytest.raises(EOFError):
        with open_remote_sftp("1.2.3.4", "ubuntu", "key.pem"):
            raise EOFError("connection dropped")
    client.open_sftp.return_value.close.assert_called_once_with()
    client.close.assert_called_once_with()


def test_open_remote_sftp_closes_ssh_when_sftp_subsystem_fails(ssh_client):
    client, _ = ssh_client
    client.open_sftp.side_effect = remote_module.paramiko.SSHException(
        "subsystem request failed"
    )
    with pytest.raises(remote_module.paramiko.SSHException):
        with open_remote_sftp("1.2.3.4", "ubuntu", "key.pem"):
            pass
    client.close.assert_called_once_with()


@pytest.mark.parametrize(
    "stat_error",
    [
        FileNotFoundError(errno.ENOENT, "No such file"),
        PermissionError(errno.EACCES, "Permission denied"),
    ],
)
def test_remote_file_exists_reports_io_errors_as_missing(stat_error):
    sftp = MagicMock()
    sftp.stat.side_effect = stat_error
    assert remote_file_exists(sftp, "/tmp/f") is False


def test_remote_file_exists_true_when_stat_succeeds():
    sftp = MagicMock()
    assert remote_file_exists(sftp, "/tmp/f") is True
    sftp.stat.assert_called_once_with("/tmp/f")


def _stat(size=4, mode=0o100644):
    attrs = MagicMock()
    attrs.st_size = size
    attrs.st_mode = mode
    return attrs


def test_copy_uploads_missing_remote_file(ssh_client, tmp_path):
    client, mocked_connect = ssh_client
    sftp = client.open_sftp.return_value
    sftp.stat.side_effect = [FileNotFoundError(errno.ENOENT, "missing"), _stat()]
    local = tmp_path / "module.so"
    local.write_bytes(b"data")

    res = copy_file_to_remote_setup(
        "1.2.3.4", "ubuntu", "key.pem", str(local), "/tmp/module.so", port=2222
    )

    assert res is True
    mocked_connect.assert_called_once_with(
        2222, "key.pem", "1.2.3.4", "ubuntu", max_retries=0
    )
    sftp.put.assert_called_once_with(
        str(local), "/tmp/module.so", callback=view_bar_simple
    )
    sftp.close.assert_called_once_with()
    client.close.assert_called_once_with()


def test_copy_skips_existing_remote_file(ssh_client, tmp_path):
    client, _ = ssh_client
    sftp = client.open_sftp.return_value
    sftp.stat.return_value = _stat()
    (tmp_path / "module.so").write_bytes(b"data")

    res = copy_file_to_remote_setup(
        "1.2.3.4",
        "ubuntu",
        "key.pem",
        "module.so",
        "/tmp/module.so",
        dirname=str(tmp_path),
    )

    assert res is True
    sftp.put.assert_not_called()
    client.close.assert_called_once_with()


def test_copy_closes_connection_when_upload_fails(ssh_client, tmp_path):
    client, _ = ssh_client
    sftp = client.open_sftp.return_value
    sftp.stat.side_effect = FileNotFoundError(errno.ENOENT, "missing")
    sftp.put.side_effect = EOFError("connection dropped")
    local = tmp_path / "module.so"
    local.write_bytes(b"data")

    with pytest.raises(EOFError):
        copy_file_to_remote_setup(
            "1.2.3.4", "ubuntu", "key.pem", str(local), "/tmp/module.so"
        )
    sftp.close.assert_called_once_with()
    client.close.assert_called_once_with()


def test_copy_missing_local_file_raises_without_connecting(ssh_client, tmp_path):
    _, mocked_connect = ssh_client
    with pytest.raises(Exception, match="does not exists"):
        copy_file_to_remote_setup(
            "1.2.3.4", "ubuntu", "key.pem", str(tmp_path / "nope"), "/tmp/nope"
        )
    mocked_connect.assert_not_called()


def test_copy_missing_local_file_can_continue(ssh_client, tmp_path):
    _, mocked_connect = ssh_client
    res = copy_file_to_remote_setup(
        "1.2.3.4",
        "ubuntu",
        "key.pem",
        str(tmp_path / "nope"),
        "/tmp/nope",
        continue_on_module_check_error=True,
    )
    assert res is False
    mocked_connect.assert_not_called()
