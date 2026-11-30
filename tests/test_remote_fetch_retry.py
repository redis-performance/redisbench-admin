#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
"""Tests for the retry/backoff behavior of fetch_file_from_remote_setup.

A transient SSH/SFTP connection failure (dropped packet, momentary network
blip) on an otherwise-healthy remote host used to be fatal on the first
attempt. These tests cover the retry-then-succeed and give-up-after-max-
retries paths.
"""
from unittest.mock import MagicMock, call, patch

import paramiko
import pytest

from redisbench_admin.utils.remote import fetch_file_from_remote_setup, view_bar_simple


def _mock_ssh_client():
    client = MagicMock()
    client.open_sftp.return_value.get.return_value = None
    return client


def _fetch(**kwargs):
    fetch_file_from_remote_setup(
        "1.2.3.4", "ubuntu", "/tmp/key.pem", "local.out", "/tmp/remote.out", **kwargs
    )


def test_fetch_succeeds_on_first_attempt_without_retry():
    client = _mock_ssh_client()
    sftp = client.open_sftp.return_value
    with patch(
        "redisbench_admin.utils.remote.connect_remote_ssh", return_value=client
    ) as mocked_connect, patch(
        "redisbench_admin.utils.remote.time.sleep"
    ) as mocked_sleep:
        _fetch()

    # the outer fetch loop owns the retry policy: no nested connect retries
    mocked_connect.assert_called_once_with(
        22, "/tmp/key.pem", "1.2.3.4", "ubuntu", max_retries=0
    )
    sftp.get.assert_called_once_with(
        "/tmp/remote.out", "local.out", callback=view_bar_simple
    )
    sftp.close.assert_called_once_with()
    client.close.assert_called_once_with()
    mocked_sleep.assert_not_called()


def test_fetch_uses_given_ssh_port():
    client = _mock_ssh_client()
    with patch(
        "redisbench_admin.utils.remote.connect_remote_ssh", return_value=client
    ) as mocked_connect:
        _fetch(port=2222)

    mocked_connect.assert_called_once_with(
        2222, "/tmp/key.pem", "1.2.3.4", "ubuntu", max_retries=0
    )


def test_fetch_retries_on_transient_error_then_succeeds():
    client = _mock_ssh_client()
    with patch(
        "redisbench_admin.utils.remote.connect_remote_ssh",
        side_effect=[
            paramiko.SSHException("Error reading SSH protocol banner"),
            client,
        ],
    ) as mocked_connect, patch(
        "redisbench_admin.utils.remote.time.sleep"
    ) as mocked_sleep:
        _fetch(max_retries=3)

    assert mocked_connect.call_count == 2
    client.open_sftp.return_value.get.assert_called_once()
    mocked_sleep.assert_called_once_with(1)  # 2**0 backoff on first retry


def test_fetch_retries_transfer_failure_on_a_new_connection():
    # a connection dropped mid-transfer is retried on a fresh connection,
    # and the broken one is closed rather than leaked
    broken = _mock_ssh_client()
    broken.open_sftp.return_value.get.side_effect = EOFError("connection dropped")
    healthy = _mock_ssh_client()
    with patch(
        "redisbench_admin.utils.remote.connect_remote_ssh",
        side_effect=[broken, healthy],
    ), patch("redisbench_admin.utils.remote.time.sleep") as mocked_sleep:
        _fetch(max_retries=3)

    broken.open_sftp.return_value.close.assert_called_once_with()
    broken.close.assert_called_once_with()
    healthy.open_sftp.return_value.get.assert_called_once()
    healthy.close.assert_called_once_with()
    mocked_sleep.assert_called_once_with(1)


def test_fetch_gives_up_after_max_retries_and_reraises():
    with patch(
        "redisbench_admin.utils.remote.connect_remote_ssh",
        side_effect=EOFError("connection dropped"),
    ) as mocked_connect, patch(
        "redisbench_admin.utils.remote.time.sleep"
    ) as mocked_sleep:
        with pytest.raises(EOFError):
            _fetch(max_retries=2)

    # 1 initial attempt + 2 retries = 3 total attempts.
    assert mocked_connect.call_count == 3
    assert mocked_sleep.call_args_list == [call(1), call(2)]


def test_fetch_does_not_retry_on_non_transient_error():
    with patch(
        "redisbench_admin.utils.remote.connect_remote_ssh",
        side_effect=ValueError("not a transient/network error"),
    ) as mocked_connect, patch(
        "redisbench_admin.utils.remote.time.sleep"
    ) as mocked_sleep:
        with pytest.raises(ValueError):
            _fetch(max_retries=3)

    mocked_connect.assert_called_once()
    mocked_sleep.assert_not_called()
