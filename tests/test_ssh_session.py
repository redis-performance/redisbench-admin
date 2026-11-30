#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
"""Key type handling of SSHSession under paramiko >= 4 (no DSSKey)."""
import io
from unittest.mock import MagicMock, patch

import pytest

from redisbench_admin.utils import ssh as ssh_module


@pytest.fixture
def transport():
    t = MagicMock()
    with patch.object(ssh_module.socket, "socket"), patch.object(
        ssh_module.paramiko, "Transport", return_value=t
    ), patch.object(ssh_module.paramiko.SFTPClient, "from_transport"):
        yield t


def test_rsa_pem_key_authenticates_with_rsakey(transport):
    key_file = io.StringIO("-----BEGIN RSA PRIVATE KEY-----\nabc\n")
    with patch.object(
        ssh_module.paramiko.RSAKey, "from_private_key", return_value="pkey"
    ) as from_private_key:
        ssh_module.SSHSession("host", "ubuntu", key_file=key_file)
    from_private_key.assert_called_once_with(key_file)
    transport.auth_publickey.assert_called_once_with("ubuntu", "pkey")


def test_dsa_key_is_rejected(transport):
    # DSA support (paramiko.DSSKey) was removed in paramiko 4.0
    key_file = io.StringIO("-----BEGIN DSA PRIVATE KEY-----\nabc\n")
    with pytest.raises(Exception, match="Can't identify key type"):
        ssh_module.SSHSession("host", "ubuntu", key_file=key_file)
    transport.auth_publickey.assert_not_called()
