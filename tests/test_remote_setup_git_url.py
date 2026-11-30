#  BSD 3-Clause License
#
#  Copyright (c) 2021., Redis Labs Modules
#  All rights reserved.
#
"""Tests for fetch_remote_setup_git_url URL parsing.

A git URL without a /tree/<branch>/<path> suffix used to leave `repo`
unbound and raise UnboundLocalError (CodeQL alert #196). The clone itself
is mocked so no network access is needed.
"""
from unittest.mock import patch

from redisbench_admin.utils.remote import fetch_remote_setup_git_url


def test_fetch_remote_setup_git_url_without_tree_clones_whole_repo(tmp_path):
    git_url = "https://github.com/redis-performance/testing-infrastructure"
    with patch("redisbench_admin.utils.remote.git.Repo.clone_from") as clone:
        working_dir, setup_type, setup = fetch_remote_setup_git_url(
            git_url, str(tmp_path)
        )
    clone.assert_called_once_with(git_url, str(tmp_path), branch="master", depth=1)
    assert working_dir == str(tmp_path) + "/"
    assert setup_type is None
    assert setup is None


def test_fetch_remote_setup_git_url_with_tree_branch_and_path(tmp_path):
    git_url = (
        "https://github.com/redis-performance/testing-infrastructure"
        "/tree/main/terraform/oss-standalone"
    )
    with patch("redisbench_admin.utils.remote.git.Repo.clone_from") as clone:
        working_dir, _, _ = fetch_remote_setup_git_url(git_url, str(tmp_path))
    clone.assert_called_once_with(
        "https://github.com/redis-performance/testing-infrastructure",
        str(tmp_path),
        branch="main",
        depth=1,
    )
    assert working_dir == str(tmp_path) + "/terraform/oss-standalone"


def test_fetch_remote_setup_git_url_without_tree_destroy_skips_clone(tmp_path):
    git_url = "https://github.com/redis-performance/testing-infrastructure"
    with patch("redisbench_admin.utils.remote.git.Repo.clone_from") as clone:
        working_dir, _, _ = fetch_remote_setup_git_url(
            git_url, str(tmp_path), destroy=True
        )
    clone.assert_not_called()
    assert working_dir == str(tmp_path) + "/"
