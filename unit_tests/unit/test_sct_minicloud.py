# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB
"""Tests for the `sct.py minicloud preflight|up|down|reclaim` command group."""

import json
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner

from sct_minicloud import minicloud_group
from sdcm.utils.minicloud import host
from sdcm.utils.minicloud.config import MinicloudConfig, MinicloudError
from sdcm.utils.minicloud.manager import MinicloudManager


@pytest.fixture
def config_file(tmp_path):
    path = tmp_path / "test.yaml"
    path.write_text("n_db_nodes: 1\n")
    return str(path)


@pytest.fixture
def minicloud_config(tmp_path):
    return MinicloudConfig(
        port=5001,
        container_name="mc-test",
        state_dir=str(tmp_path / "state"),
        lock_guest_memory=False,
        native=False,
    )


@pytest.fixture
def load_config(minicloud_config):
    params = MagicMock(name="params")
    with patch("sct_minicloud._load_config", return_value=(params, minicloud_config)) as load:
        load.params = params
        yield load


@pytest.fixture
def check_host():
    with patch.object(host, "check_host", return_value=host.HostReport()) as check:
        yield check


def _invoke(*args):
    return CliRunner().invoke(minicloud_group, list(args))


def test_preflight_without_config_runs_only_the_host_checks(check_host, load_config):
    check_host.return_value = host.HostReport(failures=["/dev/kvm is missing"])

    result = _invoke("preflight", "--json")

    assert result.exit_code == 1
    assert json.loads(result.output) == {"ok": False, "failures": ["/dev/kvm is missing"], "warnings": []}
    check_host.assert_called_once_with(
        port=host.DEFAULT_PORT, container_name=None, min_home_gib=80, min_workspace_gib=20, lock_guest_memory=None
    )
    load_config.assert_not_called()


def test_preflight_with_config_adds_the_memory_budget_failure(check_host, load_config, config_file):
    with patch.object(MinicloudManager, "preflight_check", side_effect=MinicloudError("3 guests need 12 GiB")) as gate:
        result = _invoke("preflight", "-b", "gce", "-c", config_file, "--json")

    assert result.exit_code == 1
    assert json.loads(result.output)["failures"] == ["3 guests need 12 GiB"]
    load_config.assert_called_once_with("gce", (config_file,))
    gate.assert_called_once_with(params=load_config.params)
    check_host.assert_called_once_with(
        port=5001, container_name="mc-test", min_home_gib=80, min_workspace_gib=20, lock_guest_memory=False
    )


def test_preflight_dry_run_checks_nothing(check_host, load_config, config_file):
    result = _invoke("preflight", "-c", config_file, "--dry-run", "--json")

    assert result.exit_code == 0
    assert json.loads(result.output) == {
        "dry_run": True,
        "checks": [*host.PREFLIGHT_CHECKS, "sizing", "overlay", "aws-credentials"],
    }
    check_host.assert_not_called()
    load_config.assert_not_called()


@pytest.fixture
def manager_calls():
    with (
        patch("sct_minicloud.add_file_logger"),
        patch.object(MinicloudManager, "preflight_check") as preflight,
        patch.object(MinicloudManager, "start") as start,
        patch.object(MinicloudManager, "prepare_regions") as regions,
        patch.object(MinicloudManager, "prepare_gce_network") as gce_network,
    ):
        yield {"preflight": preflight, "start": start, "regions": regions, "gce_network": gce_network}


@pytest.mark.parametrize(
    "backend, prepared, skipped",
    [
        pytest.param("aws", "regions", "gce_network", id="aws"),
        pytest.param("gce", "gce_network", "regions", id="gce"),
    ],
)
def test_up_starts_minicloud_and_prepares_the_backend(
    load_config, manager_calls, config_file, backend, prepared, skipped
):  # noqa: PLR0913
    result = _invoke("up", "-b", backend, "-c", config_file, "--json")

    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["endpoint"] == "http://localhost:5001"
    manager_calls["preflight"].assert_called_once_with(params=load_config.params, enforce_overlay=True)
    manager_calls["start"].assert_called_once_with()
    manager_calls[prepared].assert_called_once_with()
    manager_calls[skipped].assert_not_called()


def test_up_without_config_does_not_enforce_the_overlay(load_config, manager_calls):
    result = _invoke("up")

    assert result.exit_code == 0, result.output
    manager_calls["preflight"].assert_called_once_with(params=load_config.params, enforce_overlay=False)


def test_up_dry_run_starts_nothing(load_config, manager_calls, config_file):
    result = _invoke("up", "-c", config_file, "--dry-run", "--json")

    assert result.exit_code == 0, result.output
    output = json.loads(result.output)
    assert output["dry_run"] is True
    assert output["container"] == "mc-test"
    manager_calls["preflight"].assert_not_called()
    manager_calls["start"].assert_not_called()


@pytest.mark.parametrize(
    "with_config, container_name",
    [pytest.param(True, "mc-test", id="config"), pytest.param(False, None, id="no-config")],
)
def test_down_takes_the_container_name_from_the_config(load_config, config_file, with_config, container_name):
    args = ["down", "--keep", "--dry-run", "--json", *(["-c", config_file] if with_config else [])]
    with patch.object(host, "down", return_value={"action": "keep"}) as down:
        result = _invoke(*args)

    assert result.exit_code == 0, result.output
    down.assert_called_once_with(container_name=container_name, logs_dir="minicloud-logs", keep=True, dry_run=True)


def test_reclaim_takes_the_state_dir_from_the_config(load_config, config_file, minicloud_config):
    with patch.object(host, "reclaim", return_value={"targets": []}) as reclaim:
        result = _invoke("reclaim", "-c", config_file, "--at-end", "--keep-days", "1", "--json")

    assert result.exit_code == 0, result.output
    reclaim.assert_called_once_with(
        state_dir=minicloud_config.state_dir,
        container_name="mc-test",
        at_end=True,
        keep_days=1,
        keep_image_days=14,
        max_image_cache_gib=10,
        dry_run=False,
    )
