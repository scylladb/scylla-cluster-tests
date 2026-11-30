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

"""`lab_hosts`: the Jenkins agents a lab run holds per role, and `sct.py get-lab-hosts`."""

import json

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError

import sct
from sdcm.sct_config import config as sct_config
from sdcm.sct_config.types import LabHosts

SPEC_EXAMPLE = {
    "db": [{"label": "lab-baremetal", "count": 3}],
    "loader": ["runner", {"label": "lab-baremetal"}],
    "monitor": ["runner"],
}


@pytest.fixture
def cli(monkeypatch):
    """Invoke `get-lab-hosts` without the file logger, which needs sct.py run as `__main__`."""
    monkeypatch.setattr(sct, "add_file_logger", lambda: None)
    return lambda *args: CliRunner().invoke(sct.get_lab_hosts, [*args, "-b", "baremetal"])


def _lab_config(tmp_path, monkeypatch, **overrides) -> str:
    """Write a lab overlay as in the spec and point SCT at it; return its path."""
    conf = {
        "cluster_backend": "baremetal",
        "n_db_nodes": 3,
        "n_loaders": 2,
        "n_monitor_nodes": 1,
        "use_preinstalled_scylla": True,
        "s3_baremetal_config": "lab-test",
        "lab_hosts": SPEC_EXAMPLE,
    } | overrides
    path = tmp_path / "lab.yaml"
    path.write_text(yaml.safe_dump(conf))
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", conf["cluster_backend"])
    monkeypatch.setenv("SCT_CONFIG_FILES", str(path))
    return str(path)


def test_entries_give_one_entry_per_host():
    assert LabHosts(**SPEC_EXAMPLE).entries() == {
        "db": ["lab-baremetal#db1", "lab-baremetal#db2", "lab-baremetal#db3"],
        "loader": ["runner", "lab-baremetal#loader1"],
        "monitor": ["runner"],
    }


def test_node_names_stay_as_written_in_every_role():
    hosts = LabHosts(db=["minipc5"], loader=["runner", "mini-spider1"], monitor=["runner", "mini-spider1"])
    assert hosts.entries() == {
        "db": ["minipc5"],
        "loader": ["runner", "mini-spider1"],
        "monitor": ["runner", "mini-spider1"],
    }


def test_node_name_repeated_in_one_role_is_rejected():
    with pytest.raises(ValidationError, match=r"names \['minipc5'\] more than once"):
        LabHosts(db=["minipc5", "minipc5"], loader=["runner"])


def test_hash_in_an_entry_is_rejected():
    with pytest.raises(ValidationError, match="holds '#'"):
        LabHosts(db=["lab-baremetal#1"], loader=["runner"])
    with pytest.raises(ValidationError, match="holds '#'"):
        LabHosts(db=[{"label": "lab#x"}], loader=["runner"])


def test_misspelled_key_is_rejected():
    with pytest.raises(ValidationError, match="monitors"):
        LabHosts(db=["minipc5"], loader=["runner"], monitors=["runner"])
    with pytest.raises(ValidationError, match="cont"):
        LabHosts(db=[{"label": "lab-baremetal", "cont": 3}], loader=["runner"])


def test_matching_lab_hosts_pass_the_configuration_check(tmp_path, monkeypatch):
    _lab_config(tmp_path, monkeypatch)
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_host_count_mismatch_fails_the_configuration_check(tmp_path, monkeypatch):
    _lab_config(tmp_path, monkeypatch, n_loaders=1)
    conf = sct_config.SCTConfiguration()
    with pytest.raises(ValueError, match="lab_hosts names 2 loader host"):
        conf.verify_configuration()


def test_more_than_one_dc_fails_the_check(tmp_path, monkeypatch):
    _lab_config(tmp_path, monkeypatch, n_db_nodes=[2, 1])
    with pytest.raises(ValueError, match=r"lab_hosts runs one DC, but n_db_nodes is \[2, 1\]"):
        sct_config.SCTConfiguration().validate_lab_hosts()


def test_lab_hosts_on_another_backend_fail_the_check(tmp_path, monkeypatch):
    _lab_config(tmp_path, monkeypatch, cluster_backend="docker")
    with pytest.raises(ValueError, match="lab_hosts needs cluster_backend: baremetal"):
        sct_config.SCTConfiguration().validate_lab_hosts()


def test_get_lab_hosts_writes_the_entries(tmp_path, monkeypatch, cli):
    output = tmp_path / "hosts.json"
    result = cli(_lab_config(tmp_path, monkeypatch), "-o", str(output))
    assert result.exit_code == 0, result.output
    assert json.loads(output.read_text()) == LabHosts(**SPEC_EXAMPLE).entries()


def test_get_lab_hosts_fails_on_a_mismatch(tmp_path, monkeypatch, cli):
    result = cli(_lab_config(tmp_path, monkeypatch, n_monitor_nodes=0))
    assert result.exit_code != 0
    assert "lab_hosts names 1 monitor host" in result.output


def test_get_lab_hosts_fails_without_lab_hosts(tmp_path, monkeypatch, cli):
    result = cli(_lab_config(tmp_path, monkeypatch, lab_hosts=None))
    assert result.exit_code != 0
    assert "no lab_hosts" in result.output
