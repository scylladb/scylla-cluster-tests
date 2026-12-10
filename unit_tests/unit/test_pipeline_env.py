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

"""Tests of the Jenkins params -> SCT_* env mapping, generated from the SCT configuration model (SCT-1492)."""

import json
import os
import re
import subprocess
from pathlib import Path

import pytest
from click.testing import CliRunner

from sct_pipeline import pipeline
from sdcm.sct_config import config as sct_config
from sdcm.sct_config.helpers import branch_desc
from sdcm.utils.get_username import get_username
from sdcm.utils.pipeline_env import PipelineInput, option_params, pipeline_env

REPO = Path(__file__).parents[2]
BUILDER_REGION = "us-east-1"


def env_of(params=None, pipeline_params=None, environ=None):
    """The generated env of a job, with the test builder region."""
    return pipeline_env(PipelineInput(params or {}, pipeline_params or {}, BUILDER_REGION), environ)


# --- generated from the model ------------------------------------------------------------------


def test_no_groovy_maps_a_param_to_sct_env():
    """No vars/ or jenkinsfile maps a param to SCT_* by hand any more."""
    mapping = re.compile(
        r"export\s+(SCT_\w+|BUILD_USER_REQUESTED_BY|PYTEST_ADDOPTS)=|SCT_\w+\s*=\s*\"?\$\{(params|pipelineParams)\."
    )
    found = [
        f"{path.name}:{number}"
        for path in sorted((REPO / "vars").glob("*.groovy"))
        for number, line in enumerate(path.read_text().splitlines(), 1)
        if mapping.search(line)
    ]

    assert found == [], "give the job parameter the option's name (or a jenkins_param) and use pipelineEnv"


def test_every_sct_option_is_set_by_the_param_of_its_name():
    """Each SCT option is exported from the job param of its name."""
    env = env_of({option: f"v-{option}" for option in option_params()})

    assert env == {f"SCT_{option.upper()}": f"v-{option}" for option in option_params()}


def test_jenkins_param_sets_its_option():
    """Each `jenkins_param` alias sets its option."""
    aliased = {option: params[1:] for option, params in option_params().items() if len(params) > 1}

    assert aliased["cluster_backend"] == ("backend",)
    for option, aliases in aliased.items():
        for alias in aliases:
            assert env_of({alias: "v"})[f"SCT_{option.upper()}"] == "v", (option, alias)


def test_jenkins_param_is_only_declared_for_a_different_name():
    """A `jenkins_param` is declared only when it differs from the option name."""
    for option, params in option_params().items():
        for alias in params[1:]:
            assert alias != option
            assert alias not in option_params(), f"{option}: '{alias}' is an option of its own"


def test_param_of_the_option_name_wins_over_its_jenkins_param():
    """The param named like the option beats its alias."""
    assert env_of({"docker_image": "own", "scylla_docker_image": "alias"})["SCT_DOCKER_IMAGE"] == "own"


def test_params_win_over_pipeline_params():
    """Job params beat jenkinsfile pipelineParams, which still fill the gaps."""
    env = env_of({"n_db_nodes": 3}, {"n_db_nodes": 6, "k8s_deploy_monitoring": True})

    assert env["SCT_N_DB_NODES"] == "3"
    assert env["SCT_K8S_DEPLOY_MONITORING"] == "true"


def test_value_in_the_build_environment_wins():
    """A variable already in the build env is left out."""
    env = env_of({"gce_project": "param", "n_db_nodes": 3}, environ={"SCT_GCE_PROJECT": "build-env"})

    assert "SCT_GCE_PROJECT" not in env
    assert env["SCT_N_DB_NODES"] == "3"


@pytest.mark.parametrize("value", ["", None, False])
def test_unset_param_is_not_exported(value):
    """Empty, null and false params are not exported."""
    assert "SCT_N_DB_NODES" not in env_of({"n_db_nodes": value})


def test_unticked_param_wins_over_a_true_pipeline_param():
    """An unticked job param beats a true in the jenkinsfile."""
    assert "SCT_CLIENT_ENCRYPT" not in env_of({"use_client_encryption": False}, {"use_client_encryption": True})


def test_zero_is_exported():
    """Zero is a value, not unset."""
    assert env_of({"n_db_nodes": 0})["SCT_N_DB_NODES"] == "0"


def test_step_that_does_not_provision_gets_no_scylla_version():
    """Without resolve_images, the options that make the configuration look the image up are left out."""
    job = PipelineInput({"scylla_version": "2026.1.0", "oracle_scylla_version": "2025.4", "n_db_nodes": 3})

    env = pipeline_env(PipelineInput(job.params, resolve_images=False))

    assert env == {"SCT_N_DB_NODES": "3"}
    assert {"SCT_SCYLLA_VERSION", "SCT_ORACLE_SCYLLA_VERSION"} <= pipeline_env(job).keys()


def test_params_file_without_resolve_images_resolves_them(tmp_path):
    """A params file from before resolve_images (or from a laptop) keeps the whole env."""
    path = tmp_path / "params.json"
    path.write_text(json.dumps({"params": {"scylla_version": "2026.1.0"}}))

    assert PipelineInput.from_file(path).resolve_images


def test_random_region_is_the_builder_region():
    """Region `random` becomes the builder region."""
    env = env_of({"region": "random", "oci_region_name": "random"})

    assert env["SCT_REGION_NAME"] == env["SCT_OCI_REGION_NAME"] == env["SCT_MINICLOUD_REGIONS"] == BUILDER_REGION


def test_random_region_without_a_builder_region_is_not_exported():
    """Steps like createArgusTestRun pass no region: the configuration keeps its own."""
    env = pipeline_env(PipelineInput(params={"region": "random", "oci_region_name": "random"}))

    assert not {"SCT_REGION_NAME", "SCT_OCI_REGION_NAME", "SCT_MINICLOUD_REGIONS"} & env.keys()


def test_values_keep_their_form():
    """Quotes, JSON lists and booleans keep the form the Groovy steps gave them."""
    title = """nightly "run" it's $HOME"""

    env = env_of(
        {
            "test_email_title": title,
            "azure_region_name": '["eastus", "westus"]',
            "email_recipients": ["a@b.c"],
            "k8s_enable_tls": True,
        }
    )

    assert env["SCT_EMAIL_SUBJECT_POSTFIX"] == title
    assert env["SCT_AZURE_REGION_NAME"] == '["eastus", "westus"]'
    assert env["SCT_EMAIL_RECIPIENTS"] == '["a@b.c"]'
    assert env["SCT_K8S_ENABLE_TLS"] == "true"


AWS_PARAMS = {
    "backend": "aws",
    "test_config": '["test-cases/longevity/longevity-100gb-4h.yaml", "configurations/arm.yaml"]',
    "region": '["eu-west-1", "us-east-1"]',
    "availability_zone": "a",
    "gce_datacenter": '["us-east1", "us-west1"]',
    "scylla_version": "2026.1.0",
    "provision_type": "spot",
    "stress_duration": 240,
    "k8s_enable_tls": False,
    "disable_raft": "",
    "update_db_packages": False,
    "email_recipients": "qa@scylladb.com",
    "requested_by_user": "someone",
    "pytest_addopts": "-k test_x",
}


def env_from_bash(script, tmp_path):
    """Run a bash script and return the SCT_* variables it exported."""
    env_file = tmp_path / "env"
    subprocess.run(
        ["bash", "-c", f"{script}\nenv -0 > {env_file}\n"],
        env={"PATH": os.environ["PATH"]},
        cwd=tmp_path,
        check=True,
        capture_output=True,
    )
    pairs = (item.split("=", 1) for item in env_file.read_text().split("\0") if item)
    return {name: value for name, value in pairs if name.startswith("SCT_")}


# --- what moved into the configuration --------------------------------------------------------------


@pytest.mark.parametrize(
    ("git_branch", "desc"),
    [("origin/branch-2026.1", "2026-1"), ("origin/master", "master"), ("origin/manager-3.13", "manager-")],
)
def test_branch_desc(git_branch, desc):
    """The AMI description is derived from GIT_BRANCH as the Groovy steps did."""
    assert branch_desc(git_branch) == desc


@pytest.fixture
def docker_config(monkeypatch):
    """A minimal docker-backend configuration in the environment."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1.0")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.delenv("SCT_AMI_ID_DB_SCYLLA_DESC", raising=False)
    return monkeypatch


def test_config_takes_ami_desc_from_git_branch(docker_config):
    """The configuration sets ami_id_db_scylla_desc from GIT_BRANCH."""
    docker_config.setenv("GIT_BRANCH", "origin/branch-2026.1")

    assert sct_config.SCTConfiguration().get("ami_id_db_scylla_desc") == "2026-1"


def test_git_branch_wins_over_the_yaml_ami_desc(docker_config, tmp_path):
    """The perf test-cases set 'VERSION_DESC'; the Groovy export used to override it with the branch."""
    yaml_file = tmp_path / "desc.yaml"
    yaml_file.write_text("ami_id_db_scylla_desc: 'VERSION_DESC'\n")
    docker_config.setenv("SCT_CONFIG_FILES", f'["unit_tests/test_configs/minimal_test_case.yaml", "{yaml_file}"]')
    docker_config.setenv("GIT_BRANCH", "origin/branch-2026.1")

    assert sct_config.SCTConfiguration().get("ami_id_db_scylla_desc") == "2026-1"


def test_explicit_ami_desc_env_wins_over_git_branch(docker_config):
    """An explicit SCT_AMI_ID_DB_SCYLLA_DESC beats GIT_BRANCH."""
    docker_config.setenv("GIT_BRANCH", "origin/branch-2026.1")
    docker_config.setenv("SCT_AMI_ID_DB_SCYLLA_DESC", "custom")

    assert sct_config.SCTConfiguration().get("ami_id_db_scylla_desc") == "custom"


def test_config_without_git_branch_has_no_ami_desc(docker_config):
    """Without GIT_BRANCH the description stays unset."""
    docker_config.delenv("GIT_BRANCH", raising=False)

    assert not sct_config.SCTConfiguration().get("ami_id_db_scylla_desc")


def test_config_turns_manager_off_with_unified_package(docker_config):
    """A unified package turns use_mgmt off."""
    docker_config.setenv("SCT_UNIFIED_PACKAGE", "https://example.com/scylla-unified.tar.gz")
    docker_config.setenv("SCT_USE_MGMT", "true")

    assert sct_config.SCTConfiguration().get("use_mgmt") is False


@pytest.fixture
def aws_ami_config(monkeypatch):
    """A manager-like job: an explicit AMI and repo, plus the job's default scylla_version."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.3")
    monkeypatch.setenv("SCT_SCYLLA_REPO", "https://example.com/scylla-2026.3.list")
    return monkeypatch


def test_explicit_ami_and_repo_win_over_scylla_version(aws_ami_config):
    """An AMI plus scylla_repo load fine next to a scylla_version."""
    aws_ami_config.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")

    conf = sct_config.SCTConfiguration()

    assert conf.get("ami_id_db_scylla") == "ami-dummy"
    assert conf.get("scylla_repo") == "https://example.com/scylla-2026.3.list"


def test_username_from_requested_by_user_option(monkeypatch):
    """get_username reads SCT_REQUESTED_BY_USER."""
    monkeypatch.delenv("BUILD_USER_REQUESTED_BY", raising=False)
    monkeypatch.setenv("SCT_REQUESTED_BY_USER", "someone")

    assert get_username() == "someone"


# --- the command --------------------------------------------------------------------------------


@pytest.fixture
def params_file(tmp_path):
    """A params file as vars/pipelineEnv.groovy writes it."""
    path = tmp_path / "params.json"
    path.write_text(json.dumps({"params": AWS_PARAMS, "builder_region": BUILDER_REGION}))
    return path


def test_cli_json_output_file(params_file, tmp_path, monkeypatch):
    """`pipeline env --json --output` writes the env as JSON."""
    monkeypatch.delenv("SCT_CLUSTER_BACKEND", raising=False)
    output = tmp_path / "env.json"

    result = CliRunner().invoke(pipeline, ["env", "--params-file", str(params_file), "--json", "--output", str(output)])

    assert result.exit_code == 0, result.output
    assert json.loads(output.read_text())["SCT_CLUSTER_BACKEND"] == "aws"


def test_cli_leaves_out_what_the_environment_has(params_file, monkeypatch):
    """The command leaves out variables the environment already has."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")

    result = CliRunner().invoke(pipeline, ["env", "--params-file", str(params_file), "--json"])

    assert result.exit_code == 0, result.output
    assert "SCT_CLUSTER_BACKEND" not in json.loads(result.output)


def test_cli_export_lines_survive_bash(params_file, tmp_path, monkeypatch):
    """The `export` lines give the same env when sourced in bash."""
    for name in [name for name in os.environ if name.startswith("SCT_")]:
        monkeypatch.delenv(name)

    result = CliRunner().invoke(pipeline, ["env", "--params-file", str(params_file)])

    assert result.exit_code == 0, result.output
    (tmp_path / "env.sh").write_text(result.output)
    assert env_from_bash(f"source {tmp_path / 'env.sh'}", tmp_path) == env_of(AWS_PARAMS)
