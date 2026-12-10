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
# Copyright (c) 2020 ScyllaDB

"""Fixtures scoped to unit tests only (unit_tests/unit/).

- ``fake_remoter``: ensures all unit tests use FakeRemoter, not real SSH.
- ``drain_spot_provision_outcomes``: clears the class-level outcome buffer between
  tests, so a recorded outcome cannot reach the next test in the same worker.
- ``mock_cloud_services``: mocks AWS/GCE/Azure APIs so no real credentials
  are needed.  Both are autouse so unit tests get them automatically without
  any marker or explicit declaration.
"""

import json
import logging
import os
import sys
from unittest.mock import MagicMock, PropertyMock, patch

import pytest

from sdcm.cluster import _DOCKER_HOST_CHECKS
from sdcm.keystore import KeyStore, SSHKey
from sdcm.remote import RemoteCmdRunnerBase
from sdcm.test_config import TestConfig
from sdcm.utils.issues import GithubIssueRetriever, JiraIssueRetriever
from sdcm.utils.metaclasses import Singleton
from unit_tests.lib.fake_remoter import FakeRemoter


@pytest.fixture(autouse=True)
def drain_spot_provision_outcomes():
    """Clear ``TestConfig.SPOT_PROVISION_OUTCOMES`` around every unit test.

    It is class-level state that outlives the test that filled it, and anything left in it changes what
    the *next* test sees: `sct.py provision-resources` reports outcomes to Argus when the buffer is
    non-empty, so a leftover entry made `test_sct_provision_resources_command.py` read the wrong `submit_event`
    call and fail - but only in CI, and only for some test orderings. Central and autouse because the
    recording happens deep in provisioning, far from the tests that trip over it.
    """
    TestConfig.SPOT_PROVISION_OUTCOMES.clear()
    yield
    TestConfig.SPOT_PROVISION_OUTCOMES.clear()


@pytest.fixture(autouse=True)
def restore_environ():
    """Restore os.environ after every unit test.

    SCT code exports values it resolves into the environment (``SCT_CLUSTER_BACKEND``, ``SCT_REGION_NAME``,
    ``SCT_GCE_DATACENTER``, ``SCT_AVAILABILITY_ZONE``, ``_SCT_TEST_LOGDIR``, ...), and monkeypatch only restores
    what a test set through it.
    """
    with patch.dict(os.environ):
        yield


@pytest.fixture(autouse=True)
def restore_singletons():
    """Restore the registry of ``Singleton`` instances after every unit test.

    The instances a test creates are dropped, so the next test builds its own. Instances that wider-scoped
    fixtures created before the test stay.
    """
    with patch.dict(Singleton._instances):
        yield


@pytest.fixture(autouse=True)
def restore_test_config():
    """Restore the class attributes of TestConfig, and the attributes of its instance, after every unit test.

    TestConfig keeps most of its state on the class: the test id, name, tester object, decoding queue, syslog-ng
    address and the like. Its instance exists before the first test, so ``restore_singletons`` keeps it, and the
    values tests set on it, such as ``BACKTRACE_DECODING``, are restored here as well.
    """
    saved_class_attrs = dict(vars(TestConfig))
    instance = Singleton._instances.get(TestConfig)
    saved_instance_attrs = dict(vars(instance)) if instance is not None else {}
    yield
    # Restored by identity below, so a set flag would leak into every later wait_for_init.
    TestConfig.STOP_CLUSTER_SETUP.clear()
    for name in set(vars(TestConfig)) - set(saved_class_attrs):
        delattr(TestConfig, name)
    for name, value in saved_class_attrs.items():
        if vars(TestConfig).get(name) is not value:
            setattr(TestConfig, name, value)
    if instance is not None:
        vars(instance).clear()
        vars(instance).update(saved_instance_attrs)


@pytest.fixture
def restore_logging_config():
    """Restore the handlers, levels and flags of all loggers, and sys.excepthook, after the test.

    For tests that run ClusterTester's session-wide logging setup: a root console handler on a stream that
    may be closed once the test ends, file handlers in the test logdir, and a new sys.excepthook.
    """

    def all_loggers():
        return [logging.getLogger()] + [
            logger for logger in logging.Logger.manager.loggerDict.values() if isinstance(logger, logging.Logger)
        ]

    saved = {logger: (logger.handlers[:], logger.level, logger.propagate, logger.disabled) for logger in all_loggers()}
    excepthook = sys.excepthook
    yield
    sys.excepthook = excepthook
    for logger in all_loggers():
        handlers, level, propagate, disabled = saved.get(logger, ([], logging.NOTSET, True, False))
        for handler in logger.handlers:
            if handler not in handlers:
                handler.close()
        logger.handlers[:] = handlers
        logger.setLevel(level)
        logger.propagate = propagate
        logger.disabled = disabled


@pytest.fixture(autouse=True)
def clear_docker_host_checks():
    """Clear the module-level Docker preflight state of `sdcm.cluster` around every unit test.

    A host left in it is treated as already checked, so a later test with the same address skips its checks.
    """
    _DOCKER_HOST_CHECKS.clear()
    yield
    _DOCKER_HOST_CHECKS.clear()


@pytest.fixture(autouse=True)
def fake_remoter(monkeypatch):
    """Make every unit test use FakeRemoter in place of real SSH remoters, with an empty result_map of its own.

    ``result_map`` is a class attribute that tests assign, so the map of one test reached the next one.
    """
    RemoteCmdRunnerBase.set_default_remoter_class(FakeRemoter)
    monkeypatch.setattr(FakeRemoter, "result_map", {})
    return FakeRemoter


@pytest.fixture(scope="session", autouse=True)
def mock_cloud_services(tmp_path_factory):
    """Prevent unit tests from making real AWS/GCE/Azure API calls.

    This session-scoped fixture mocks cloud service calls that would otherwise
    require real credentials. It covers:
    - convert_name_to_ami_if_needed: resolves 'resolve:ssm:' AMI patterns via AWS SSM
    - find_scylla_repo: calls get_s3_scylla_repos_mapping which lists S3 buckets
    - get_s3_scylla_repos_mapping: lists S3 buckets for version-to-repo mapping
    - get_arch_from_instance_type: calls EC2 DescribeInstanceTypes
    - KeyStore: accesses S3 for credentials and SSH keys
    - GithubIssueRetriever.get_issue, JiraIssueRetriever.get_issue: read the S3 issues cache and the
      GitHub / Jira API; return no issue
    - _file validator: SCTConfiguration uses ExistingFile (pydantic BeforeValidator)
      to check user_credentials_path exists on disk
    """
    # Redirect HOME to a temp directory so dummy SSH key files are created there
    # instead of polluting the real home directory.
    fake_home = tmp_path_factory.mktemp("home")
    ssh_dir = fake_home / ".ssh"
    ssh_dir.mkdir()
    orig_home = os.environ.get("HOME")
    os.environ["HOME"] = str(fake_home)
    for key_name in ("scylla_test_id_ed25519",):
        (ssh_dir / key_name).touch(mode=0o600)

    def fake_find_scylla_repo(scylla_version, dist_type="centos", dist_version=None):
        """Return a plausible repo URL without accessing S3."""
        bucket = "downloads.scylladb.com"
        version_prefix = scylla_version.split(":")[0] if ":" in scylla_version else scylla_version
        parts = version_prefix.split(".")
        if len(parts) > 2:
            version_prefix = ".".join(parts[:2])
        if dist_type in ("centos", "rocky", "rhel"):
            return f"https://s3.amazonaws.com/{bucket}/rpm/centos/scylla-{version_prefix}.repo"
        elif dist_type in ("ubuntu", "debian"):
            return f"https://s3.amazonaws.com/{bucket}/deb/debian/scylla-{version_prefix}.list"
        raise ValueError(f"repo for scylla version {scylla_version} wasn't found")

    def fake_get_file_contents(self, file_name):
        """Return fake content for common KeyStore files."""
        defaults = {
            "email_config.json": b'{"user": "test", "password": "test"}',
            "azure.json": b'{"subscription_id": "test", "tenant_id": "test", "client_id": "test", "client_secret": "test"}',
            "backup_azure_blob.json": b'{"account": "test", "key": "test"}',
            "azure_kms_config.json": b'{"shared_vault_name": "test-vault", "resource_group": "test-rg", "identity_name": "test-identity", "managed_identity_principal_id": "test-principal-id", "sct_service_principal_id": "test-sct-principal", "num_of_keys": 1}',
        }
        return defaults.get(file_name, b"{}")

    def fake_get_json(self, json_file):
        return json.loads(fake_get_file_contents(self, json_file))

    mock_ssh_key = SSHKey(
        name="scylla_test_id_ed25519",
        public_key=b"ssh-rsa AAAA fake-public-key scylla_test_id_ed25519\n",
        private_key=b"dummy-key\n",
    )

    with (
        patch("sdcm.utils.common.convert_name_to_ami_if_needed", side_effect=lambda param, region_names: param),
        patch("sdcm.sct_config.config.convert_name_to_ami_if_needed", side_effect=lambda param, region_names: param),
        patch("sdcm.utils.version_utils.find_scylla_repo", side_effect=fake_find_scylla_repo),
        patch("sdcm.sct_config.config.find_scylla_repo", side_effect=fake_find_scylla_repo),
        patch("sdcm.mgmt.common.find_scylla_repo", side_effect=fake_find_scylla_repo),
        patch("sdcm.utils.version_utils.get_s3_scylla_repos_mapping", return_value={}),
        patch("sdcm.utils.aws_utils.get_arch_from_instance_type", return_value="x86_64"),
        patch("sdcm.sct_config.config.get_arch_from_instance_type", return_value="x86_64"),
        patch("sdcm.sct_config.config.aws_check_instance_type_supported", return_value=True),
        patch.object(KeyStore, "get_file_contents", fake_get_file_contents),
        patch.object(KeyStore, "get_json", fake_get_json),
        patch.object(KeyStore, "get_ssh_key_pair", return_value=mock_ssh_key),
        patch.object(KeyStore, "download_file", return_value=None),
        patch.object(KeyStore, "sync", return_value=None),
        patch.object(KeyStore, "s3", new_callable=PropertyMock, return_value=MagicMock()),
        patch.object(KeyStore, "s3_client", new_callable=PropertyMock, return_value=MagicMock()),
        # the retrievers are wrapped in `functools.cache`, patch the classes themselves
        patch.object(GithubIssueRetriever.__wrapped__, "get_issue", return_value=None),
        patch.object(JiraIssueRetriever.__wrapped__, "get_issue", return_value=None),
    ):
        yield

    if orig_home is not None:
        os.environ["HOME"] = orig_home
    else:
        os.environ.pop("HOME", None)
