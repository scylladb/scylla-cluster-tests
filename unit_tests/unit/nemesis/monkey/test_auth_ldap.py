"""Tests for sdcm.nemesis.monkey.auth_ldap module."""

from unittest.mock import MagicMock, call, patch

import pytest

from sdcm.exceptions import LdapNotRunning, NemesisStressFailure, UnsupportedNemesis
from sdcm.nemesis.monkey.auth_ldap import (
    PauseLdapNemesis,
    SwitchBetweenPasswordAuthAndSaslauthdAuth,
    ToggleLdapConfiguration,
)
from sdcm.utils.ldap import SASLAUTHD_AUTHENTICATOR

MODULE = "sdcm.nemesis.monkey.auth_ldap"
LDAP_CONFIG = {
    "role_manager": "com.scylladb.auth.LDAPRoleManager",
    "ldap_url_template": "ldap://ldap-host:389/dc=scylla,dc=com?cn?sub?(uniqueMember=uid={USER})",
    "ldap_attr_role": "cn",
    "ldap_bind_dn": "cn=admin,dc=scylla,dc=com",
    "ldap_bind_passwd": "ldap-password",
}

pytestmark = pytest.mark.usefixtures("events")


@pytest.fixture()
def runner(base_runner):
    """``base_runner`` with its two nodes as the whole cluster."""
    base_runner.cluster.nodes = base_runner.cluster.data_nodes
    base_runner.cluster.nodes[0].is_enterprise = True
    base_runner._nemesis_stress_failure_handler = MagicMock()
    return base_runner


@pytest.fixture()
def scylla_yamls(runner):
    """The scylla.yaml of each node, in the order of the nodes, with the LDAP options set.

    The first one belongs to the target node.
    """
    scylla_yamls = [MagicMock(**LDAP_CONFIG) for _ in runner.cluster.nodes]
    for node, scylla_yaml in zip(runner.cluster.nodes, scylla_yamls, strict=True):
        node.remote_scylla_yaml.return_value.__enter__.return_value = scylla_yaml
    return scylla_yamls


@pytest.fixture()
def container_manager():
    """The ``ContainerManager`` that pauses and resumes the LDAP container of the test runner."""
    with patch(f"{MODULE}.ContainerManager") as mock_container_manager:
        yield mock_container_manager


@pytest.fixture()
def update_authenticator():
    """Stub ``update_authenticator``, which edits scylla.yaml and restarts Scylla on every node."""
    with patch(f"{MODULE}.update_authenticator") as mock_update_authenticator:
        yield mock_update_authenticator


@pytest.fixture()
def prepare_test_table():
    """Stub ``prepare_test_table``, which runs cassandra-stress from the loaders."""
    with patch(f"{MODULE}.prepare_test_table") as mock_prepare_test_table:
        yield mock_prepare_test_table


@pytest.fixture(autouse=True)
def mock_sleep():
    """Skip the real sleeps of the nemesis."""
    with patch(f"{MODULE}.time.sleep") as mock_sleep:
        yield mock_sleep


@pytest.mark.parametrize(
    ("monkey_class", "params", "expected"),
    [
        pytest.param(
            PauseLdapNemesis,
            {"ldap_server_type": "openldap"},
            "Cluster is not configured to run with LDAP authorization, hence skipping",
            id="pause-without-ldap-authorization",
        ),
        pytest.param(
            PauseLdapNemesis,
            {"use_ldap_authorization": True, "ldap_server_type": "ms_ad"},
            "This nemesis is supported only for open-Ldap. Skipping",
            id="pause-with-ms-ad",
        ),
        pytest.param(
            PauseLdapNemesis,
            {"use_ldap_authorization": True, "ldap_server_type": "openldap"},
            None,
            id="pause-with-openldap",
        ),
        pytest.param(
            ToggleLdapConfiguration,
            {},
            "Cluster is not configured to run with LDAP authorization, hence skipping",
            id="toggle-without-ldap-authorization",
        ),
        pytest.param(
            ToggleLdapConfiguration,
            {"use_ldap_authorization": True, "ldap_server_type": "openldap"},
            None,
            id="toggle-with-openldap",
        ),
        pytest.param(
            SwitchBetweenPasswordAuthAndSaslauthdAuth,
            {},
            "SaslauthdAuthenticator can't work without saslauthd environment",
            id="switch-without-saslauthd",
        ),
        pytest.param(
            SwitchBetweenPasswordAuthAndSaslauthdAuth,
            {"prepare_saslauthd": True},
            None,
            id="switch-with-saslauthd",
        ),
    ],
)
def test_precheck(runner, monkey_class, params, expected):
    """Each nemesis is skipped when the test configuration does not support it."""
    runner.cluster.params = params

    assert monkey_class(runner).precheck(node=runner.target_node) == expected


def test_pause_ldap(runner, container_manager, mock_sleep):
    """The LDAP container is paused for 3 minutes and then resumed."""
    PauseLdapNemesis(runner).disrupt()

    container_manager.pause_container.assert_called_once_with(runner.tester.localhost, "ldap")
    mock_sleep.assert_called_once_with(180)
    container_manager.unpause_container.assert_called_once_with(runner.tester.localhost, "ldap")


def test_toggle_ldap_configuration(runner, scylla_yamls, container_manager, mock_sleep):
    """The LDAP options are removed from every node while LDAP is paused, then the saved values are written back."""
    ToggleLdapConfiguration(runner).disrupt()

    container_manager.pause_container.assert_called_once_with(runner.tester.localhost, "ldap")
    mock_sleep.assert_called_once_with(600)
    container_manager.unpause_container.assert_called_once_with(runner.tester.localhost, "ldap")
    for node, scylla_yaml in zip(runner.cluster.nodes, scylla_yamls, strict=True):
        for option in LDAP_CONFIG:
            assert getattr(scylla_yaml, option) is None
        scylla_yaml.update.assert_called_once_with(LDAP_CONFIG)
        assert node.restart_scylla_server.call_args_list == [call(), call()]


def test_toggle_ldap_configuration_fails_when_ldap_is_not_running(runner, container_manager):
    """With the LDAP container down, the nemesis fails before any node configuration is changed."""
    container_manager.is_running.return_value = False

    with pytest.raises(LdapNotRunning):
        ToggleLdapConfiguration(runner).disrupt()

    for node in runner.cluster.nodes:
        node.remote_scylla_yaml.assert_not_called()


@pytest.mark.parametrize(
    ("orig_auth", "opposite_auth"),
    [
        pytest.param("PasswordAuthenticator", SASLAUTHD_AUTHENTICATOR, id="password-to-saslauthd"),
        pytest.param(SASLAUTHD_AUTHENTICATOR, "PasswordAuthenticator", id="saslauthd-to-password"),
    ],
)
def test_switch_authenticator(
    runner, scylla_yamls, update_authenticator, prepare_test_table, mock_sleep, orig_auth, opposite_auth
):
    """The cluster moves to the opposite authenticator, runs a short workload and returns to the original one."""
    scylla_yamls[0].authenticator = orig_auth

    SwitchBetweenPasswordAuthAndSaslauthdAuth(runner).disrupt()

    assert update_authenticator.call_args_list == [
        call(runner.cluster.nodes, opposite_auth),
        call(runner.cluster.nodes, orig_auth),
    ]
    prepare_test_table.assert_called_once_with(
        runner.tester,
        ks="keyspace_for_authenticator_switch",
        stress_failure_handler=runner._nemesis_stress_failure_handler,
    )
    mock_sleep.assert_called_once_with(120)
    assert runner.executed == ["DROP KEYSPACE keyspace_for_authenticator_switch"]


def test_switch_authenticator_back_after_failed_workload(
    runner, scylla_yamls, update_authenticator, prepare_test_table
):
    """A workload that fails with the new authenticator still leaves the cluster on the original one."""
    scylla_yamls[0].authenticator = "PasswordAuthenticator"
    prepare_test_table.side_effect = NemesisStressFailure("stress failed on all loaders")

    with pytest.raises(NemesisStressFailure):
        SwitchBetweenPasswordAuthAndSaslauthdAuth(runner).disrupt()

    assert update_authenticator.call_args_list == [
        call(runner.cluster.nodes, SASLAUTHD_AUTHENTICATOR),
        call(runner.cluster.nodes, "PasswordAuthenticator"),
    ]


def test_switch_authenticator_unsupported_with_other_authenticator(runner, scylla_yamls, update_authenticator):
    """With any other authenticator in scylla.yaml, the nemesis is skipped before the cluster is changed."""
    scylla_yamls[0].authenticator = "AllowAllAuthenticator"

    with pytest.raises(UnsupportedNemesis, match="only supports to switch"):
        SwitchBetweenPasswordAuthAndSaslauthdAuth(runner).disrupt()

    update_authenticator.assert_not_called()
