"""
Module containing all authentication and LDAP nemesis classes.

Includes pausing the LDAP container, removing the LDAP authorization configuration
from every node and restoring it, and switching between PasswordAuthenticator and
SaslauthdAuthenticator and back.

Module-level helper functions are shared across the LDAP monkey classes
defined here.
"""

import time

from sdcm.exceptions import LdapNotRunning, UnsupportedNemesis
from sdcm.nemesis import NemesisBaseClass, target_all_nodes
from sdcm.nemesis.utils.common import prepare_test_table
from sdcm.sct_events.system import InfoEvent
from sdcm.utils.common import update_authenticator
from sdcm.utils.docker_utils import ContainerManager
from sdcm.utils.ldap import SASLAUTHD_AUTHENTICATOR, LdapServerType


def ldap_authorization_precheck(runner, node) -> str | None:
    """Skip reason when the cluster does not run with LDAP authorization on Scylla Enterprise."""
    if not runner.cluster.params.get("use_ldap_authorization"):
        return "Cluster is not configured to run with LDAP authorization, hence skipping"
    if not node.is_enterprise:
        return "Cluster is not enterprise. LDAP is supported only for enterprise. Skipping"
    return None


def remove_ldap_configuration_from_node(node, ldap_config: dict) -> None:
    """Save the LDAP options of the node's scylla.yaml in `ldap_config`, unset them and restart Scylla."""
    with node.remote_scylla_yaml() as scylla_yaml:
        for key in ldap_config:
            ldap_config[key] = getattr(scylla_yaml, key)
            setattr(scylla_yaml, key, None)
    node.restart_scylla_server()


def add_ldap_configuration_to_node(node, ldap_config: dict) -> None:
    """Write the saved LDAP options of `ldap_config` back to the node's scylla.yaml and restart Scylla."""
    node.refresh_ip_address()
    with node.remote_scylla_yaml() as scylla_yaml:
        scylla_yaml.update(ldap_config)
    node.restart_scylla_server()


@target_all_nodes
class PauseLdapNemesis(NemesisBaseClass):
    """Pause the LDAP container for 3 minutes, then resume it."""

    disruptive = False
    limited = True

    additional_configs = ["configurations/ldap-authorization.yaml", "configurations/auth_cassandra.yaml"]

    def precheck(self, node) -> str | None:
        """Require LDAP authorization with an OpenLDAP server on Scylla Enterprise."""
        if skip_reason := ldap_authorization_precheck(self.runner, node):
            return skip_reason
        if not self.runner.cluster.params.get("ldap_server_type") == LdapServerType.OPENLDAP:
            return "This nemesis is supported only for open-Ldap. Skipping"
        return None

    def disrupt(self):
        """Toggle the LDAP connection off and on."""
        self.runner.actions_log.info("Pausing the LDAP container")
        ContainerManager.pause_container(self.runner.tester.localhost, "ldap")
        self.runner.actions_log.info("Sleeping 180 seconds")
        time.sleep(180)
        self.runner.actions_log.info("Resuming the LDAP container")
        ContainerManager.unpause_container(self.runner.tester.localhost, "ldap")


@target_all_nodes
class ToggleLdapConfiguration(NemesisBaseClass):
    """Remove the LDAP configuration from every node and pause LDAP for 10 minutes, then restore both."""

    disruptive = True
    limited = True

    additional_configs = ["configurations/ldap-authorization.yaml", "configurations/auth_cassandra.yaml"]

    def precheck(self, node) -> str | None:
        """Require LDAP authorization on Scylla Enterprise."""
        return ldap_authorization_precheck(self.runner, node)

    def disrupt(self):
        """Disable then re-enable LDAP authorization."""
        ldap_config = {
            "role_manager": "",
            "ldap_url_template": "",
            "ldap_attr_role": "",
            "ldap_bind_dn": "",
            "ldap_bind_passwd": "",
        }

        if not ContainerManager.is_running(self.runner.tester.localhost, "ldap"):
            raise LdapNotRunning("LDAP server was supposed to be running, but it is not")

        InfoEvent(message="Disable LDAP Authorization Configuration").publish()
        self.runner.actions_log.info("Disabling LDAP authorization configuration")
        for node in self.runner.cluster.nodes:
            remove_ldap_configuration_from_node(node, ldap_config)
        self.runner.actions_log.info("Pausing the LDAP container")
        ContainerManager.pause_container(self.runner.tester.localhost, "ldap")

        self.runner.actions_log.info("Sleep 10 minutes with LDAP disabled")
        time.sleep(600)

        self.runner.actions_log.info("Resuming the LDAP container")
        ContainerManager.unpause_container(self.runner.tester.localhost, "ldap")
        self.runner.actions_log.info("Enabling back the LDAP authorization configuration")
        for node in self.runner.cluster.nodes:
            add_ldap_configuration_to_node(node, ldap_config)

        if not ContainerManager.is_running(self.runner.tester.localhost, "ldap"):
            raise LdapNotRunning("LDAP server was supposed to be running, but it is not")


class SwitchBetweenPasswordAuthAndSaslauthdAuth(NemesisBaseClass):
    """Switch between PasswordAuthenticator and SaslauthdAuthenticator, run a short workload and switch back."""

    disruptive = True  # the nemesis has rolling restart
    config_changes = True

    def precheck(self, node) -> str | None:
        """Require the saslauthd environment on Scylla Enterprise."""
        if not self.runner.cluster.params.get("prepare_saslauthd"):
            return "SaslauthdAuthenticator can't work without saslauthd environment"
        if not node.is_enterprise:
            return "SaslauthdAuthenticator is only supported by Scylla Enterprise"
        return None

    def disrupt(self):
        """
        If prepare_saslauthd is enabled, saslauthd and ldap environment will be prepared for
        using SaslauthdAuthenticator. We have same account (cassandra) for SaslauthdAuthenticator
        and PasswordAuthenticator, so it can be toggled smoothly without effect to c-s workloads.

        It's only support to switch between PasswordAuthenticator and SaslauthdAuthenticator,
        the authenticator will be reset back in the end of nemesis.
        """
        with self.runner.target_node.remote_scylla_yaml() as scylla_yml:
            orig_auth = scylla_yml.authenticator
            if orig_auth == SASLAUTHD_AUTHENTICATOR:
                opposite_auth = "PasswordAuthenticator"
            elif orig_auth == "PasswordAuthenticator":
                opposite_auth = SASLAUTHD_AUTHENTICATOR
            else:
                raise UnsupportedNemesis(
                    "This nemesis only supports to switch between SaslauthdAuthenticator and PasswordAuthenticator"
                )
        with self.runner.action_log_scope(f"Switch Authenticator from {orig_auth} to {opposite_auth}"):
            update_authenticator(self.runner.cluster.nodes, opposite_auth)
        try:
            # Run connect a new session after authenticator switch, and run a short workload
            self.runner.actions_log.info("Run a short workload after Authenticator switch")
            prepare_test_table(
                self.runner.tester,
                ks="keyspace_for_authenticator_switch",
                stress_failure_handler=self.runner._nemesis_stress_failure_handler,
            )
        finally:
            # Wait 2 mins to let the workloads run with new Authenticator,
            # then switch Authenticator back to original
            time.sleep(120)
            with self.runner.action_log_scope(f"Switch Authenticator back from {opposite_auth} to {orig_auth}"):
                update_authenticator(self.runner.cluster.nodes, orig_auth)
            # Run connect a new session after authenticator switch, drop the test keyspace
            with self.runner.cluster.cql_connection_patient(self.runner.target_node) as session:
                session.execute("DROP KEYSPACE keyspace_for_authenticator_switch")
