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

"""`instance_provision_loader` and `instance_provision_monitor` provision the AWS loaders and monitor
apart from the rest of the run.
"""

import pytest

from sdcm.cluster_aws import LoaderSetAWS, MonitorSetAWS, ScyllaAWSCluster
from sdcm.sct_provision.aws.cluster import DBCluster, LoaderCluster, MonitoringCluster
from sdcm.utils.cloud_backends import instance_provision_for, role_instance_provision

UPFRONT_CLUSTERS = {"loader": LoaderCluster, "monitor": MonitoringCluster}
TEST_CREATED_CLUSTERS = {"loader": LoaderSetAWS, "monitor": MonitorSetAWS}
ROLES = list(UPFRONT_CLUSTERS)


def _other_role(role: str) -> str:
    return next(other for other in ROLES if other != role)


@pytest.mark.parametrize("role", ROLES)
@pytest.mark.parametrize(
    "role_provision, expected",
    [
        pytest.param("on_demand", "on_demand", id="on_demand"),
        pytest.param("spot", "spot", id="spot"),
        pytest.param(None, "spot_fleet", id="unset-follows-instance_provision"),
    ],
)
def test_upfront_nodes_use_their_role_instance_provision(role, role_provision, expected):
    """Upfront loaders and monitor follow their own option when it is set, else instance_provision."""
    params = {"instance_provision": "spot_fleet", f"instance_provision_{role}": role_provision}
    assert UPFRONT_CLUSTERS[role].model_construct(params=params)._instance_provision == expected


@pytest.mark.parametrize("role", ROLES)
def test_upfront_nodes_ignore_the_other_roles_instance_provision(role):
    """An upfront loader or monitor ignores the option of the other role."""
    params = {"instance_provision": "on_demand", f"instance_provision_{_other_role(role)}": "spot"}
    assert UPFRONT_CLUSTERS[role].model_construct(params=params)._instance_provision == "on_demand"


def test_upfront_db_nodes_ignore_the_role_instance_provisions():
    """Upfront DB nodes follow instance_provision only."""
    params = {
        "instance_provision": "on_demand",
        "instance_provision_loader": "spot",
        "instance_provision_monitor": "spot",
    }
    assert DBCluster.model_construct(params=params)._instance_provision == "on_demand"


@pytest.mark.parametrize("role", ROLES)
@pytest.mark.parametrize(
    "role_provision, expected",
    [
        pytest.param("on_demand", "on_demand", id="on_demand"),
        pytest.param(None, "spot_fleet", id="unset-follows-instance_provision"),
    ],
)
def test_nodes_created_by_the_test_use_their_role_instance_provision(role, role_provision, expected):
    """Loaders and monitors the test creates follow their own option when it is set."""
    params = {"instance_provision": "spot_fleet", f"instance_provision_{role}": role_provision}
    assert object.__new__(TEST_CREATED_CLUSTERS[role])._initial_instance_provision(params) == expected


@pytest.mark.parametrize("role", ROLES)
def test_nodes_created_by_the_test_ignore_the_other_roles_instance_provision(role):
    """A loader or monitor the test creates ignores the option of the other role."""
    params = {"instance_provision": "spot_fleet", f"instance_provision_{_other_role(role)}": "on_demand"}
    assert object.__new__(TEST_CREATED_CLUSTERS[role])._initial_instance_provision(params) == "spot_fleet"


def test_db_nodes_created_by_the_test_ignore_the_role_instance_provisions():
    """DB nodes the test creates follow instance_provision only."""
    params = {
        "instance_provision": "spot_fleet",
        "instance_provision_loader": "on_demand",
        "instance_provision_monitor": "on_demand",
    }
    assert object.__new__(ScyllaAWSCluster)._initial_instance_provision(params) == "spot_fleet"


@pytest.mark.parametrize(
    ("role", "expected_override", "expected_provision"),
    [
        pytest.param("loader", "on_demand", "on_demand", id="loader-option"),
        pytest.param("monitor", None, "spot", id="monitor-unset"),
        pytest.param("db", None, "spot", id="role-without-an-option"),
        pytest.param(None, None, "spot", id="no-role"),
    ],
)
def test_the_role_rule_is_one_helper(role, expected_override, expected_provision):
    """All the paths (both cluster kinds, capacity reservation, cost estimate) share this one rule."""
    params = {"instance_provision": "spot", "instance_provision_loader": "on_demand", "instance_provision_monitor": ""}

    assert role_instance_provision(params, role) == expected_override
    assert instance_provision_for(params, role) == expected_provision
