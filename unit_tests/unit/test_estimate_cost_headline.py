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

"""The `estimate-cost` headline names the rates the estimate is priced at."""

import pytest

from sct import _estimate_lifecycle
from sdcm.utils.cloud_catalog.cost import InstanceRate, RoleCost, RunCostEstimate


def _role(role: str, *, is_spot: bool, known: bool = True) -> RoleCost:
    rate = InstanceRate(price_per_hour=0.1, is_spot=is_spot) if known else InstanceRate.unknown()
    cost = 1.0 if known else None
    return RoleCost(
        role=role,
        instance_type="t",
        node_count=1,
        rate=rate,
        cost=cost,
        on_demand_rate=rate,
        on_demand_cost=cost,
    )


def _estimate(is_spot: bool, *roles: RoleCost) -> RunCostEstimate:
    return RunCostEstimate(total=1.0, duration_hours=1.0, is_spot=is_spot, roles=roles, partial=False)


@pytest.mark.parametrize(
    ("estimate", "expected"),
    [
        pytest.param(_estimate(True, _role("db", is_spot=True), _role("loader", is_spot=True)), "spot", id="all-spot"),
        pytest.param(
            _estimate(False, _role("db", is_spot=False), _role("loader", is_spot=False)),
            "on-demand",
            id="all-on-demand",
        ),
        pytest.param(
            _estimate(True, _role("db", is_spot=True), _role("loader", is_spot=False)),
            "spot and on-demand",
            id="on-demand-loaders-on-a-spot-run",
        ),
        pytest.param(
            _estimate(True, _role("db", is_spot=True), _role("loader", is_spot=False, known=False)),
            "spot",
            id="spot-run-with-an-unresolved-type",
        ),
        pytest.param(_estimate(True, _role("db", is_spot=True, known=False)), "spot", id="nothing-priced"),
    ],
)
def test_estimate_lifecycle(estimate, expected):
    """Roles priced at both lifecycles say so; a role with an unknown rate is left out."""
    assert _estimate_lifecycle(estimate) == expected
