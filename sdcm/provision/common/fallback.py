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

"""Backend-agnostic gates for capacity-error fallback behavior.

Both AWS and GCE provisioning consult these to decide whether to retry provisioning in the next
availability zone (AZ fallback) or relocate the whole cluster to another region (region fallback).
They live here - not under a single backend - so neither backend imports the other's package.
"""

from sdcm.sct_provision.common.utils import INSTANCE_PROVISION_ON_DEMAND, INSTANCE_PROVISION_SPOT_FLEET

FALLBACK_SUPPORTED_BACKENDS: tuple[str, ...] = ("aws", "gce")


def is_az_fallback_enabled(params) -> bool:
    """Return True when AZ fallback on capacity errors is enabled.

    Reads `fallback_to_next_availability_zone` (backend-agnostic), falling back to the deprecated
    `aws_fallback_to_next_availability_zone` alias.
    """
    if (value := params.get("fallback_to_next_availability_zone")) is not None:
        return bool(value)
    return bool(params.get("aws_fallback_to_next_availability_zone"))


def is_region_fallback_enabled(params) -> bool:
    """Return True when whole-cluster region fallback on capacity errors is enabled."""
    return bool(params.get("fallback_to_next_region")) and params.get("cluster_backend") in FALLBACK_SUPPORTED_BACKENDS


# Backends whose provisioning can consult a spot capacity signal when ordering placement candidates:
# `ec2:GetSpotPlacementScores` on AWS, Capacity Advisor obtainability on GCE.
SPOT_SCORING_SUPPORTED_BACKENDS: tuple[str, ...] = ("aws", "gce")


def is_spot_capacity_scoring_enabled(params, backend: str) -> bool:
    """Return True when `backend` should order AZs/zones by its spot capacity signal.

    Pointless for on-demand runs - the signal only describes spot capacity - so those skip the API entirely.
    The run's `instance_provision` decides, as the scores order the AZs for the DB nodes; the loaders and the
    monitor follow those AZs whatever `instance_provision_loader` and `instance_provision_monitor` say.
    The `backend` argument is what each caller passes for itself: the AWS resolver must not start scoring
    because a GCE run enabled the knob, and vice versa.
    """
    if not params.get("use_spot_placement_scores"):
        return False
    if params.get("cluster_backend") != backend or backend not in SPOT_SCORING_SUPPORTED_BACKENDS:
        return False
    if backend == "aws" and params.get("instance_provision") == INSTANCE_PROVISION_SPOT_FLEET:
        # The AWS score describes a request for `instance_type_db` alone, while an EC2 Fleet run offers the
        # `aws_fleet_db_use_alternatives` alternatives too - and AWS documents that scoring fewer than three types always
        # comes back low. A score for a request SCT doesn't make must not pick or veto AZs and regions.
        return False
    return params.get("instance_provision") != INSTANCE_PROVISION_ON_DEMAND
