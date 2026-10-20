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

import re

from botocore.exceptions import ClientError

CAPACITY_ERROR_CODES: list[str] = [
    "InsufficientInstanceCapacity",
    "Unsupported",
    "InsufficientCapacity",
]

INSTANCE_LAUNCH_FAILURE_REASON_CODES: tuple[str, ...] = (
    "Server.InternalError",
    "Server.InsufficientInstanceCapacity",
)

_AWS_ERROR_CODE_RE = re.compile(r"An error occurred \(([A-Za-z]+)\)")


def is_capacity_error(exception: BaseException) -> bool:
    """Return True if `exception` is an AWS capacity-shortage `ClientError`."""
    if not isinstance(exception, ClientError):
        return False
    error_code = exception.response.get("Error", {}).get("Code", "")
    codes = {error_code} | set(_AWS_ERROR_CODE_RE.findall(str(exception)))
    return bool(codes & set(CAPACITY_ERROR_CODES))


def attach_failed_region(exception: BaseException, region: str | None, az: str | None = None) -> None:
    """Tag an exception with failed region/AZ info for fallback handling."""
    exception.failed_region = region
    exception.failed_az = az


def get_failed_region(exception: BaseException) -> str | None:
    """Return the region a capacity error was tagged with, or None when untagged."""
    return getattr(exception, "failed_region", None)


class ProvisioningCapacityExhausted(Exception):
    """Raised when a provision plan exits with no instances, signalling capacity exhaustion.

    The AWS spot path silently swallows ``SpotCapacityNotAvailable`` / ``SpotPriceTooLow``
    and returns an empty result instead of propagating a ``ClientError``. Cluster code
    raises this exception in that case so the AZ-fallback layer can treat it the same
    as an on-demand capacity ``ClientError``.
    """


class InstanceTerminatedAtLaunchError(Exception):
    """Raised when AWS terminates an instance right after launch with a server-side StateReason.

    The AZ-fallback layer treats it like a capacity error and retries in another AZ.
    """


class RegionAMINotFoundError(Exception):
    """Raised when no equivalent AMI exists in a target region, making that region ineligible
    for AWS region fallback.
    """
