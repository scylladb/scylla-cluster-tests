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
# Copyright (c) 2024 ScyllaDB
import logging
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Tuple

import boto3
from botocore.exceptions import ClientError

from sdcm.exceptions import CapacityReservationError
from sdcm.test_config import TestConfig
from sdcm.utils.aws_region import AwsRegion
from sdcm.utils.aws_utils import tags_as_ec2_tags
from sdcm.utils.cloud_backends import instance_provision_for
from sdcm.utils.common import all_aws_regions
from sdcm.utils.parallel_object import ParallelObject

LOGGER = logging.getLogger(__name__)


class SCTCapacityReservation:
    """Class for managing capacity reservations for AWS instances.

    Serves namespacing for capacity reservations and provides methods for creating and cancelling reservations.
    """

    reservations: Dict[str, Dict[str, str]] = {}

    @staticmethod
    def _get_cr_request_based_on_sct_config(params) -> Tuple[dict[str, int], int]:
        instance_counts = defaultdict(int)
        nemesis_node_count = params.get("nemesis_add_node_cnt") or 0
        cluster_max_size = sum(params.get("cluster_target_size") or params.get("n_db_nodes"))

        if params.get("use_zero_nodes"):
            zero_token_nodes = sum(params.get("n_db_zero_token_nodes"))
            if zero_token_instance_type := params.get("zero_token_instance_type_db"):
                instance_counts[zero_token_instance_type] += zero_token_nodes
            else:
                cluster_max_size += zero_token_nodes

        if nemesis_grow_shrink_instance_type := params.get("nemesis_grow_shrink_instance_type"):
            instance_counts[nemesis_grow_shrink_instance_type] += nemesis_node_count
        else:
            cluster_max_size += nemesis_node_count

        def _to_int_sum(value) -> int:
            if isinstance(value, list):
                return sum(int(n) for n in value)
            return int(value or 0)

        instance_counts[params.get("instance_type_db")] += cluster_max_size
        if instance_type_db_target := params.get("instance_type_db_target"):
            instance_counts[instance_type_db_target] += _to_int_sum(params.get("n_db_nodes"))
        if (instance_type_db_oracle := params.get("instance_type_db_oracle")) and params.get("db_type") in (
            "mixed_scylla",
            "mixed_cassandra",
        ):
            instance_counts[instance_type_db_oracle] += _to_int_sum(params.get("n_test_oracle_db_nodes"))
        # Only on-demand instances launch into a reservation, so spot loaders (instance_provision_loader) get none
        if instance_provision_for(params, "loader") == "on_demand":
            instance_counts[params.get("instance_type_loader")] += sum(params.get("n_loaders"))
        # don't reserve capacity for monitor - as usually it's not a problem to spin it
        duration = params.get("test_duration")
        instance_counts = {k: v for k, v in instance_counts.items() if v > 0}  # remove 0 values
        return instance_counts, duration

    @classmethod
    def get_cr_from_aws(cls, params, force_fetch=False) -> None:
        """Retrieves capacity reservations for given test_id from AWS."""
        if (not cls.is_capacity_reservation_enabled(params) and not force_fetch) or not params.get("test_id"):
            LOGGER.info("Capacity reservation is not enabled. Skipping reservation.")
            return
        test_id = params.get("test_id")
        ec2 = boto3.client("ec2", region_name=params.region_names[0])
        reservations = ec2.describe_capacity_reservations(
            Filters=[{"Name": "tag:TestId", "Values": [test_id]}, {"Name": "state", "Values": ["active"]}]
        )
        result = {}
        availability_zone = params.get("availability_zone")
        for reservation in reservations["CapacityReservations"]:
            availability_zone = reservation["AvailabilityZone"][-1]
            instance_type = reservation["InstanceType"]
            if availability_zone not in result:
                result[availability_zone] = {}
            result[availability_zone][instance_type] = reservation["CapacityReservationId"]
        if result:
            LOGGER.info("Found capacity reservations: %s", result)
            params["availability_zone"] = availability_zone
        else:
            LOGGER.info("No capacity reservations found.")
        cls.reservations = result

    @staticmethod
    def _get_supported_availability_zones(
        ec2,  # noqa: ARG004
        instance_types: List[str],
        region: str,
        availability_zone: str,
    ) -> List[str]:
        # ec2 client in signature is for backward compatibility
        aws_region = AwsRegion(region_name=region)
        first_letter = next((part.strip() for part in (availability_zone or "").split(",") if part.strip()), "")
        preferred = [f"{region}{first_letter}"] if first_letter else []
        return aws_region.get_common_availability_zones(
            instance_types=list(instance_types),
            preferred_azs=preferred,
        )

    @staticmethod
    def is_capacity_reservation_enabled(params: dict) -> bool:
        """Returns True if capacity reservation is enabled."""
        n_db_nodes = params.get("n_db_nodes")
        is_single_dc = (n_db_nodes is not None and len(n_db_nodes) == 1) or params.get("simulated_regions") > 0
        return (
            params.get("cluster_backend") == "aws"
            and params.get("test_id")
            and not params.get("reuse_cluster")
            and params.get("use_capacity_reservation") is True
            and params.get("instance_provision") == "on_demand"
            and is_single_dc
        )

    @classmethod
    def reserve(cls, params) -> None:
        """Reserves capacity for given test params: detects required instance types and counts and creates capacity reservations."""
        if not cls.is_capacity_reservation_enabled(params):
            LOGGER.info("Capacity reservation is not enabled. Skipping reservation.")
            return
        cls.get_cr_from_aws(params)
        if cls.reservations:
            LOGGER.info("Capacity reservation already created. Skipping reservation.")
            return
        region = params.region_names[0]
        test_id = params.get("test_id")
        ec2 = boto3.client("ec2", region_name=region)
        placement_group_arn = None

        if params.get("use_placement_group"):
            response = ec2.describe_placement_groups(Filters=[{"Name": "tag:TestId", "Values": [test_id]}])
            if response["PlacementGroups"]:
                placement_group_arn = [
                    group["GroupArn"] for group in response["PlacementGroups"] if group["State"] == "available"
                ][0]
                LOGGER.info("Using placement group '%s' for capacity reservation.", placement_group_arn)
            else:
                LOGGER.error("Available placement group not found while should.")
                raise CapacityReservationError("Failed to find available placement group.")
        request, duration = cls._get_cr_request_based_on_sct_config(params)
        LOGGER.info("Creating capacity reservation for test %s with request: %s", test_id, request)
        reservations = {}
        for availability_zone in cls._get_supported_availability_zones(
            ec2=ec2,
            instance_types=list(request.keys()),
            region=region,
            availability_zone=params.get("availability_zone"),
        ):
            reservations[availability_zone[-1]] = {}
            LOGGER.info("Creating capacity reservation in %s", availability_zone)
            for instance_type, instance_count in request.items():
                cr_id = cls._create(
                    ec2=ec2,
                    test_id=test_id,
                    availability_zone=availability_zone,
                    instance_type=instance_type,
                    instance_count=instance_count,
                    duration=duration,
                    placement_group_arn=placement_group_arn,
                )
                if cr_id:
                    reservations[availability_zone[-1]][instance_type] = cr_id
                    LOGGER.info("Capacity reservation created for %s", instance_type)
                else:
                    LOGGER.info("Failed to create capacity reservation in %s", availability_zone)
                    cls._cancel_reservations(ec2, reservations)
                    if placement_group_arn:
                        LOGGER.info("waiting 30s before falling back to next AZ to release placement group")
                        time.sleep(30)
                    reservations = {}
                    LOGGER.info("Falling back to next availability zone.")
                    break
            if reservations:
                params["availability_zone"] = availability_zone[-1]
                cls.reservations = reservations
                LOGGER.info(
                    "Capacity reservations created in '%s' az: %s for duration: %s",
                    availability_zone,
                    reservations,
                    duration,
                )
                return

        raise CapacityReservationError("Failed to create capacity reservation in any availability zone.")

    @classmethod
    def get_id(cls, availability_zone, instance_type: str) -> str:
        """Returns capacity reservation id for given instance type for provided az."""
        return cls.reservations[availability_zone][instance_type]

    @staticmethod
    def _create(
        ec2, test_id, availability_zone, instance_type, instance_count, duration, placement_group_arn=None
    ) -> str | None:
        additional_params = {}
        if placement_group_arn:
            additional_params["PlacementGroupArn"] = placement_group_arn
            LOGGER.info("using placement group for CR: %s", placement_group_arn)
        try:
            response = ec2.create_capacity_reservation(
                InstanceType=instance_type,
                InstancePlatform="Linux/UNIX",
                InstanceMatchCriteria="targeted",
                AvailabilityZone=availability_zone,
                InstanceCount=instance_count,
                EndDateType="limited",
                EndDate=datetime.now(timezone.utc) + timedelta(minutes=duration),
                TagSpecifications=[
                    {"ResourceType": "capacity-reservation", "Tags": tags_as_ec2_tags(TestConfig().common_tags())},
                ],
                **additional_params,
            )
            return response["CapacityReservation"]["CapacityReservationId"]
        except Exception as exc:  # noqa: BLE001
            LOGGER.info("Failed to create capacity reservation for %s. Error: %s", instance_type, exc)
            return None

    @classmethod
    def cancel(cls, params) -> None:
        """Cancels all capacity reservations."""
        if not cls.reservations:
            LOGGER.info("No capacity reservations to cancel.")
            return
        ec2 = boto3.client("ec2", region_name=params.region_names[0])
        cls._cancel_reservations(ec2, cls.reservations)
        cls.reservations = {}

    @staticmethod
    def _cancel_reservations(ec2, reservations: Dict[str, Dict[str, str]]) -> None:
        """Cancels all capacity reservations."""
        for reservation in reservations.values():
            for instance_type, cr_id in reservation.items():
                try:
                    ec2.cancel_capacity_reservation(CapacityReservationId=cr_id)
                    LOGGER.info("Capacity reservation %s for %s cancelled successfully.", cr_id, instance_type)
                except ClientError as exp:
                    LOGGER.error("Failed to cancel capacity reservation %s. Error: %s", cr_id, exp)

    @classmethod
    def cancel_all_regions(cls, test_id) -> None:
        """Finds and cancels capacity reservations for all regions in parallel."""
        regions = all_aws_regions()
        if not test_id:
            LOGGER.warning("No test_id provided. Skipping capacity reservation cancellation.")
            return

        def cancel_region(region):
            ec2 = boto3.client("ec2", region_name=region)
            try:
                reservations = ec2.describe_capacity_reservations(
                    Filters=[{"Name": "tag:TestId", "Values": [test_id]}, {"Name": "state", "Values": ["active"]}]
                )
                if not reservations["CapacityReservations"]:
                    LOGGER.info("There are no CRs to remove in region %s.", region)
                for reservation in reservations["CapacityReservations"]:
                    try:
                        ec2.cancel_capacity_reservation(CapacityReservationId=reservation["CapacityReservationId"])
                        LOGGER.info(
                            "Capacity reservation %s in region %s cancelled successfully.",
                            reservation["CapacityReservationId"],
                            region,
                        )
                    except ClientError as exp:
                        LOGGER.error(
                            "Failed to cancel capacity reservation %s in region %s. Error: %s",
                            reservation["CapacityReservationId"],
                            region,
                            exp,
                        )

            except ClientError as exp:
                LOGGER.error("Failed to describe capacity reservations in region %s. Error: %s", region, exp)

        ParallelObject(regions, timeout=60, num_workers=len(regions)).run(cancel_region, ignore_exceptions=True)
