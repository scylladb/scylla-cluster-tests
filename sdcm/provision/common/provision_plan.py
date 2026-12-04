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
# Copyright (c) 2021 ScyllaDB

import logging
from typing import List

from pydantic import BaseModel

from sdcm.provision.common.provisioner import InstanceParamsBase, InstanceProvisionerBase, ProvisionParameters, TagsType
from sdcm.provision.common.spot_outcome import record_spot_provision_outcome

LOGGER = logging.getLogger(__name__)


class ProvisionPlan(BaseModel):
    provision_steps: List[ProvisionParameters]
    provisioner: InstanceProvisionerBase

    @property
    def name(self):
        return self.__class__.__name__

    def provision_instances(
        self,
        instance_parameters: InstanceParamsBase | List[InstanceParamsBase],
        node_count: int,
        node_tags: List[TagsType],
        node_names: List[str],
    ):
        # The first step is what the test asked for; any later step is a downgrade (spot -> on-demand).
        requested = self.provision_steps[0].name if self.provision_steps else "unknown"
        for provision_parameters in self.provision_steps:
            if instances := self.provisioner.provision(
                provision_parameters=provision_parameters,
                instance_parameters=instance_parameters,
                count=node_count,
                tags=node_tags,
                names=node_names,
            ):
                LOGGER.info(
                    '%s: Instances has been provisioned using "%s":\n%s',
                    self.name,
                    provision_parameters.name,
                    instances,
                )
                # a step that may launch part of the count (EC2 Fleet spill-over) reports what it launched
                launched = len(instances) if provision_parameters.partial else node_count
                self._publish_outcome(requested, provision_parameters, instance_parameters, launched, instances)
                return instances
            else:
                LOGGER.error('%s: Failed to provision instances using "%s"', self.name, provision_parameters.name)
        if self.provision_steps:
            self._publish_outcome(requested, None, instance_parameters, node_count)
        return []

    def _publish_outcome(
        self,
        requested: str,
        realized_parameters: ProvisionParameters | None,
        instance_parameters: InstanceParamsBase | List[InstanceParamsBase],
        node_count: int,
        instances: List | None = None,
    ) -> None:
        """Record requested vs realized provision type, so silent spot->on-demand downgrades are visible.

        One record per instance type actually launched: with several interchangeable types (EC2 Fleet), AWS picks
        among them, so reporting the preferred type for the whole batch would mislabel the rest.
        """
        location = realized_parameters or self.provision_steps[0]
        params_list = instance_parameters if isinstance(instance_parameters, list) else [instance_parameters]
        requested_types = list(dict.fromkeys(getattr(params, "InstanceType", None) for params in params_list))
        type_counts = {}
        if realized_parameters and instances and len(requested_types) > 1:
            type_counts = self.provisioner.count_instance_types(realized_parameters, instances)
        for instance_type, count in (type_counts or {requested_types[0]: node_count}).items():
            record_spot_provision_outcome(
                requested=requested,
                realized=realized_parameters.name if realized_parameters else None,
                region=location.region_name,
                availability_zone=location.availability_zone,
                instance_type=instance_type,
                count=count,
            )
