import abc
from typing import Any, Dict, List, Union

from pydantic import BaseModel

TagsType = Dict[str, str]


class ProvisionParameters(BaseModel):
    name: str  # Name of the parameter needed only to make distinction between the parameter instances
    region_name: str
    availability_zone: str
    spot: bool  # Signals on whether instance could be revoked by cloud provider
    fleet: bool = False  # AWS: launch through EC2 Fleet whatever the count (`instance_provision: spot_fleet`)
    # AWS EC2 Fleet: hand back what the AZ could launch, rather than rolling it back, so the caller can move the
    # rest into another AZ (spot_fleet DB nodes with logical racks)
    partial: bool = False


class InstanceParamsBase(BaseModel):
    """Base class for instance parameters"""


class InstanceProvisionerBase(BaseModel, metaclass=abc.ABCMeta):
    """Base class for provisioner - a class that provide API to provision instances"""

    @abc.abstractmethod
    def provision(
        self,
        provision_parameters: ProvisionParameters,
        instance_parameters: InstanceParamsBase | List[InstanceParamsBase],
        count: int,
        tags: Union[List[TagsType], TagsType] = None,
        names: List[str] = None,
    ) -> List[Any]:
        pass

    def count_instance_types(self, provision_parameters: ProvisionParameters, instances: List[Any]) -> Dict[str, int]:
        """Count `instances` per instance type actually launched; empty when the provisioner can't tell."""
        return {}
