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
from dataclasses import dataclass

from sdcm.provision.user_data import DISABLE_KHO_BOOTCMD
from sdcm.sct_provision.user_data_objects import SctUserDataObject


@dataclass
class DisableKexecHandoverUserDataObject(SctUserDataObject):
    @property
    def is_applicable(self) -> bool:
        return self.node_type in ("scylla-db", "oracle-db")

    @property
    def bootcmd(self) -> str:
        return DISABLE_KHO_BOOTCMD
