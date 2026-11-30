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

"""Baremetal backend configuration options."""

from typing import ClassVar

from pydantic import BaseModel

from sdcm.sct_config.types import LabHosts, SctField, String, StringOrList


class BaremetalConfigMixin(BaseModel):
    """Baremetal backend.

    Running against pre-existing hosts that SCT does not provision.

    See ``sdcm.sct_config.mixins`` for how these are assembled into ``SCTConfiguration``.
    """

    #: Section title used to group this mixin's options in the generated documentation.
    config_group: ClassVar[str] = "Baremetal backend"

    db_nodes_private_ip: StringOrList = SctField(
        description="Private IP addresses of DB nodes. Can be a single IP, a list of IPs, or an expression that evaluates to a list.",
    )
    db_nodes_public_ip: StringOrList = SctField(
        description="Public IP addresses of DB nodes. Can be a single IP, a list of IPs, or an expression that evaluates to a list.",
    )
    loaders_private_ip: StringOrList = SctField(
        description="Private IP addresses of loader nodes. Loaders are used for running stress tests or other workloads against the DB. Can be a single IP, a list of IPs, or an expression that evaluates to a list.",
    )
    loaders_public_ip: StringOrList = SctField(
        description="Public IP addresses of loader nodes. These IPs are used for accessing the loaders from outside the private network. Can be a single IP, a list of IPs, or an expression that evaluates to a list.",
    )
    monitor_nodes_private_ip: StringOrList = SctField(
        description="Private IP addresses of monitor nodes. Monitoring nodes host monitoring tools like Prometheus and Grafana for DB performance monitoring. Can be a single IP, a list of IPs, or an expression that evaluates to a list.",
    )
    monitor_nodes_public_ip: StringOrList = SctField(
        description="Public IP addresses of monitor nodes. These IPs are used for accessing the monitoring tools from outside the private network. Can be a single IP, a list of IPs, or an expression that evaluates to a list.",
    )
    s3_baremetal_config: String = SctField(
        description="Configuration for S3 in baremetal setups. This includes details such as endpoint URL, access key, secret key, and bucket name.",
    )
    lab_hosts: LabHosts | None = SctField(
        description="The Jenkins agents that a lab run holds for each role. An entry is a node name, "
        "`runner` (the agent the run is on), or a label with a count. "
        "The hosts of each role must match `n_db_nodes`, `n_loaders` and `n_monitor_nodes`.<br>"
        "YAML example:<br>"
        "lab_hosts:<br>"
        "&nbsp;&nbsp;db: [{label: lab-baremetal, count: 3}]<br>"
        "&nbsp;&nbsp;loader: [runner, {label: lab-baremetal}]<br>"
        "&nbsp;&nbsp;monitor: [runner]",
    )

    def validate_lab_hosts(self) -> None:
        """Reject `lab_hosts` on another backend, with more than one DC, or when a role's hosts differ from its node count."""
        if not (lab_hosts := self.lab_hosts):
            return
        if (backend := self.cluster_backend) != "baremetal":
            raise ValueError(f"lab_hosts needs cluster_backend: baremetal, got {backend!r}")
        entries = lab_hosts.entries()
        for role, count_param in (("db", "n_db_nodes"), ("loader", "n_loaders"), ("monitor", "n_monitor_nodes")):
            counts = getattr(self, count_param) or []
            if len(counts) > 1:
                raise ValueError(f"lab_hosts runs one DC, but {count_param} is {counts}")
            expected = sum(counts)
            if (hosts := len(entries[role])) != expected:
                raise ValueError(f"lab_hosts names {hosts} {role} host(s), but {count_param} is {expected}")
