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

"""Nemesis (chaos testing) configuration options."""

from typing import ClassVar

from pydantic import BaseModel

from sdcm.sct_config.types import Boolean, IntOrList, SctField, String, StringOrList


class NemesisConfigMixin(BaseModel):
    """Nemesis (chaos testing).

    Which disruptions run, how often, and how targets are selected.

    See ``sdcm.sct_config.mixins`` for how these are assembled into ``SCTConfiguration``.
    """

    #: Section title used to group this mixin's options in the generated documentation.
    config_group: ClassVar[str] = "Nemesis (chaos testing)"

    nemesis_add_node_cnt: int = SctField(
        description="""Add/remove nodes during GrowShrinkCluster nemesis""",
    )
    nemesis_class_name: StringOrList = SctField(
        description="""
                Nemesis class to use (possible types in sdcm.nemesis).
                Supported syntax:
                - nemesis_class_name: "NemesisName"
                  Run one nemesis in a single thread.
                - nemesis_class_name: ["NemesisA", "NemesisB"]
                  Run NemesisA and NemesisB each in their own thread.
                - nemesis_class_name: ["SisyphusMonkey", "SisyphusMonkey"]
                  Run two SisyphusMonkey threads in parallel.
                Note: the former 'Class:N' count syntax (e.g. "ChaosMonkey:2") and
                space-separated strings (e.g. "DisruptiveMonkey NonDisruptiveMonkey") are no
                longer supported. Use an explicit YAML list instead.
        """,
    )
    nemesis_double_load_during_grow_shrink_duration: int = SctField(
        description="After growing (and before shrink) in GrowShrinkCluster nemesis it will double the load for provided duration.",
    )
    nemesis_during_prepare: Boolean = SctField(
        description="""Run nemesis during prepare stage of the test""",
    )
    nemesis_filter_seeds: Boolean = SctField(
        description="""If true runs the nemesis only on non seed nodes""",
    )
    nemesis_grow_shrink_instance_type: String = SctField(
        description="""Instance type to use for adding/removing nodes during GrowShrinkCluster nemesis""",
    )
    nemesis_interval: int = SctField(
        description="""Nemesis sleep interval to use if None provided specifically in the test""",
    )
    nemesis_multiply_factor: int = SctField(
        description="Multiply the list of nemesis to execute by the specified factor",
    )
    nemesis_seed: IntOrList = SctField(
        description="""Seed for the per-runner random generator (NemesisRunner.random) that drives the
        disruption order, target node choice and every other random decision a nemesis makes, so a run
        can be replayed. A single value is broadcast to all nemesis threads, a list maps one seed per
        entry of nemesis_class_name. 0 is a valid seed. Unset: SCT picks one per thread in setUp and
        writes the list back, so the run configuration in Argus always shows the seeds used.""",
    )
    nemesis_selector: StringOrList = SctField(
        description="""nemesis_selector gets a list of "nemesis properties" and filters IN all the nemesis that has
        ALL the properties in that list which are set to true (the intersection of all properties).
        (In other words filters out all nemesis that doesn't ONE of these properties set to true)
        IMPORTANT: An unknown property name evaluates to False, so NO nemesis is selected and the run fails.
        For FixedOrderMonkey, it is instead a comma-separated ordered list of nemesis class names
        (e.g. "DecommissionMonkey, RepairMonkey"), executed in that order and repeated once exhausted.""",
    )
    nemesis_sequence_sleep_between_ops: int = SctField(
        description="""Sleep interval between nemesis operations for use in unique_sequence nemesis kind of tests""",
    )
    # Temporary solution. We do not want to run SLA nemeses during not-SLA test until the feature is stable
    sla: Boolean = SctField(
        description="run SLA nemeses if the test is SLA only",
    )
