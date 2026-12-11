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

"""Config models of a `nemesis.runners` entry, shared by the `nemesis` section and the runners.

A leaf module: it imports only pydantic, so both ``sdcm.sct_config`` and ``sdcm.nemesis`` import it.
"""

from typing import ClassVar

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, model_serializer


class RunnerConfig(BaseModel):
    """Options every runner accepts in its `nemesis.runners` entry.

    ``None`` takes the value from the `nemesis` defaults (see ``NemesisConfig.resolve``). A
    runner with options of its own subclasses this model, or ``NemesisRunnerConfig``, and points
    its ``config_model`` at the subclass. Resolution fills only the options the model declares.
    """

    model_config = ConfigDict(extra="forbid")

    #: Runner the entry starts; set on the per-runner entry models built when the `nemesis` option is parsed.
    runner_class: ClassVar[type]

    class_name: str | None = Field(default=None, description="Runner class the entry belongs to")
    interval: PositiveInt | None = Field(default=None, description="Minutes to sleep between disruptions")
    seed: int | None = Field(default=None, description="Seed for the runner's random choices")
    filter_seeds: bool | None = Field(default=None, description="Target only non-seed nodes")

    @model_serializer(mode="wrap")
    def serialize_as_entry(self, handler):
        """Dump an entry in its YAML form, ``{<RunnerClass>: {<options>}}``, with only the options it sets."""
        data = {key: value for key, value in handler(self).items() if value is not None}
        class_name = data.pop("class_name", None)
        return {class_name: data} if class_name else data

    def check_disruptions(self, disruption_names: frozenset[str]) -> None:
        """Raise ``ValueError`` when the config names a nemesis class outside ``disruption_names``."""


class NemesisRunnerConfig(RunnerConfig):
    """Options of a runner that selects its disruptions by `selector` and shuffles them."""

    selector: str | None = Field(default=None, description="Nemesis selector filtering the disruptions")
    multiply_factor: PositiveInt | None = Field(
        default=None, description="How many times the disruption list is repeated before shuffling"
    )
