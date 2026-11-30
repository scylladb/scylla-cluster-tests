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

"""
Custom Pydantic types, input converters and the SctField descriptor used by the SCT configuration.

Note: this module shadows the stdlib ``types`` module for code inside the ``sdcm.sct_config``
package; use absolute imports if you ever need the stdlib one here.
"""

import ast
import dataclasses
import pathlib
import re
from typing import List, Union

import yaml
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, RootModel, field_validator, model_validator
from pydantic.fields import FieldInfo
from pydantic.functional_validators import BeforeValidator
from pydantic.types import confloat
from typing_extensions import Annotated

from sdcm.utils.adaptive_timeouts import Operations

#: Accepted string spellings of true/false, matching what `distutils.util.strtobool` accepted.
_TRUTHY = frozenset({"y", "yes", "t", "true", "on", "1"})
_FALSY = frozenset({"n", "no", "f", "false", "off", "0"})


def strtobool(value: str) -> bool:
    """Convert a truthy/falsy string to a bool.

    Replaces `distutils.util.strtobool`: `distutils` left the standard library in Python 3.12, and
    only resolves today through setuptools' shim -- so the import worked by accident of setuptools
    being installed, while `pyproject.toml` still allows 3.12 and 3.13. Accepts exactly the same
    spellings, and raises ValueError on anything else, as before.
    """
    normalised = str(value).strip().lower()
    if normalised in _TRUTHY:
        return True
    if normalised in _FALSY:
        return False
    raise ValueError(f"invalid truth value {value!r}")


class IgnoredType:
    pass


@dataclasses.dataclass(frozen=True)
class InputType:
    """Metadata for Annotated type aliases that describes the accepted input format.

    Attach this to a type alias so the doc generator can show what values users
    may write in YAML / environment variables, which is often wider than the
    normalised Python output type.

    Example::

        IntOrList = Annotated[
            list[int],
            BeforeValidator(int_or_list_or_eval),
            InputType("int | list[int]"),
        ]
    """

    description: str


def is_ignored_field(field) -> bool:
    """Check if a field is annotated with IgnoredType and should be skipped."""
    return any(isinstance(m, type) and issubclass(m, IgnoredType) for m in getattr(field, "metadata", []))


def _str(value: str | None) -> str | None:
    """Pass through a string (or None) unchanged; reject any other type."""
    if value is None:
        return value
    if isinstance(value, str):
        return value
    raise ValueError(f"{value} isn't a string, it is '{type(value)}'")


String = Annotated[str | None, BeforeValidator(_str), Field(json_schema_extra={"appendable": True})]


def _check_file_exists(value: str) -> None:
    """Validate that a file path points to an existing file.

    This is called at verification time (check_required_files), not during
    config construction, so that YAML defaults can be loaded without the
    referenced files needing to exist on disk yet.
    """
    file_path = pathlib.Path(value).expanduser()
    if not file_path.is_file():
        raise ValueError(f"{value} isn't an existing file")


def str_or_list_or_eval(value: Union[str, List[str], None]) -> List[str] | None:
    """Convert a config value into a list of strings.

    Accepts:
    - None -> None
    - str -> [str]  (always wrapped in a list)
    - str containing a Python list literal of strings (e.g. "['a', 'b']") -> list[str]
    - list[str] -> list[str]  (elements must already be strings; no coercion)

    All list elements must be strings. Non-string elements raise ValueError.
    """
    if value is None:
        return None

    if isinstance(value, str):
        try:
            parsed = ast.literal_eval(value.strip())
        except ValueError, SyntaxError:
            # literal_eval failed — treat the whole input as a plain string.
            return [value] if value else []

        # some values may be json encoded strings, so they pass trough
        if isinstance(parsed, str):
            return [parsed] if parsed else []

        if not isinstance(parsed, list):
            raise ValueError(f"{value} parsed to {parsed}, expected a list of strings")

        value = parsed  # fall through to list validation below

    if isinstance(value, list):
        for el in value:
            if not isinstance(el, str):
                raise ValueError(f"List element {el} isn't a string in {value}")
        return value

    raise ValueError(f"{value} (type {type(value).__name__}) isn't a valid string or list[str]")


#: Config type that always returns list[str]. Accepts str, list[str], or evaluable expressions.
StringOrList = Annotated[
    list[str],
    BeforeValidator(str_or_list_or_eval),
    InputType("str | list[str]"),
    Field(json_schema_extra={"appendable": True}),
]


def int_or_list_or_eval(value: str | int | list[int]) -> list[int] | None:
    """Coerce value to a single int or a list of ints.

    Accepts:
    - None -> None
    - int -> list[int]
    - list[int] ->  list[int]
    - str containing a single integer (e.g. from an env var) -> list[int]
    - str containing a Python list literal of ints (e.g. "[2, 2]" from an env var) -> list[int]

    List elements must already be ints; string elements (e.g. ["3", "1"]) are rejected.
    Space-separated strings (e.g. '3 3') are no longer accepted.
    Use a YAML list instead: [3, 3].
    """
    if value is None:
        return None

    # bool is a subclass of int in Python, so we need to exclude bools explicitly to avoid accepting True/False as valid ints.
    if isinstance(value, int) and not isinstance(value, bool):
        return [value]

    if isinstance(value, list):
        for v in value:
            if not isinstance(v, int) or isinstance(v, bool):
                raise ValueError(f"List element {v} isn't an integer in {value}")
        return value

    if isinstance(value, str):
        # Try literal_eval first — handles "[2, 2]", "[3]", "3", etc.
        try:
            parsed = ast.literal_eval(value.strip())
        except ValueError, SyntaxError:
            pass
        else:
            if isinstance(parsed, list):
                return int_or_list_or_eval(parsed)  # recursively validate list elements
            if isinstance(parsed, int) and not isinstance(parsed, bool):
                return [parsed]

    raise ValueError(f"{value} (type {type(value).__name__}) isn't a valid int or list[int]")


IntOrList = Annotated[list[int], BeforeValidator(int_or_list_or_eval), InputType("int | list[int]")]


def positive_int_or_none(value: str | int | None) -> int | None:
    """Return None for None or a blank string, else a positive int; zero and anything else raise."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    number = value
    if isinstance(value, str):
        try:
            number = int(value.strip())
        except ValueError:
            pass
    if isinstance(number, int) and not isinstance(number, bool) and number >= 1:
        return number
    raise ValueError(f"{value} (type {type(value).__name__}) isn't a positive int or empty")


# Config type for an optional positive count: None or a blank string means "not set".
OptionalPositiveInt = Annotated[int | None, BeforeValidator(positive_int_or_none)]


def positive_int_auto_or_none(value: str | int | None) -> int | str | None:
    """Return "auto" for that word in any case, else what positive_int_or_none returns."""
    if isinstance(value, str) and value.strip().lower() == "auto":
        return "auto"
    return positive_int_or_none(value)


OptionalPositiveIntOrAuto = Annotated[
    int | str | None, BeforeValidator(positive_int_auto_or_none), InputType("int | 'auto'")
]


def dict_or_str(value: dict | str | None) -> dict | None:
    """Coerce a dict, or a Python/YAML literal string holding a mapping, into a dict."""
    if value is None:
        return None
    elif isinstance(value, str):
        try:
            result = ast.literal_eval(value)
            if isinstance(result, dict):
                return result
        except Exception:  # noqa: BLE001
            pass

        # ast.literal_eval() can fail on some strings (e.g. which contain lowercased booleans), try parsing such strings
        # using yaml.safe_load()
        try:
            result = yaml.safe_load(value)
            if isinstance(result, dict):
                return result
        except Exception:  # noqa: BLE001
            pass

        raise ValueError(f'"{value}" isn\'t a dict')

    if isinstance(value, dict):
        return value

    raise ValueError(f'"{value}" isn\'t a dict')


def yaml_from_str(value):
    """Parse a string value (e.g. a whole option from an ``SCT_*`` env var) as YAML/JSON; pass anything else through."""
    if isinstance(value, str):
        return yaml.safe_load(value)
    return value


#: Config type that always returns dict. Accepts dict or string parseable as dict (via literal_eval or yaml).
DictOrStr = Annotated[
    dict,
    BeforeValidator(dict_or_str),
    InputType("dict | YAML/JSON string"),
]


class AdaptiveTimeoutMultipliers(RootModel):
    """Per-operation multipliers for adaptive timeouts.

    Keys must be valid operation names from Operations enum (operation.value[0]),
    e.g. decommission, remove_node, new_node, repair, rebuild, etc.
    Missing keys default to multiplier 1.

    YAML config example::

        adaptive_timeout_multipliers:
          decommission: 4
          new_node: 4
          remove_node: 4

    Environment variable examples:

        SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS="{'decommission': 2, 'new_node': 3}"

    Or using dot-notation (same pattern as SCT_STRESS_IMAGE.*):

        SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS.decommission=4
        SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS.new_node=3

    Or using double-underscore notation (bash-exportable, dots are invalid
    in bash variable names):

        SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS__decommission=4
        SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS__new_node=3
    """

    root: dict[str, confloat(gt=0)] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _validate_operations(cls, value):
        """Reject multiplier keys that are not known adaptive-timeout operation names."""
        if not isinstance(value, dict):
            return value

        valid_keys = {op.value[0] for op in Operations}
        for key in value.keys():
            if key not in valid_keys:
                raise ValueError(f"Unknown operation key '{key}'. Valid keys: {sorted(valid_keys)}")
        return value

    def get_multiplier(self, operation_key: str) -> float:
        """Return multiplier for the given operation key, or 1.0 if not configured."""
        return float(self.root.get(operation_key, 1.0))


class GrafanaPanelScreenshot(BaseModel):
    """Capture a Grafana panel, or a whole dashboard when `panel_title` is omitted -- no Python code changes needed.

    YAML example::

        grafana_screenshot_panels:
          - dashboard_title: "Gemini"
          - dashboard_title: "Detailed"
            panel_title: "LSA total memory"
          - dashboard_title: "Overview"
            panel_title: "Total Disk Usage"
            resolution: [1920, 800]
    """

    dashboard_title: str = Field(description="Grafana dashboard title (substring match used for search)")
    panel_title: str | None = Field(
        default=None, description="Panel title within the dashboard (substring match); omit for the whole dashboard"
    )
    resolution: tuple[int, int] = Field(default=(1920, 4000), description="Screenshot resolution (width, height)")

    @property
    def title(self) -> str:
        return self.dashboard_title

    @property
    def name(self) -> str:
        slug = "-".join(filter(None, (self.dashboard_title, self.panel_title))).lower()
        return re.sub(r"[^\w\-]", "_", slug)


class LabHostsFromLabel(BaseModel):
    """`count` different Jenkins agents that carry `label`."""

    model_config = ConfigDict(extra="forbid")

    label: str = Field(description="A Jenkins label")
    count: PositiveInt = Field(default=1, description="How many different agents with the label")


LabHost = str | LabHostsFromLabel  # str: a Jenkins node name, or "runner" (the agent the run is on)


class LabHosts(BaseModel):
    """The Jenkins agents that a lab run holds for each role.

    YAML example::

        lab_hosts:
          db:      [{label: lab-baremetal, count: 3}]
          loader:  [runner, {label: lab-baremetal}]
          monitor: [runner]
    """

    model_config = ConfigDict(extra="forbid")  # a misspelled role must fail, not drop its hosts

    db: list[LabHost]
    loader: list[LabHost]
    monitor: list[LabHost] = []

    @field_validator("db", "loader", "monitor")
    @classmethod
    def _check_entries(cls, value: list[LabHost]) -> list[LabHost]:
        names = [entry for entry in value if isinstance(entry, str)]
        if repeated := sorted({name for name in names if names.count(name) > 1}):
            raise ValueError(f"lab_hosts names {repeated} more than once in one role, which holds each host once")
        for entry in value:
            name = entry if isinstance(entry, str) else entry.label
            if "#" in name:
                raise ValueError(f"lab_hosts entry {name!r} holds '#', which get-lab-hosts keeps for its own suffixes")
        return value

    def entries(self) -> dict[str, list[str]]:
        """One entry per host for each role, as the Jenkins hold step reads them.

        A label entry expands to `<label>#<role><n>`, numbered per role, so each one holds its own agent.
        A node name, and `runner`, stays as written: the same entry in two roles is the same host.
        """
        result = {}
        for role in ("db", "loader", "monitor"):
            hosts, index = [], 0
            for entry in getattr(self, role):
                if isinstance(entry, str):
                    hosts.append(entry)
                    continue
                for _ in range(entry.count):
                    index += 1
                    hosts.append(f"{entry.label}#{role}{index}")
            result[role] = hosts
        return result


def dict_or_str_or_pydantic(value: dict | str | BaseModel | None) -> dict | BaseModel | None:
    """Like `dict_or_str`, but also passes an already-built pydantic model through untouched."""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            return ast.literal_eval(value)
        except Exception:  # noqa: BLE001
            pass

    if isinstance(value, (dict, BaseModel)):
        return value

    raise ValueError(f'"{value}" isn\'t a dict, str or Pydantic model')


DictOrStrOrPydantic = Annotated[dict | str | BaseModel, BeforeValidator(dict_or_str_or_pydantic)]


def _boolean(value):
    """Coerce a bool, or a truthy/falsy string such as "true"/"no"/"1", into a bool."""
    if value is None:
        return None
    elif isinstance(value, bool):
        return value
    elif isinstance(value, str):
        return bool(strtobool(value))
    else:
        raise ValueError(f"{type(value)} isn't a boolean")


Boolean = Annotated[bool, BeforeValidator(_boolean)]


class SctField(FieldInfo):
    """Custom field class for SCT configuration fields.

    This class extends Pydantic's FieldInfo to support SCT-specific metadata.

    Args:
        *args: Positional arguments passed to Pydantic FieldInfo
        **kwargs: Keyword arguments including:
            - description (str): Field description for documentation
            - default: Default value for the field
            - appendable (bool): Whether this field supports the '++' append syntax
                                 in configuration files. When True, values can be
                                 appended using '++value' for strings or ['++', 'value']
                                 for lists. Some types (String, StringOrList) are
                                 appendable by default. Other types like version strings
                                 or region names should set appendable=False.
                                 See merge_dicts_append_strings() for implementation.
            - Other Pydantic Field parameters (validation_alias, etc.)

    Example:
        ```python
        my_field: str = SctField(
            description="Example field",
            appendable=True,  # Allow ++append syntax
        )
        ```
    """

    def __init__(self, *args, **kwargs):
        """Default the field to None (unless it has a `default_factory`) and move SCT-specific keys into `json_schema_extra`."""
        if "default_factory" not in kwargs:
            kwargs.setdefault("default", None)
        extra = {k: v for k, v in kwargs.items() if k in ("appendable",)}
        kwargs.setdefault("json_schema_extra", extra)
        # remove extra keys from kwargs since we moved them to json_schema_extra
        for key in extra:
            kwargs.pop(key, None)
        super().__init__(*args, **kwargs)
