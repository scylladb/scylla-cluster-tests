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
Helper functions for the SCT configuration: appendable-option merging, environment sub-key
parsing, region counting and docker-image defaults loading.
"""

import copy
import json
import os
import pathlib
from functools import lru_cache

import anyconfig
from pydantic import BaseModel, RootModel

from sdcm import sct_abs_path
from sdcm.sct_config.types import is_ignored_field, yaml_from_str
from sdcm.utils.nested_env_key import nested_env_subkey


def _nested_env_subkey(env_key: str, field_env: str, sep: str) -> str | None:
    """Return the nested sub-key of *env_key* for *field_env* under separator *sep*, or None if it doesn't nest under it.

    Delegates the anchored splitting itself to `nested_env_subkey` (see
    sdcm.utils.nested_env_key) so that, e.g., SCT_SIZING_DB_ORACLE__vcpu is
    never wrongly claimed by field `sizing_db`, and a single underscore inside
    a field name (like SCT_INSTANCE_TYPE_DB) is never mistaken for a
    separator.

    *sep* is required: the caller is always iterating NESTED_ENV_SEPARATORS itself
    (see `_load_environment_variables`, which needs "." matches applied before
    "__" ones for deterministic last-write-wins precedence), so there is no
    "check every separator" convenience mode here to keep in sync with that order.

    The "__" form is lower-cased (bash-exportable env vars are conventionally
    upper-case, but sub-keys like operation names are lower-case); the "."
    form keeps its existing case-preserving behaviour for backwards
    compatibility. This means the two forms are NOT drop-in equivalents for
    non-lowercase sub-keys consumed by case-sensitive lookups: prefer
    uppercase sub-keys with "__" (they'll be lowered, matching the common
    convention) rather than relying on ".", whose case is passed through
    verbatim.

    Returns the first sub-key level only: SCT_STRESS_IMAGE__foo__bar resolves to
    "foo". `nested_env_key_path` returns every "__" level.
    """
    sub_key = nested_env_subkey(env_key, field_env, sep)
    if sub_key is None:
        return None
    return sub_key.lower() if sep == "__" else sub_key


def nested_env_key_path(env_key: str, field_env: str, sep: str) -> list[str] | None:
    """Return the sub-key path of *env_key* below *field_env*, or None if it doesn't nest under it.

    The "__" form nests to any depth, lower-cased: SCT_SECTION__SUB_SECTION__FIELD under
    SCT_SECTION gives ["sub_section", "field"]. The "." form gives its first level only, case kept.
    Raises ValueError when a "__" level is empty, as in SCT_SECTION__SUB_SECTION__.
    """
    sub_key = _nested_env_subkey(env_key, field_env, sep)
    if sub_key is None:
        return None
    if sep != "__":
        return [sub_key]
    path = env_key[len(field_env) + len(sep) :].lower().split(sep)
    if not all(path):
        raise ValueError(f"{env_key} has an empty key between `__` separators")
    return path


def set_nested_env_value(target: dict, path: list[str], value, env_key: str) -> None:
    """Set *value* at *path* in *target*, creating the dicts on the way.

    Raises ValueError when *env_key* sets a sub-option of a value another env var sets whole.
    """
    *parents, leaf = path
    node = target
    for part in parents:
        node = node.setdefault(part, {})
        if not isinstance(node, dict):
            raise ValueError(f"{env_key} sets a sub-option of `{part}`, which another env var sets as a whole")
    if isinstance(node.get(leaf), dict):
        raise ValueError(f"{env_key} sets `{leaf}` as a whole, which other env vars set sub-options of")
    node[leaf] = value


def env_bool_or_str(value: str) -> bool | str:
    """Return True or False for "true" or "false" in any case, else *value* unchanged.

    Free-form dict options keep env values as text, so this turns
    SCT_TEARDOWN_VALIDATORS__RACKAWARE__ENABLED=false into False.
    """
    return {"true": True, "false": False}.get(value.lower(), value)


def is_config_option_appendable(option_name: str, model: type[BaseModel]) -> bool:
    """True if *option_name* supports the `++` append syntax in config files and env vars."""
    for field_name, field in model.model_fields.items():
        if is_ignored_field(field):
            continue
        if field_name == option_name:
            extra = field.json_schema_extra
            return bool(extra and extra.get("appendable", False))
    raise ValueError(f"Option {option_name} not found in {model.__name__} fields")


def is_append(value) -> bool:
    """True if *value* uses the `++` append syntax: a string starting with `++` or a list whose first item is `++`."""
    if isinstance(value, str):
        return value.startswith("++")
    return isinstance(value, list) and bool(value) and isinstance(value[0], str) and value[0].startswith("++")


def appended(current, value):
    """Return *current* with the `++` *value* appended: string to string, list items to list."""
    if isinstance(value, str):
        current = "" if current is None else current
        current += value[2:]
        return current
    return [*(current or []), *value[1:]]


def merged_into_model(current: BaseModel, update: dict) -> dict:
    """Return the values set on *current* merged with *update*, ready to validate into *current*'s model.

    Nested models merge field by field, recursively; dicts merge key by key; `++` appends on an
    appendable field; any other value replaces the earlier one. A YAML/JSON string given for a
    nested model, list or dict (e.g. a whole section from `SCT_AGENT`) is parsed first, then merged.

    Example::

        current = AgentConfig(enabled=False, port=16000, log_level="info")
        merged_into_model(current, {"enabled": True, "log_level": "debug"})
        # {'enabled': True, 'port': 16000, 'log_level': 'debug'}
        #  replaced         kept           replaced
    """
    merged = current.model_dump(exclude_unset=True)
    fields = type(current).model_fields
    for key, given in update.items():
        existing = getattr(current, key) if key in fields else merged.get(key)
        parse = isinstance(given, str) and isinstance(existing, (BaseModel, list, dict)) and not is_append(given)
        value = yaml_from_str(given) if parse else given
        if is_append(value):
            extra = fields[key].json_schema_extra if key in fields else None
            assert extra and extra.get("appendable"), f"Option {key} is not appendable"
            merged[key] = appended(merged.get(key), value)
        elif isinstance(value, dict) and isinstance(existing, BaseModel) and not isinstance(existing, RootModel):
            merged[key] = merged_into_model(existing, value)
        elif isinstance(value, dict) and isinstance(merged.get(key), dict):
            anyconfig.merge(merged[key], value, ac_merge=anyconfig.MS_DICTS)
        else:
            merged[key] = value
    return merged


def merge_dicts_append_strings(d1, d2, model: type[BaseModel]):
    """
    Merge two dictionaries, while having option
    to append string if the value starts with '++'
    and append list if first item is '++'

    A dict merged into a pydantic-model value (a section or a model-typed option) merges field by
    field at every depth, see `merged_into_model`.
    """
    for key, value in copy.deepcopy(d2).items():
        if is_append(value):
            assert is_config_option_appendable(key, model), f"Option {key} is not appendable"
            d1[key] = appended(d1[key] if key in d1 else None, value)
            del d2[key]
        elif isinstance(value, dict) and key in d1 and isinstance(d1[key], BaseModel):
            d2[key] = merged_into_model(d1[key], value)

    anyconfig.merge(d1, d2, ac_merge=anyconfig.MS_DICTS)


@lru_cache(maxsize=1024)
def parse_config_file(path: str) -> dict:
    """Parse one config file. Each file is read once per process.

    Args:
        path: Path of the config file.

    Returns:
        The parsed content. An empty file gives an empty dict. The dict is shared by all callers.

    Raises:
        OSError: The file cannot be read.
    """
    return anyconfig.load(path) or {}


def load_config_files(paths) -> dict:
    """Load config files and merge them in order, the same way `anyconfig.load(paths)` merges them.

    Each file is parsed once per process. Repeated `SCTConfiguration()` instantiations (lint-pipelines
    workers, unit tests) reuse that parse instead of paying anyconfig's plugin scan and the YAML parse again.

    Args:
        paths: Paths of the config files. A later file overrides an earlier one.

    Returns:
        A new dict with the merged content of the files.

    Raises:
        OSError: A file is missing or cannot be read.
    """
    merged = {}
    for path in paths:
        anyconfig.merge(merged, copy.deepcopy(parse_config_file(str(path))), ac_merge=anyconfig.MS_DICTS)
    return merged


def count_regions(region_string: str) -> int:
    """Count the number of regions in a region string.

    Handles JSON arrays ('["us-east-1","eu-west-1"]'), space-separated
    strings ('us-east-1 eu-west-1'), and single region strings.
    """
    if not region_string:
        return 1
    try:
        regions = json.loads(region_string.replace("'", '"'))
        if isinstance(regions, list):
            return len(regions)
    except json.JSONDecodeError, ValueError:
        # Not a JSON array — fall through to treat as a plain string
        pass
    if " " in region_string:
        return len(region_string.split())
    return 1


@lru_cache(maxsize=1)
def _load_docker_images_defaults_cached():
    """Load and cache docker image defaults from YAML files.

    Cached at module level so repeated SCTConfiguration() instantiations
    (e.g. in lint-pipelines workers) don't re-read and re-parse the same
    YAML files from disk each time.
    """
    docker_images_dir = pathlib.Path(sct_abs_path("defaults/docker_images"))
    if docker_images_dir.is_dir():
        yaml_files = []
        for root, _, files in os.walk(docker_images_dir):
            yaml_files.extend([os.path.join(root, f) for f in files if f.endswith(".yaml")])
        if yaml_files:
            docker_images_defaults = anyconfig.load(yaml_files)
            return {key: value.get("image") for key, value in docker_images_defaults.items()}
    return None


#: First Scylla release whose Docker image entrypoint accepts the `--dc`/`--rack` arguments.
DOCKER_RACK_ARG_MIN_VERSION = "2026.1.0-dev"


def simulated_racks_enabled(params) -> bool:
    """True when simulated racks actually take effect.

    Racks need both more than one rack and more than one DB node to spread over.  A single-node
    cluster stays in one rack whatever `simulated_racks` says: the snitch auto-resolution leaves
    `endpoint_snitch` alone, so nothing ever reads the rack.  It must therefore not pay any of the
    cost of racks either -- in particular the Scylla >= 2026.1 requirement of the Docker
    `--dc`/`--rack` entrypoint arguments, which older images reject outright.

    Kept in one place because three call sites have to agree on it: the Docker version check and
    the snitch auto-resolution in `SCTConfiguration.__init__`, and the `--dc`/`--rack` injection in
    `NodeContainerMixin.node_container_run_args`.  `n_db_nodes` is the configured topology and is
    never mutated at runtime, so growing a cluster does not change the answer mid-test.
    """
    return (params.get("simulated_racks") or 0) > 1 and sum(params.get("n_db_nodes") or []) > 1
