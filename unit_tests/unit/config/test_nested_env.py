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

"""Env vars setting nested options: `SCT_<OPTION>__<KEY>__<KEY>` sets a value at any depth."""

import pytest

from sdcm.sct_config.config import SCTConfiguration
from sdcm.sct_config.helpers import nested_env_key_path, set_nested_env_value


@pytest.fixture
def load_env_options(monkeypatch):
    """Set the given env vars and return the options the env loader reads from them."""

    def load(env: dict[str, str]) -> dict:
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        return SCTConfiguration.model_construct()._load_environment_variables()

    return load


@pytest.mark.parametrize(
    ("env_key", "sep", "expected"),
    [
        pytest.param("SCT_SECTION__PORT", "__", ["port"], id="one-level"),
        pytest.param("SCT_SECTION__RETRY__BACKOFF", "__", ["retry", "backoff"], id="two-levels-lower-cased"),
        pytest.param("SCT_SECTION.Retry.Backoff", ".", ["Retry"], id="dot-first-level-case-kept"),
        pytest.param("SCT_SECTION_OTHER__PORT", "__", None, id="other-option"),
    ],
)
def test_nested_env_key_path(env_key, sep, expected):
    """The `__` form gives every level, lower-cased; the `.` form gives the first level, case kept."""
    assert nested_env_key_path(env_key, "SCT_SECTION", sep) == expected


def test_nested_env_key_path_rejects_empty_key():
    """A trailing `__` raises an error naming the env var."""
    with pytest.raises(ValueError, match="SCT_SECTION__RETRY__ has an empty key"):
        nested_env_key_path("SCT_SECTION__RETRY__", "SCT_SECTION", "__")


def test_set_nested_env_value_creates_dicts_on_the_way():
    """A two-level path adds the value next to the existing keys of its parent dict."""
    target = {"retry": {"attempts": "3"}}

    set_nested_env_value(target, ["retry", "backoff"], "5", "SCT_SECTION__RETRY__BACKOFF")

    assert target == {"retry": {"attempts": "3", "backoff": "5"}}


def test_setting_whole_value_after_its_sub_option_fails():
    """Setting a key whole after env vars set its sub-options raises an error naming the env var."""
    target = {"retry": {"backoff": "5"}}

    with pytest.raises(ValueError, match="SCT_SECTION__RETRY sets `retry` as a whole"):
        set_nested_env_value(target, ["retry"], "{attempts: 3}", "SCT_SECTION__RETRY")


def test_setting_sub_option_of_whole_value_fails():
    """Setting a sub-option of a key another env var sets whole raises an error naming the env var."""
    target = {"retry": "{attempts: 3}"}

    with pytest.raises(ValueError, match="SCT_SECTION__RETRY__BACKOFF sets a sub-option of `retry`"):
        set_nested_env_value(target, ["retry", "backoff"], "5", "SCT_SECTION__RETRY__BACKOFF")


def test_two_level_env_var_merges_into_whole_value_from_env(load_env_options):
    """A two-level env var overrides its key in the whole value from `SCT_<OPTION>` and keeps the other keys."""
    options = load_env_options(
        {
            "SCT_TEARDOWN_VALIDATORS": "{'rackaware': {'enabled': True, 'x': 1}}",
            "SCT_TEARDOWN_VALIDATORS__RACKAWARE__X": "2",
        },
    )

    assert options["teardown_validators"] == {"rackaware": {"enabled": True, "x": "2"}}


@pytest.mark.parametrize(("raw", "expected"), [("false", False), ("True", True), ("2", "2")])
def test_free_form_dict_env_var_reads_true_false_as_bool(load_env_options, raw, expected):
    """`true` and `false` in any case load as booleans in a free-form dict option; other values stay text."""
    options = load_env_options({"SCT_TEARDOWN_VALIDATORS__RACKAWARE__ENABLED": raw})

    assert options["teardown_validators"] == {"rackaware": {"enabled": expected}}


def test_numbered_env_vars_build_a_list(load_env_options):
    """`SCT_<OPTION>__0`, `SCT_<OPTION>__1` build a list in index order."""
    options = load_env_options({"SCT_CONFIG_FILES__0": "a.yaml", "SCT_CONFIG_FILES__1": "b.yaml"})

    assert options["config_files"] == ["a.yaml", "b.yaml"]


def test_env_vars_setting_list_items_and_dict_keys_fail(load_env_options):
    """Numbered and named sub-keys of one option raise an error naming the option."""
    with pytest.raises(ValueError, match="SCT_CONFIG_FILES env vars set both list items and dict keys"):
        load_env_options({"SCT_CONFIG_FILES__0": "a.yaml", "SCT_CONFIG_FILES__0__PATH": "b"})
