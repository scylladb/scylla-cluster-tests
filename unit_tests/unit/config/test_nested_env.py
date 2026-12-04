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

from sdcm.sct_config.helpers import nested_env_key_path, set_nested_env_value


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
    assert nested_env_key_path(env_key, "SCT_SECTION", sep) == expected


def test_set_nested_env_value_creates_dicts_on_the_way():
    target = {"retry": {"attempts": "3"}}

    set_nested_env_value(target, ["retry", "backoff"], "5", "SCT_SECTION__RETRY__BACKOFF")

    assert target == {"retry": {"attempts": "3", "backoff": "5"}}


def test_setting_whole_value_after_its_sub_option_fails():
    target = {"retry": {"backoff": "5"}}

    with pytest.raises(ValueError, match="SCT_SECTION__RETRY sets `retry` as a whole"):
        set_nested_env_value(target, ["retry"], "{attempts: 3}", "SCT_SECTION__RETRY")


def test_setting_sub_option_of_whole_value_fails():
    target = {"retry": "{attempts: 3}"}

    with pytest.raises(ValueError, match="SCT_SECTION__RETRY__BACKOFF sets a sub-option of `retry`"):
        set_nested_env_value(target, ["retry", "backoff"], "5", "SCT_SECTION__RETRY__BACKOFF")
