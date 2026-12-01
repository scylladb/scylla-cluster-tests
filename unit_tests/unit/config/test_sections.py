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

"""Config sections: how a later layer merges into a section, and what a section accepts."""

import pydantic
import pytest
import yaml

from sdcm import sct_config
from sdcm.sct_config.helpers import merge_dicts_append_strings, merged_into_model
from sdcm.sct_config.sections import ConfigSection
from sdcm.sct_config.types import SctField


class RetrySection(ConfigSection):
    """Nested section with two optional int fields, for the nested merge tests."""

    attempts: int | None = SctField(description="Attempts")
    backoff: int | None = SctField(description="Seconds between attempts")


class SampleSection(ConfigSection):
    """Section with plain, appendable and nested-section fields to merge layers into."""

    port: int | None = SctField(description="Port")
    level: str | None = SctField(description="Log level")
    args: str | None = SctField(description="Extra arguments", appendable=True)
    hosts: list[str] | None = SctField(description="Hosts", appendable=True)
    retry: RetrySection = SctField(default_factory=RetrySection, description="Retries")
    labels: dict[str, str] | None = SctField(description="Labels")


class SampleRoot(pydantic.BaseModel):
    """Root config with plain, appendable, dict, and section options."""

    port: int | None = SctField(description="Port")
    args: str | None = SctField(description="Extra arguments", appendable=True)
    hosts: list[str] | None = SctField(description="Hosts", appendable=True)
    labels: dict[str, str] | None = SctField(description="Labels")
    sample: SampleSection = SctField(default_factory=SampleSection, description="Sample section")


def merge(current: SampleSection, update: dict) -> SampleSection:
    """Merge an update dict into a SampleSection the way a later config layer does."""
    return SampleSection(**merged_into_model(current, update))


def test_later_layer_merges_section_field_by_field():
    """A later layer replaces only the section fields it sets and keeps the rest."""
    merged = merge(SampleSection(port=1, level="info"), {"port": 2})

    assert (merged.port, merged.level) == (2, "info")


def test_nested_section_merges_field_by_field():
    """A nested section merges field by field too, keeping its fields the update leaves out."""
    merged = merge(SampleSection(retry={"attempts": 3, "backoff": 5}), {"retry": {"backoff": 1}})

    assert (merged.retry.attempts, merged.retry.backoff) == (3, 1)


def test_list_is_replaced():
    """A later layer replaces a list field with its own list."""
    merged = merge(SampleSection(hosts=["a", "b"]), {"hosts": ["c"]})

    assert merged.hosts == ["c"]


@pytest.mark.parametrize(
    ("current", "update", "expected"),
    [
        pytest.param({"args": "--a"}, {"args": "++ --b"}, ("--a --b", None), id="string"),
        pytest.param({"hosts": ["a"]}, {"hosts": ["++", "b"]}, (None, ["a", "b"]), id="list"),
    ],
)
def test_append_on_appendable_field(current, update, expected):
    """A `++` prefix appends to an appendable string or list field."""
    merged = merge(SampleSection(**current), update)

    assert (merged.args, merged.hosts) == expected


def test_append_on_field_that_is_not_appendable_fails():
    """A `++` value on a field without appendable=True raises an AssertionError naming the option."""
    with pytest.raises(AssertionError, match="Option port is not appendable"):
        merge(SampleSection(port=1), {"port": "++2"})


def test_yaml_string_for_nested_section_is_parsed_then_merged():
    """A YAML string given for a nested section is parsed and merged into it field by field."""
    merged = merge(SampleSection(retry={"attempts": 3}), {"retry": "{backoff: 2}"})

    assert (merged.retry.attempts, merged.retry.backoff) == (3, 2)


def test_dict_field_of_section_merges_key_by_key():
    """A later layer adds its keys to a dict field of a section and keeps the earlier keys."""
    merged = merge(SampleSection(labels={"a": "1"}), {"labels": {"b": "2"}})

    assert merged.labels == {"a": "1", "b": "2"}


@pytest.mark.parametrize(
    ("current", "update", "expected"),
    [
        pytest.param({"args": "--a"}, {"args": "++ --b"}, {"args": "--a --b"}, id="append-string"),
        pytest.param({"hosts": ["a"]}, {"hosts": ["++", "b"]}, {"hosts": ["a", "b"]}, id="append-list"),
        pytest.param({"port": 1}, {"port": 2}, {"port": 2}, id="replace"),
        pytest.param({"labels": {"a": "1"}}, {"labels": {"b": "2"}}, {"labels": {"a": "1", "b": "2"}}, id="dict"),
        pytest.param(
            {"sample": SampleSection(port=1, level="info")},
            {"sample": {"port": 2}},
            {"sample": {"port": 2, "level": "info"}},
            id="section",
        ),
    ],
)
def test_later_layer_merges_into_root_options(current, update, expected):
    """A later layer appends with `++`, replaces plain values, and merges dicts and sections key by key."""
    merge_dicts_append_strings(current, update, SampleRoot)

    assert current == expected


def test_append_on_root_option_that_is_not_appendable_fails():
    """`++` on an option that is not appendable raises an error naming the option."""
    with pytest.raises(AssertionError, match="Option port is not appendable"):
        merge_dicts_append_strings({"port": 1}, {"port": "++2"}, SampleRoot)


def test_unknown_key_in_section_fails():
    """An unknown key in a section update raises a ValidationError naming the key."""
    with pytest.raises(pydantic.ValidationError, match="prot"):
        merge(SampleSection(), {"prot": 1})


def test_assignment_to_section_field_is_validated():
    """Assigning a value of the wrong type to a section field raises a ValidationError."""
    section = SampleSection()

    with pytest.raises(pydantic.ValidationError):
        section.port = "not a port"


def test_env_var_merges_into_model_typed_option_from_config_file(monkeypatch, tmp_path):
    """An SCT_<OPTION>__<FIELD> env var merges into a model-typed option set by a config file."""
    layer = tmp_path / "layer.yaml"
    layer.write_text(yaml.safe_dump({"mgmt_agent_backup_config": {"checkers": 5}}))
    monkeypatch.setenv("SCT_CONFIG_FILES", str(["unit_tests/test_configs/minimal_test_case.yaml", str(layer)]))
    monkeypatch.setenv("SCT_MGMT_AGENT_BACKUP_CONFIG__TRANSFERS", "7")

    conf = sct_config.SCTConfiguration()

    assert (conf.mgmt_agent_backup_config.checkers, conf.mgmt_agent_backup_config.transfers) == (5, 7)


def test_dotted_get_into_section_raises_and_names_the_attribute(monkeypatch):
    """config.get() with a dotted path into a section raises a TypeError that names the attribute to read."""
    monkeypatch.setenv("SCT_CONFIG_FILES", str(["unit_tests/test_configs/minimal_test_case.yaml"]))
    conf = sct_config.SCTConfiguration()

    with pytest.raises(TypeError, match=r"agent is a section, read config\.agent\.port"):
        conf.get("agent.port")
