"""Tests for the cached config file loader."""

import anyconfig

from sdcm import sct_abs_path
from sdcm.sct_config.helpers import load_config_files


def test_load_config_files_merges_like_anyconfig(tmp_path):
    """Later files override scalars and lists, and nested dicts merge key by key."""
    first = tmp_path / "first.yaml"
    second = tmp_path / "second.yaml"
    empty = tmp_path / "empty.yaml"
    first.write_text("n_db_nodes: 3\nnested: {a: 1, b: 2}\nitems: [1, 2]\n", encoding="utf-8")
    second.write_text("nested: {b: 20, c: 30}\nitems: [3]\n", encoding="utf-8")
    empty.write_text("", encoding="utf-8")
    paths = [str(first), str(second), str(empty)]

    assert load_config_files(paths) == anyconfig.load(paths)
    assert load_config_files(paths) == {"n_db_nodes": 3, "nested": {"a": 1, "b": 20, "c": 30}, "items": [3]}


def test_load_config_files_matches_anyconfig_on_backend_defaults():
    """The repository defaults resolve to the same dict as with `anyconfig.load`."""
    paths = [sct_abs_path("defaults/test_default.yaml"), sct_abs_path("defaults/aws_config.yaml")]

    assert load_config_files(paths) == anyconfig.load(paths)


def test_load_config_files_returns_independent_dicts(tmp_path):
    """A caller that mutates the result leaves the next load intact."""
    conf_file = tmp_path / "conf.yaml"
    conf_file.write_text("nested: {a: 1}\n", encoding="utf-8")

    load_config_files([conf_file])["nested"]["a"] = 99

    assert load_config_files([conf_file]) == {"nested": {"a": 1}}
