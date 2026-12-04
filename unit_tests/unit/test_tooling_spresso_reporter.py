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

import json
import types
from unittest.mock import MagicMock

import pytest

from sdcm.reporting.tooling_reporter import LatteVersionReporter, SpressoVersionReporter

VERSION_OUTPUT = json.dumps(
    {
        "latte": {"version": "0.55.0+spresso.0.2.0", "commit_date": "2026-12-01", "commit_sha": "abc123"},
        "scylla-driver": {"version": "1.10.0", "commit_date": "2026-11-20", "commit_sha": "def456"},
    }
)


def runner_answering_version():
    """A command runner that answers 'latte version -j' and keeps the commands it ran."""
    runner = MagicMock()
    runner.run.return_value = types.SimpleNamespace(stdout=VERSION_OUTPUT)
    return runner


def reported_packages(argus_client):
    """The name and version of each package sent to Argus. The driver goes first, while the tool collects its version."""
    return {(call.args[0][0].name, call.args[0][0].version) for call in argus_client.submit_packages.call_args_list}


@pytest.mark.parametrize("driver", ["rust", "gocql", "java"])
def test_spresso_reports_itself_and_the_driver_of_its_image(driver):
    """Reports spresso and the driver of its image from 'latte version -j'."""
    runner, argus_client = runner_answering_version(), MagicMock()

    SpressoVersionReporter(driver=driver, runner=runner, command_prefix="", argus_client=argus_client).report()

    assert runner.run.call_args.args[0].strip() == "latte version -j"
    assert reported_packages(argus_client) == {
        ("spresso", "0.55.0+spresso.0.2.0"),
        (f"spresso-{driver}-driver", "1.10.0"),
    }


def test_latte_reports_itself_and_the_rust_driver():
    """Reports latte and its rust driver from the same 'latte version -j' output."""
    argus_client = MagicMock()

    LatteVersionReporter(runner=runner_answering_version(), command_prefix="", argus_client=argus_client).report()

    assert reported_packages(argus_client) == {("latte", "0.55.0+spresso.0.2.0"), ("latte-rust-driver", "1.10.0")}
