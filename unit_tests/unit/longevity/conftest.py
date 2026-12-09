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

"""Fixtures for the tests of `LongevityTest`."""

from unittest.mock import MagicMock

import pytest

from longevity_test import LongevityTest

# The test modules import the class under test and subclass it: neither it nor its subclasses are tests of theirs.
LongevityTest.__test__ = False


@pytest.fixture
def info_event(monkeypatch) -> MagicMock:
    """The InfoEvent class of longevity_test, replaced by a mock that records the events."""
    event = MagicMock()
    monkeypatch.setattr("longevity_test.InfoEvent", event)
    return event


@pytest.fixture
def framework_event(monkeypatch) -> MagicMock:
    """The TestFrameworkEvent class of longevity_test, replaced by a mock that records the events."""
    event = MagicMock()
    monkeypatch.setattr("longevity_test.TestFrameworkEvent", event)
    return event
