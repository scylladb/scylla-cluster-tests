"""Tests for AddRemoveDcNemesis."""

from threading import Event
from unittest.mock import patch

import pytest

from sdcm.exceptions import UnsupportedNemesis
from sdcm.nemesis import NemesisRunner
from sdcm.nemesis.monkey import AddRemoveDcNemesis


def test_precheck_skips_for_multi_region(base_runner):
    """MULTI_REGION runs are pruned before the nemesis is ever scheduled."""
    base_runner.cluster.test_config.MULTI_REGION = True

    assert AddRemoveDcNemesis(base_runner).precheck(node=base_runner.cluster.nodes[0]) == (
        "Skipped for multi-dc scenario (https://github.com/scylladb/scylla-cluster-tests/issues/5369)"
    )


def test_precheck_keeps_for_single_region(base_runner):
    """Single-region runs keep the nemesis in the rotation."""
    base_runner.cluster.test_config.MULTI_REGION = False

    assert AddRemoveDcNemesis(base_runner).precheck(node=base_runner.cluster.nodes[0]) is None


@pytest.mark.parametrize(
    "prepare_phase_active,error_type,expected_error",
    [
        pytest.param(True, UnsupportedNemesis, "prepare phase", id="active"),
        pytest.param(False, RuntimeError, "workflow started", id="inactive"),
    ],
)
def test_disrupt_add_remove_dc_skips_only_in_prepare_phase(
    base_runner, prepare_phase_active, error_type, expected_error
):
    """disrupt_add_remove_dc() should skip only while the prepare phase event is set."""
    base_runner.tester.prepare_phase_active = Event()
    if prepare_phase_active:
        base_runner.tester.prepare_phase_active.set()

    with (
        patch("sdcm.nemesis.InfoEvent", side_effect=RuntimeError("workflow started")),
        pytest.raises(error_type, match=expected_error),
    ):
        NemesisRunner.disrupt_add_remove_dc(base_runner)
