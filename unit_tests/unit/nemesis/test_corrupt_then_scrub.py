from unittest.mock import MagicMock, patch

import pytest

from sdcm.nemesis import NemesisRunner


@pytest.fixture
def scrub_runner():
    runner = MagicMock()
    runner.cluster.get_test_keyspaces.return_value = ["ks1", "ks2"]
    with patch("sdcm.nemesis.adaptive_timeout"), patch("sdcm.nemesis.ignore_scrub_invalid_errors"):
        yield runner


def test_disrupt_corrupt_then_scrub_scrubs_without_snapshot(scrub_runner):
    NemesisRunner.disrupt_corrupt_then_scrub(scrub_runner)

    assert [(c.args, c.kwargs) for c in scrub_runner.target_node.run_nodetool.call_args_list] == [
        (("scrub",), {"args": "--skip-corrupted --no-snapshot ks1"}),
        (("scrub",), {"args": "--skip-corrupted --no-snapshot ks2"}),
    ]
