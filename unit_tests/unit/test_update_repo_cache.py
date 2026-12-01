"""Tests of the apt refreshes during a Scylla install.

A fresh node refreshes the lists of all apt sources once, in node_setup(). The Scylla install
then refreshes the lists of the Scylla source only, because a slow mirror of another source
costs minutes on every full refresh.
"""

from unittest.mock import MagicMock

import pytest

from sdcm.cluster import APT_SCYLLA_SOURCE, BaseNode, BaseScyllaCluster, NodeSetupFailed

SCYLLA_REPO_URL = "https://downloads.scylladb.com/unstable/scylla/master/deb/unified/latest/scylladb-master/scylla.list"


def _fake_node(*, is_rhel_like=False, is_sles=False):
    node = MagicMock()
    node.distro.is_rhel_like = is_rhel_like
    node.distro.is_sles = is_sles
    return node


@pytest.fixture
def debian_node():
    """A Debian-like node whose remote commands succeed and whose Scylla repo file is valid."""
    node = _fake_node()
    node.remoter.run.return_value.stdout = "deb [arch=amd64] https://downloads.scylladb.com/deb stable main\n"
    return node


@pytest.fixture
def scylla_cluster():
    """A cluster which installs Scylla from the repo, onto a node without a Scylla node exporter service."""
    cluster = MagicMock()
    cluster.params = {"install_mode": "repo", "unified_package": None, "scylla_repo": SCYLLA_REPO_URL}
    return cluster


def test_update_apt_source_lists_refreshes_only_the_given_source(debian_node):
    """The refresh reads the given sources file only, and keeps the lists of the other sources."""
    BaseNode.update_apt_source_lists(debian_node, APT_SCYLLA_SOURCE)

    debian_node.remoter.sudo.assert_called_once()
    cmd, kwargs = debian_node.remoter.sudo.call_args.args[0], debian_node.remoter.sudo.call_args.kwargs
    assert kwargs == {"retry": 3}
    for option in (
        f"-o Dir::Etc::sourcelist={APT_SCYLLA_SOURCE}",
        "-o Dir::Etc::sourceparts=-",
        "-o APT::Get::List-Cleanup=0",
    ):
        assert option in cmd, f"missing {option!r}: {cmd!r}"
    assert cmd.startswith("apt-get ") and cmd.endswith(" update"), f"expected an 'apt-get update': {cmd!r}"


def test_update_apt_source_lists_failure_is_fatal(debian_node):
    """A failed refresh of the source fails the node setup instead of a later 'Unable to locate package'."""
    debian_node.remoter.sudo.side_effect = Exception("522")

    with pytest.raises(NodeSetupFailed, match=f"Failed to update the lists of {APT_SCYLLA_SOURCE}: 522"):
        BaseNode.update_apt_source_lists(debian_node, APT_SCYLLA_SOURCE)


@pytest.mark.parametrize(
    ("scylla_source_only", "refreshes_all_sources"),
    [
        pytest.param(False, True, id="all-sources"),
        pytest.param(True, False, id="scylla-source-only"),
    ],
)
def test_download_scylla_repo_apt_refresh(debian_node, scylla_source_only, refreshes_all_sources):
    """With scylla_source_only, the new Scylla source gets its lists without a refresh of every other mirror."""
    BaseNode.download_scylla_repo(debian_node, SCYLLA_REPO_URL, scylla_source_only=scylla_source_only)

    if refreshes_all_sources:
        debian_node.update_repo_cache.assert_called_once_with()
        debian_node.update_apt_source_lists.assert_not_called()
    else:
        debian_node.update_apt_source_lists.assert_called_once_with(APT_SCYLLA_SOURCE)
        debian_node.update_repo_cache.assert_not_called()


@pytest.mark.parametrize(
    ("is_rhel_like", "scylla_source_exists", "refreshes"),
    [
        pytest.param(False, False, False, id="apt-fresh-node"),
        pytest.param(False, True, True, id="apt-reinstall"),
        pytest.param(True, False, True, id="yum"),
    ],
)
def test_clean_scylla_refreshes_repo_cache_only_after_dropping_a_source(is_rhel_like, scylla_source_exists, refreshes):
    """On apt, the lists are refreshed only when a Scylla source from a previous install was removed."""
    node = _fake_node(is_rhel_like=is_rhel_like)
    node.remoter.run.return_value.ok = scylla_source_exists

    BaseNode.clean_scylla(node)

    assert node.update_repo_cache.call_count == int(refreshes)
    node.clean_scylla_data.assert_called_once_with()


def test_scylla_install_refreshes_only_the_scylla_source(scylla_cluster):
    """The install relies on the lists node_setup() refreshed, and adds the lists of the Scylla source only."""
    node = _fake_node()
    node.is_service_exists.return_value = True
    node.remoter.sudo.return_value.failed = False

    BaseScyllaCluster._scylla_install(scylla_cluster, node)

    node.update_repo_cache.assert_not_called()
    node.clean_scylla.assert_called_once_with()
    node.install_scylla.assert_called_once_with(
        scylla_repo=SCYLLA_REPO_URL, scylla_version=None, scylla_source_only=True
    )
