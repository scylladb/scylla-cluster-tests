"""Regression tests for the OCI repo cache failure.

On OCI the oracle-cloud-agent snap runs its own `apt update` right after boot (that agent
is part of what customers run, so it is not disabled). If `BaseNode.update_repo_cache()`
hits that lock it used to fail immediately and the failure was only logged, so the
following `apt-get install -y scylla` failed with a misleading
"E: Unable to locate package scylla".

These tests assert that every command of `update_repo_cache()` tolerates a busy package
manager (lock wait + retries) and that a failure is propagated instead of swallowed.
"""

from unittest.mock import MagicMock

import pytest

from sdcm.cluster import APT_SCYLLA_SOURCE, BaseNode, BaseScyllaCluster, NodeSetupFailed
from sdcm.utils.apt import APT_LOCK_FILES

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


def _sudo_calls(node):
    return [(call.args[0], call.kwargs) for call in node.remoter.sudo.call_args_list]


def test_update_repo_cache_debian_waits_for_apt_lock_and_retries():
    """Runs apt-get clean and update with a dpkg lock timeout, a wait on all apt locks and 3 retries."""
    node = _fake_node()

    BaseNode.update_repo_cache(node)

    apt_calls = [(cmd, kwargs) for cmd, kwargs in _sudo_calls(node) if "apt-get" in cmd]
    assert len(apt_calls) == 2, f"expected 'apt-get clean' and 'apt-get update' calls, got: {apt_calls!r}"
    for cmd, kwargs in apt_calls:
        assert "DPkg::Lock::Timeout" in cmd, f"apt command missing dpkg lock-wait option: {cmd!r}"
        assert kwargs.get("retry") == 3, f"apt command missing retry=3: {cmd!r} {kwargs!r}"
        # 'clean' and 'update' fail immediately when the archives/lists locks are taken,
        # DPkg::Lock::Timeout makes apt wait for the dpkg locks only
        assert "fuser" in cmd, f"apt command does not wait for the apt locks: {cmd!r}"
        for lock_file in APT_LOCK_FILES:
            assert lock_file in cmd, f"apt lock wait does not cover {lock_file}: {cmd!r}"

    clean_cmd = apt_calls[0][0]
    assert "clean all" not in clean_cmd, f"expected 'apt-get clean' (no 'all' argument): {clean_cmd!r}"
    assert "Dpkg::Options" not in clean_cmd, f"'apt-get clean' never invokes dpkg, drop its options: {clean_cmd!r}"


def test_update_repo_cache_rhel_like_waits_for_rpm_lock_and_retries():
    """Runs yum clean all after a wait on the rpm lock, with 3 retries."""
    node = _fake_node(is_rhel_like=True)

    BaseNode.update_repo_cache(node)

    yum_calls = [(cmd, kwargs) for cmd, kwargs in _sudo_calls(node) if "yum clean all" in cmd]
    assert len(yum_calls) == 1, f"expected exactly one 'yum clean all' call, got: {_sudo_calls(node)!r}"

    cmd, kwargs = yum_calls[0]
    assert "/var/lib/rpm/.rpm.lock" in cmd, f"'yum clean all' missing rpm lock wait: {cmd!r}"
    assert kwargs.get("retry") == 3, f"'yum clean all' missing retry=3: {kwargs!r}"


def test_update_repo_cache_sles_retries_cache_cleanup():
    """Runs zypper clean all and zypper refresh with 3 retries each."""
    node = _fake_node(is_sles=True)

    BaseNode.update_repo_cache(node)

    zypper_calls = [(cmd, kwargs) for cmd, kwargs in _sudo_calls(node) if cmd.startswith("zypper")]
    assert [cmd for cmd, _ in zypper_calls] == ["zypper clean all", "zypper refresh"], (
        f"unexpected zypper calls: {zypper_calls!r}"
    )
    for cmd, kwargs in zypper_calls:
        assert kwargs.get("retry") == 3, f"zypper command missing retry=3: {cmd!r} {kwargs!r}"


@pytest.mark.parametrize("distro", ["debian", "rhel_like", "sles"])
def test_update_repo_cache_failure_is_fatal(distro):
    """Raises NodeSetupFailed on every distro when the repo cache command fails."""
    node = _fake_node(is_rhel_like=distro == "rhel_like", is_sles=distro == "sles")
    node.remoter.sudo.side_effect = Exception("Could not get lock /var/cache/apt/archives/lock")

    with pytest.raises(NodeSetupFailed, match="Failed to update repo cache"):
        BaseNode.update_repo_cache(node)


def test_update_apt_source_lists_refreshes_only_the_given_source(debian_node):
    """The refresh reads the given sources file only, keeps the other lists, and waits for the apt locks."""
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
    assert cmd.endswith(" update'"), f"expected an 'apt-get update' wrapped into the lock wait: {cmd!r}"
    for lock_file in APT_LOCK_FILES:
        assert lock_file in cmd, f"apt lock wait does not cover {lock_file}: {cmd!r}"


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
