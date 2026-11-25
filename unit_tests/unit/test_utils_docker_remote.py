"""Unit tests for sdcm.utils.docker_remote.RemoteDocker.

Covers the host-side staging file that 'send_files()' and 'receive_files()' create with 'mktemp' to
move data in and out of the container.  Both must remove it on every path, or each transfer leaks a
full copy of the payload into the /tmp of the node hosting the container -- a loader instance on the
cloud backends, the machine running the test on the docker one.
"""

from unittest.mock import MagicMock, patch

import pytest
from invoke.exceptions import UnexpectedExit

from sdcm.remote.base import RetryableNetworkException
from sdcm.utils.docker_remote import RemoteDocker, bind_mount


@pytest.fixture(name="remote_docker")
def fixture_remote_docker():
    """A RemoteDocker whose container host is a mock remoter, built without starting a container."""
    remote_docker = RemoteDocker.__new__(RemoteDocker)  # __init__ would 'docker run' over ssh
    remote_docker.log = MagicMock()
    remote_docker.docker_id = "dummy-container-id"
    remote_docker.sudo_needed = ""

    remote_docker.node = MagicMock()
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/tmpXXXXXX\n", ok=True)
    remote_docker.node.remoter.send_files.return_value = True
    remote_docker.node.remoter.receive_files.return_value = True

    # 'send_files()' runs 'mkdir -p' inside the container through RemoteDocker.run()
    with patch.object(RemoteDocker, "run", return_value=MagicMock(ok=True)):
        yield remote_docker


def _failing_docker_cp(tempfile_path):
    """Return a remoter.run() side effect where 'mktemp' succeeds and 'docker cp' exits non-zero."""

    def run(cmd, *_args, **_kwargs):
        result = MagicMock(ok=True)
        if cmd.startswith("mktemp"):
            result.stdout = f"{tempfile_path}\n"
        elif "docker cp" in cmd:
            result.ok = False
        return result

    return run


def _cleanup_commands(remote_docker):
    """The 'rm -f' commands the container host was asked to run, with the 'sudo_needed' padding
    normalized away.
    """
    return [
        " ".join(call.args[0].split())
        for call in remote_docker.node.remoter.run.call_args_list
        if "rm -f" in call.args[0]
    ]


def _cleanup_ran_last(remote_docker):
    """Whether the cleanup was the transfer's final command."""
    return "rm -f" in remote_docker.node.remoter.run.call_args_list[-1].args[0]


# --------------------------------------------------------------------------------------------------
# send_files
# --------------------------------------------------------------------------------------------------


def test_send_files_success_removes_staging_file(remote_docker):
    """A completed transfer removes the staging file and still reports success."""
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/tmpABC\n", ok=True)

    result = remote_docker.send_files("/local/file.tsv", "/container/dst/file.tsv")

    assert result is True
    assert _cleanup_commands(remote_docker) == ["rm -f -- /tmp/tmpABC"]
    assert _cleanup_ran_last(remote_docker)


def test_send_files_docker_cp_failure_removes_staging_file(remote_docker):
    """A failed 'docker cp' still removes the staging file, and is still reported as a failure."""
    remote_docker.node.remoter.run.side_effect = _failing_docker_cp("/tmp/tmpFAIL")

    result = remote_docker.send_files("/local/file.tsv", "/container/dst/file.tsv")

    assert result is False
    assert _cleanup_commands(remote_docker) == ["rm -f -- /tmp/tmpFAIL"]


def test_send_files_transfer_exception_removes_staging_file(remote_docker):
    """A raising transfer removes the staging file and propagates the original exception."""
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/tmpRSYNC\n", ok=True)
    remote_docker.node.remoter.send_files.side_effect = UnexpectedExit(MagicMock())

    with pytest.raises(UnexpectedExit):
        remote_docker.send_files("/local/file.tsv", "/container/dst/file.tsv")

    assert _cleanup_commands(remote_docker) == ["rm -f -- /tmp/tmpRSYNC"]


# --------------------------------------------------------------------------------------------------
# receive_files
# --------------------------------------------------------------------------------------------------


def test_receive_files_success_removes_staging_file(remote_docker):
    """A completed transfer removes the staging file and still reports success."""
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/tmpRCV\n", ok=True)

    result = remote_docker.receive_files("/container/src/file.tsv", "/local/dst/file.tsv")

    assert result is True
    assert _cleanup_commands(remote_docker) == ["rm -f -- /tmp/tmpRCV"]
    assert _cleanup_ran_last(remote_docker)


def test_receive_files_docker_cp_failure_removes_staging_file(remote_docker):
    """A failed 'docker cp' still removes the staging file, and is still reported as a failure."""
    remote_docker.node.remoter.run.side_effect = _failing_docker_cp("/tmp/tmpRCVFAIL")

    result = remote_docker.receive_files("/container/src/file.tsv", "/local/dst/file.tsv")

    assert result is False
    assert _cleanup_commands(remote_docker) == ["rm -f -- /tmp/tmpRCVFAIL"]


def test_receive_files_transfer_exception_removes_staging_file(remote_docker):
    """A raising transfer removes the staging file and propagates the original exception."""
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/tmpRCVEXC\n", ok=True)
    remote_docker.node.remoter.receive_files.side_effect = OSError("disk full")

    with pytest.raises(OSError):
        remote_docker.receive_files("/container/src/file.tsv", "/local/dst/file.tsv")

    assert _cleanup_commands(remote_docker) == ["rm -f -- /tmp/tmpRCVEXC"]


# --------------------------------------------------------------------------------------------------
# Both transfers
# --------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("transfer", ["send_files", "receive_files"])
def test_cleanup_uses_the_same_sudo_as_docker_cp(transfer, remote_docker):
    """The removal runs with the privileges 'docker cp' had -- see '_remove_staging_file()'."""
    remote_docker.sudo_needed = "sudo "
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/tmpSUDO\n", ok=True)

    getattr(remote_docker, transfer)("/some/src", "/some/dst")

    assert _cleanup_commands(remote_docker) == ["sudo rm -f -- /tmp/tmpSUDO"]


@pytest.mark.parametrize("transfer", ["send_files", "receive_files"])
def test_cleanup_failure_does_not_mask_the_transfer_error(transfer, remote_docker):
    """A staging file that cannot be removed must not replace the error that broke the transfer."""
    transfer_error = UnexpectedExit(MagicMock())

    def run(cmd, *_args, **_kwargs):
        if "rm -f" in cmd:
            raise RetryableNetworkException("connection lost", original=OSError("connection lost"))
        return MagicMock(stdout="/tmp/tmpMASK\n", ok=True)

    remote_docker.node.remoter.run.side_effect = run
    remote_docker.node.remoter.send_files.side_effect = transfer_error
    remote_docker.node.remoter.receive_files.side_effect = transfer_error

    with pytest.raises(UnexpectedExit):
        getattr(remote_docker, transfer)("/some/src", "/some/dst")

    remote_docker.log.warning.assert_called_once()


def test_cleanup_quotes_a_staging_path_that_needs_it(remote_docker):
    """'mktemp' builds the path from TMPDIR, so it is only as tame as the caller's environment.

    Unquoted, a directory with a space splits into arguments and 'rm -f' exits 0 on a path that does
    not exist -- a silent leak, in the one case this cleanup exists to prevent.
    """
    remote_docker.node.remoter.run.return_value = MagicMock(stdout="/tmp/a b/tmp.X$(id)\n", ok=True)

    remote_docker.send_files("/local/file.tsv", "/container/dst/file.tsv")

    cleanup = remote_docker.node.remoter.run.call_args_list[-1].args[0]
    assert cleanup.strip() == "rm -f -- '/tmp/a b/tmp.X$(id)'"


def test_cleanup_failure_is_logged_and_keeps_a_good_transfer_successful(remote_docker):
    """A staging file that cannot be removed is logged, but does not fail a transfer that worked."""

    def run(cmd, *_args, **_kwargs):
        if "rm -f" in cmd:
            raise UnexpectedExit(MagicMock(exited=1, stderr="rm: cannot remove: Operation not permitted"))
        return MagicMock(stdout="/tmp/tmpNOPERM\n", ok=True)

    remote_docker.node.remoter.run.side_effect = run

    assert remote_docker.send_files("/local/file.tsv", "/container/dst/file.tsv") is True
    remote_docker.log.warning.assert_called_once()
    assert "/tmp/tmpNOPERM" in str(remote_docker.log.warning.call_args)


# --------------------------------------------------------------------------------------------------
# kill
# --------------------------------------------------------------------------------------------------


def test_kill_runs_docker_rm_with_a_bounded_timeout(remote_docker):
    """'docker rm -f' must not be left to run unbounded -- see SCT-546."""
    remote_docker.kill()

    remote_docker.node.remoter.run.assert_called_once_with(
        " docker rm -f dummy-container-id", verbose=False, ignore_status=True, timeout=120
    )


@pytest.mark.parametrize(
    "stuck_teardown_exc",
    [
        RetryableNetworkException("connection lost", original=OSError("connection lost")),
        TimeoutError("command timed out"),
    ],
)
def test_kill_swallows_a_stuck_teardown_and_logs_a_warning(remote_docker, stuck_teardown_exc):
    """A 'docker rm -f' that hangs in the SSH transport (SCT-546) must resolve within the bounded
    timeout instead of blocking the caller until the global stress timeout fires.
    """
    remote_docker.node.remoter.run.side_effect = stuck_teardown_exc

    result = remote_docker.kill()

    assert result is None
    remote_docker.log.warning.assert_called_once()
    assert "dummy-container-id" in str(remote_docker.log.warning.call_args)


def test_kill_uses_sudo_when_the_host_needs_it(remote_docker):
    """The teardown command runs with the same privileges as every other docker command on this host."""
    remote_docker.sudo_needed = "sudo "

    remote_docker.kill()

    remote_docker.node.remoter.run.assert_called_once_with(
        "sudo  docker rm -f dummy-container-id", verbose=False, ignore_status=True, timeout=120
    )


# --------------------------------------------------------------------------------------------------
# __init__
# --------------------------------------------------------------------------------------------------


@pytest.fixture(name="limited_loader_node")
def fixture_limited_loader_node():
    """A mock loader node whose params set stress_docker_memory_limit to 2g."""
    node = MagicMock()
    node.parent_cluster.params = {"stress_docker_memory_limit": "2g"}
    node.test_config.test_id.return_value = "dummy-test-id"
    node.remoter.run.return_value = MagicMock(stdout="dummy-container-id\n")

    # sudo_needed probes the host through node.remoter.run, which would add calls besides 'docker run'
    with (
        patch("sdcm.cluster.BaseNode.__init__", return_value=None),
        patch.object(RemoteDocker, "sudo_needed", ""),
    ):
        yield node


def test_stress_docker_memory_limit_is_passed_to_docker_run(limited_loader_node):
    """stress_docker_memory_limit starts the container with the same memory and swap limit."""
    RemoteDocker(limited_loader_node, "scylladb/scylla-bench:1.3.3")

    limited_loader_node.remoter.run.assert_called_once_with(
        " docker run --memory=2g --memory-swap=2g  --label TestId=dummy-test-id -d  "
        "scylladb/scylla-bench:1.3.3 tail -f /dev/null",
        verbose=True,
        retry=3,
    )


def test_tool_memory_limit_is_last_in_docker_run(limited_loader_node):
    """A memory limit the tool passes in extra_docker_opts comes after stress_docker_memory_limit, so docker uses it."""
    RemoteDocker(
        limited_loader_node,
        "scylladb/cassandra-stress:4.2.0",
        extra_docker_opts=" --memory=512m --memory-swap=512m",
    )

    limited_loader_node.remoter.run.assert_called_once_with(
        " docker run --memory=2g --memory-swap=2g  --memory=512m --memory-swap=512m --label TestId=dummy-test-id -d  "
        "scylladb/cassandra-stress:4.2.0 tail -f /dev/null",
        verbose=True,
        retry=3,
    )


@pytest.mark.parametrize(
    ("read_only", "expected"),
    [
        pytest.param(False, "-v /home/loader/hdr.hdr:/hdr.hdr:z", id="read-write"),
        pytest.param(True, "-v /home/loader/hdr.hdr:/hdr.hdr:ro,z", id="read-only"),
    ],
)
def test_bind_mount_sets_the_shared_selinux_label(read_only, expected):
    assert bind_mount("/home/loader/hdr.hdr", "/hdr.hdr", read_only=read_only) == expected


def test_bind_mount_quotes_a_path_that_needs_it():
    assert bind_mount("/home/loader/loader 1/hdr.hdr", "/hdr.hdr") == "-v '/home/loader/loader 1/hdr.hdr:/hdr.hdr:z'"
