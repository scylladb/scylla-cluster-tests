import logging
import shlex
import socket
from functools import cache, cached_property
from pathlib import Path

from invoke.exceptions import UnexpectedExit

from sdcm.cluster import BaseNode
from sdcm.remote.libssh2_client import UnexpectedExit as Libssh2_UnexpectedExit
from sdcm.utils.common import get_data_dir_path
from sdcm.utils.docker_utils import docker_hub_login
from sdcm.utils.net import resolve_ip_to_dns

LOGGER = logging.getLogger(__name__)


def bind_mount(src: str, dst: str, *, read_only: bool = False) -> str:
    """Return the 'docker run' option that mounts the host path *src* at the container path *dst*.

    Every mount gets the SELinux 'z' label, so a container on an enforcing loader can use the file.
    The label is 'z' (shared) and not 'Z' (private), because the gemini and HDR files can mount
    into more than one container.

    The option is shell-quoted, so *src* must be a resolved path and not hold a shell variable
    such as '$HOME'.
    """
    options = "ro,z" if read_only else "z"
    return "-v " + shlex.quote(f"{src}:{dst}:{options}")


class RemoteDocker(BaseNode):
    def __init__(
        self,
        node,
        image_name,
        ports=None,
        command_line="tail -f /dev/null",
        extra_docker_opts="",
        docker_network=None,
        after_config=None,
    ):
        self.node = node
        self._internal_ip_address = None
        self.log = LOGGER
        ports = " ".join([f"-p {port}:{port}" for port in ports]) if ports else ""
        if docker_network:
            extra_docker_opts += f" --network {docker_network}"
            self.create_network(docker_network)
        if memory_limit := node.parent_cluster.params.get("stress_docker_memory_limit"):
            # Docker uses the last --memory, so a limit the caller passes in extra_docker_opts takes precedence
            extra_docker_opts = f"--memory={memory_limit} --memory-swap={memory_limit} {extra_docker_opts}"
        extra_docker_opts += f" --label TestId={node.test_config.test_id()}"
        res = self.node.remoter.run(
            f"{self.sudo_needed} docker run {extra_docker_opts} -d {ports} {image_name} {command_line}",
            verbose=True,
            retry=3,
        )
        self.docker_id = res.stdout.strip()
        self.image_name = image_name
        self.docker_network = docker_network
        super().__init__(name=image_name, parent_cluster=node.parent_cluster, after_config=after_config)

    @property
    def internal_ip_address(self):
        if not self._internal_ip_address:
            if self.docker_network:
                self._internal_ip_address = self.node.remoter.run(
                    "docker inspect"
                    f" --format='{{{{ (index .NetworkSettings.Networks \"{self.docker_network}\").IPAddress }}}}'"
                    f" {self.docker_id}"
                ).stdout.strip()
            else:
                self._internal_ip_address = self.node.remoter.run(
                    f"docker inspect --format='{{{{ .NetworkSettings.Networks.bridge.IPAddress }}}}' {self.docker_id}"
                ).stdout.strip()
        return self._internal_ip_address

    @property
    def ip_address(self):
        return self.internal_ip_address

    @property
    def external_address(self):
        return self.internal_ip_address

    @property
    def private_ip_address(self):
        return self.internal_ip_address

    @property
    def cql_address(self):
        return self.internal_ip_address

    @property
    def private_dns_name(self):
        raise NotImplementedError()

    @property
    def public_dns_name(self) -> str:
        try:
            return resolve_ip_to_dns(self.external_address)
        except ValueError, socket.herror:
            return self.external_address

    @staticmethod
    @cache
    def running_in_docker(node):
        ok = node.remoter.run("test /.dockerenv", ignore_status=True).ok
        ok |= "docker" in node.remoter.run("ls /proc/self/cgroup", ignore_status=True).stdout
        return ok

    @staticmethod
    @cache
    def running_in_podman(node) -> bool:
        return "podman" in node.remoter.run("echo $container", ignore_status=True).stdout

    @cached_property
    def sudo_needed(self):
        return "sudo " if self.running_in_docker(self.node) and not self.running_in_podman(self.node) else ""

    def create_network(self, docker_network):
        try:
            ret = self.node.remoter.run(
                f"docker network create {docker_network} --label 'com.docker.compose.network=default'"
            ).stdout.strip()
            LOGGER.debug(ret)
        except (UnexpectedExit, Libssh2_UnexpectedExit) as ex:
            if "already exists" in str(ex):
                pass
            else:
                raise

    def get_port(self, internal_port):
        """
        Get specific port mapping

        :param internal_port: port exposed by docker
        :return: the external port automatically open by docker
        """
        external_port = self.node.remoter.run(f"docker port {self.docker_id} {internal_port}").stdout.strip()
        return external_port.splitlines()[0]

    def get_log(self):
        return self.node.remoter.run(f"{self.sudo_needed} docker logs {self.docker_id}").stdout.strip()

    def run(self, cmd, *args, **kwargs):
        return self.node.remoter.run(
            f"{self.sudo_needed} docker exec {self.docker_id} /bin/sh -c {shlex.quote(cmd)}", *args, **kwargs
        )

    def kill(self):
        try:
            return self.node.remoter.run(
                f"{self.sudo_needed} docker rm -f {self.docker_id}",
                verbose=False,
                ignore_status=True,
                timeout=120,  # don't let a stuck SSH/libssh2 read block the run until the global stress timeout
            )
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Failed to remove docker container '%s' within timeout: %s", self.docker_id, exc)
            return None

    def send_files(self, src, dst, **kwargs):
        remote_tempfile = self.node.remoter.run("mktemp", verbose=kwargs.get("verbose")).stdout.strip()
        try:
            result = self.node.remoter.send_files(src, remote_tempfile, **kwargs)
            result &= self.run(f"mkdir -p {Path(dst).parent}", ignore_status=True, verbose=kwargs.get("verbose")).ok
            result &= self.node.remoter.run(
                f"{self.sudo_needed} docker cp {remote_tempfile} {self.docker_id}:{dst}",
                verbose=kwargs.get("verbose"),
                ignore_status=True,
            ).ok
        finally:
            self._remove_staging_file(remote_tempfile, verbose=kwargs.get("verbose"))
        return result

    def receive_files(self, src, dst, **kwargs):
        remote_tempfile = self.node.remoter.run("mktemp").stdout.strip()
        try:
            result = self.node.remoter.run(
                f"{self.sudo_needed} docker cp {self.docker_id}:{src} {remote_tempfile}",
                verbose=kwargs.get("verbose"),
                ignore_status=True,
            ).ok
            result &= self.node.remoter.receive_files(remote_tempfile, dst, **kwargs)
        finally:
            self._remove_staging_file(remote_tempfile, verbose=kwargs.get("verbose"))
        return result

    def _remove_staging_file(self, remote_tempfile: str, verbose: bool | None = None) -> None:
        """Remove the host-side 'mktemp' file a transfer was staged through.

        Needs 'sudo' on the 'receive_files()' path: 'docker cp' writes its destination as root, and
        '/tmp' is sticky, so an unprivileged 'rm' of that file fails. 'send_files()' only reads its
        staging file, but goes through the same 'sudo' as a superset that works either way.

        Swallows every failure because it runs from a 'finally' and must not become the error the
        caller sees -- usually the connection that just broke the transfer. Deliberately not
        'ignore_status': that would silence a non-zero 'rm' in the remoter too (see
        'CommandRunner._print_command_results'), leaving no record that the file leaked, and it
        would need a second branch here to log what the exception already carries.

        Quotes the path because 'mktemp' builds it from TMPDIR: unquoted, a directory with a space
        in it splits into arguments 'rm -f' then reports nothing about, exiting 0 on a path that does
        not exist and putting the leak back exactly where this is meant to prevent it.
        """
        try:
            self.node.remoter.run(f"{self.sudo_needed} rm -f -- {shlex.quote(remote_tempfile)}", verbose=verbose)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Failed to remove the staging file '%s': %s", remote_tempfile, exc)

    def _get_ipv6_ip_address(self):
        pass

    def _refresh_instance_state(self):
        pass

    def check_spot_termination(self):
        pass

    @property
    def region(self):
        return "eu-north-1"

    def restart(self):
        pass

    @property
    def ssl_conf_dir(self):
        return Path(get_data_dir_path("ssl_conf"))

    def __str__(self):
        return f"RemoteDocker [{self.image_name}] on [{self.node}]"

    @staticmethod
    @cache
    def pull_image(node, image):
        # Login docker-hub before pull, in case node authentication is expired or not logged-in.
        use_sudo = node.is_docker() and (
            RemoteDocker.running_in_docker(node) and not RemoteDocker.running_in_podman(node)
        )
        docker_hub_login(remoter=node.remoter, use_sudo=use_sudo)
        remote_cmd = node.remoter.sudo if use_sudo else node.remoter.run
        remote_cmd(f"docker pull {image}", verbose=True, retry=3)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.kill()
