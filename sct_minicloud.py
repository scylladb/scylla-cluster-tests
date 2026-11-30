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
"""`sct.py minicloud preflight|up|down|reclaim`: the one minicloud lifecycle for Jenkins, the scripts and the skill.

preflight, down and reclaim are host operations in sdcm/utils/minicloud/host.py, which a Jenkins
agent also runs with its own python3 (`python3 -m sdcm.utils.minicloud.host ...`). up needs the
resolved SCT config, so it runs here (in hydra on Jenkins).
"""

lazy import os
lazy import sys

lazy import click

lazy from sdcm.sct_config import SCTConfiguration, available_backends
lazy from sdcm.utils.minicloud import host
lazy from sdcm.utils.minicloud.config import MinicloudConfig, MinicloudError
lazy from sdcm.utils.minicloud.endpoint import AZURE_BACKENDS
lazy from sdcm.utils.minicloud.manager import MinicloudManager, resolve_minicloud_sizing
lazy from sdcm.utils.sct_cmd_helpers import add_file_logger


def _load_config(backend: str | None, config: tuple[str, ...]):
    """The SCT config and the minicloud config of a run, after the yaml+env merge.

    Deliberately no verify_configuration(): these commands only need the values, and a config the
    full validation rejects still deserves a container that matches it.
    """
    if config:
        os.environ["SCT_CONFIG_FILES"] = str(list(config))
    if backend:
        os.environ["SCT_CLUSTER_BACKEND"] = backend
    params = SCTConfiguration()
    resolve_minicloud_sizing(params)
    return params, MinicloudConfig.from_env(params=params)


def _config_option(func):
    return click.option(
        "-c",
        "--config",
        multiple=True,
        type=click.Path(exists=True),
        help="Test config .yaml to use, can have multiple of those",
    )(func)


def _backend_option(func):
    return click.option(
        "-b", "--backend", type=click.Choice(available_backends), default="aws", help="Backend to emulate"
    )(func)


def _output_options(func):
    func = click.option("--dry-run", is_flag=True, help="Change nothing, print what would happen")(func)
    return click.option("--json", "as_json", is_flag=True, help="Print the result as JSON")(func)


@click.group("minicloud", help="The minicloud lifecycle: preflight, up, down, reclaim")
def minicloud_group():
    pass


@minicloud_group.command("preflight", help="Fail fast on the host traps and, with -c, on the test's memory budget")
@_backend_option
@_config_option
@click.option("--min-home-gib", type=int, default=80, show_default=True)
@click.option("--min-workspace-gib", type=int, default=20, show_default=True)
@_output_options
def preflight(backend, config, min_home_gib, min_workspace_gib, as_json, dry_run):
    if dry_run:
        checks = [*host.PREFLIGHT_CHECKS, *(["sizing", "overlay", "aws-credentials"] if config else [])]
        host.emit({"dry_run": True, "checks": checks}, as_json)
        return
    params = cfg = None
    if config:
        params, cfg = _load_config(backend, config)
    report = host.check_host(
        port=cfg.port if cfg else host.DEFAULT_PORT,
        container_name=cfg.container_name if cfg else None,
        min_home_gib=min_home_gib,
        min_workspace_gib=min_workspace_gib,
        lock_guest_memory=cfg.lock_guest_memory if cfg else None,
    )
    if cfg is not None:
        try:
            MinicloudManager(cfg).preflight_check(params=params)
        except MinicloudError as exc:
            report.failures.append(str(exc))
    host.emit(report.as_dict(), as_json, host.format_report(report))
    if not report.ok:
        sys.exit(1)


def start_minicloud(backend: str, config: tuple[str, ...], as_json: bool = False, dry_run: bool = False) -> None:
    """Start the container (keep_alive) and prepare the backend: `sct.py minicloud up` and `start-minicloud`."""
    add_file_logger()
    params, cfg = _load_config(backend, config)
    summary = {
        "backend": backend,
        "endpoint": f"http://localhost:{cfg.port}",
        "region": cfg.region,
        "container": cfg.container_name,
        "image": cfg.docker_image,
        "state_dir": cfg.state_dir,
        "log_file": cfg.log_file,
    }
    if backend in AZURE_BACKENDS:
        summary["tls_endpoint"] = cfg.tls_endpoint
    if dry_run:
        host.emit({**summary, "dry_run": True}, as_json)
        return

    manager = MinicloudManager(cfg)
    manager.keep_alive = True
    # The overlay check is meaningful only when the caller supplied a config list - a bare
    # `hydra minicloud up -b aws` builds default params (spot etc.) but runs no test.
    manager.preflight_check(params=params, enforce_overlay=bool(config))
    manager.start()

    if backend in ("aws", "aws-siren"):
        manager.prepare_regions()
    elif backend in ("gce", "gce-siren"):
        # Guests must get IPs inside the routed guest range - see prepare_gce_network.
        manager.prepare_gce_network()

    if as_json:
        host.emit(summary, as_json)
        return
    click.echo(f"Minicloud started (endpoint: {summary['endpoint']}, region: {cfg.region})")
    if backend in AZURE_BACKENDS:
        click.echo(f"Azure TLS endpoint: {cfg.tls_endpoint}")
    click.echo(f"Logs: {cfg.log_file}")


@minicloud_group.command(
    "up", help="Start minicloud and prepare the backend (before provision-resources/collect-logs/clean-resources)"
)
@_backend_option
@_config_option
@_output_options
def up(backend, config, as_json, dry_run):
    start_minicloud(backend, config, as_json=as_json, dry_run=dry_run)


def _minicloud_config(backend, config):
    """The minicloud config when -c is given. None leaves the container name and state dir to the environment."""
    return _load_config(backend, config)[1] if config else None


@minicloud_group.command("down", help="Save the container and guest serial logs, then remove the container")
@_backend_option
@_config_option
@click.option("--logs-dir", default="minicloud-logs", show_default=True)
@click.option("--keep", is_flag=True, help="Keep the container and its guests (post_behavior_* keep)")
@_output_options
def down(backend, config, logs_dir, keep, as_json, dry_run):
    cfg = _minicloud_config(backend, config)
    result = host.down(
        container_name=cfg.container_name if cfg else None, logs_dir=logs_dir, keep=keep, dry_run=dry_run
    )
    host.emit(result, as_json)


@minicloud_group.command("reclaim", help="Reclaim the disk of the minicloud state dir on a long-lived host")
@_backend_option
@_config_option
@click.option("--at-end", is_flag=True, help="This run's leftovers instead of the aged ones")
@click.option("--keep-days", type=int, default=3, show_default=True)
@click.option("--keep-image-days", type=int, default=14, show_default=True)
@click.option("--max-image-cache-gib", type=float, default=10, show_default=True)
@_output_options
def reclaim(backend, config, at_end, keep_days, keep_image_days, max_image_cache_gib, as_json, dry_run):  # noqa: PLR0913
    cfg = _minicloud_config(backend, config)
    result = host.reclaim(
        state_dir=cfg.state_dir if cfg else None,
        container_name=cfg.container_name if cfg else None,
        at_end=at_end,
        keep_days=keep_days,
        keep_image_days=keep_image_days,
        max_image_cache_gib=max_image_cache_gib,
        dry_run=dry_run,
    )
    host.emit(result, as_json)
