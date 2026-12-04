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

import contextlib
import json
import re
import types
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from invoke import Result

from sdcm.cluster import BaseMonitorSet
from sdcm.sct_config import SCTConfiguration
from sdcm.sct_events import Severity
from sdcm.sct_events.loaders import SpressoStressEvent
from sdcm.stress import spresso_thread
from sdcm.stress.latte_thread import HdrFile
from sdcm.stress.spresso_thread import (
    SPRESSO_METRICS_PORTS,
    SpressoStressThread,
    check_tsc,
    metrics_port,
    missing_tsc_flags,
    spresso_image,
    to_latte_cmd,
)
from sdcm.utils.common import get_sct_root_path
from unit_tests.lib.fake_remoter import FakeRemoter

pytestmark = [
    pytest.mark.usefixtures("events"),
]


@pytest.fixture
def no_ports_in_use(monkeypatch):
    """Start with no metrics port in use on any loader."""
    monkeypatch.setattr(spresso_thread, "_PORTS_IN_USE", {})


@pytest.fixture
def no_tsc_checked(monkeypatch):
    """Start with no loader checked for the TSC flags."""
    monkeypatch.setattr(spresso_thread, "_MISSING_TSC_FLAGS", {})


def make_thread(stress_cmd="spresso run -f write data_dir/latte/latte_cs_alike.rn -d 100", **params):
    """Make a spresso thread with fake loaders and the given params."""
    return SpressoStressThread(
        loader_set=types.SimpleNamespace(
            get_db_auth=lambda: None,
            test_config=types.SimpleNamespace(MULTI_REGION=False, tester_obj=object),
        ),
        stress_cmd=stress_cmd,
        timeout=60,
        node_list=["fake-db-node-1"],
        params={"cluster_backend": "k8s-local-kind", "use_hdrhistogram": True, **params},
    )


def loader_on(host, name, listening=()):
    """A loader at *host* whose remoter answers 'ss' with a listener on each port of *listening*."""
    remoter = FakeRemoter(hostname=host)
    remoter.result_map = {
        **{
            rf"ss -Htln 'sport = :{port}'": Result(stdout=f"LISTEN 0 4096 0.0.0.0:{port} 0.0.0.0:*", exited=0)
            for port in listening
        },
        r"ss ": Result(stdout="", exited=0),
    }
    return types.SimpleNamespace(name=name, ip_address=host, remoter=remoter)


def loader_with_cpu(name, cpu_report):
    """A loader whose remoter answers the CPU query of check_tsc() with *cpu_report*, and counts the calls."""
    remoter = FakeRemoter(hostname="127.0.0.1")
    remoter.result_map = {r"uname -m": Result(stdout=cpu_report, exited=0)}
    remoter.run = MagicMock(wraps=remoter.run)
    return types.SimpleNamespace(name=name, remoter=remoter)


@pytest.mark.parametrize(
    "stress_cmd, expected",
    [
        pytest.param("spresso run -f write x.rn", "latte run -f write x.rn", id="run"),
        pytest.param("  spresso schema x.rn", "latte schema x.rn", id="schema"),
        pytest.param('spresso run -P name="spresso" x.rn', 'latte run -P name="spresso" x.rn', id="first-only"),
    ],
)
def test_a_spresso_command_runs_as_latte(stress_cmd, expected):
    """Turns the first 'spresso' word of a command into 'latte' only."""
    assert to_latte_cmd(stress_cmd) == expected


def test_the_thread_parses_the_command_as_latte():
    """Gives the thread the Latte command line, so it finds the operation and the HDR file."""
    thread = make_thread("spresso run --function write:1,read:1 data_dir/latte/latte_cs_alike.rn -d 100")
    assert thread.stress_cmd.startswith("latte run ")
    assert thread.stress_operation == "mixed"
    assert thread.records_hdr()


@pytest.mark.parametrize(
    "built_cmd, expected",
    [
        pytest.param(
            "latte run -f write data_dir/latte/latte_cs_alike.rn -d 100 -q --hdrfile=x.hdr -- 10.0.0.1 ",
            "spresso run -f write data_dir/latte/latte_cs_alike.rn -d 100 -q --hdrfile=x.hdr -- 10.0.0.1 ",
            id="built-run",
        ),
        pytest.param('latte run -P name="latte" x.rn', 'spresso run -P name="latte" x.rn', id="first-only"),
    ],
)
def test_the_events_carry_the_spresso_command(built_cmd, expected):
    """Shows the unbuilt and the built command as 'spresso' in the events."""
    thread = make_thread()
    assert thread.event_cmd(thread.stress_cmd) == "spresso run -f write data_dir/latte/latte_cs_alike.rn -d 100"
    assert thread.event_cmd(built_cmd) == expected


@pytest.mark.parametrize("driver", ["rust", "gocql", "java"])
def test_the_driver_selects_the_image(driver):
    """Puts the driver in the image tag template."""
    assert spresso_image("scylladb/spresso:{driver}-driver-0.2.0", driver) == f"scylladb/spresso:{driver}-driver-0.2.0"


def test_an_unknown_driver_is_refused():
    """Refuses a driver that has no spresso image."""
    with pytest.raises(ValueError, match="Unknown spresso driver"):
        spresso_image("scylladb/spresso:{driver}-driver-0.2.0", "python")


def test_rust_is_the_default_driver():
    """Uses the rust image when spresso_driver is not set."""
    thread = make_thread(**{"stress_image.spresso": "scylladb/spresso:{driver}-driver-0.2.0"})
    assert thread.docker_image_name == "scylladb/spresso:rust-driver-0.2.0"


@pytest.mark.parametrize(
    "bpf, expected",
    [
        pytest.param("default", "-e SPRESSO_BPF=default --pid=host --cap-add BPF --cap-add PERFMON", id="on"),
        pytest.param(
            "default,usdt", "-e SPRESSO_BPF=default,usdt --pid=host --cap-add BPF --cap-add PERFMON", id="groups"
        ),
        pytest.param("off", "-e SPRESSO_BPF=off", id="off"),
    ],
)
def test_ebpf_gets_the_capabilities_and_the_host_pid_namespace(bpf, expected):
    """Gives the container the BPF capabilities and the host PID namespace only when eBPF is on."""
    assert make_thread(spresso_bpf=bpf).docker_opts() == expected


@pytest.mark.usefixtures("no_ports_in_use")
def test_containers_on_one_host_get_ports_apart():
    """Gives each container on a host its own metrics port, and frees it after the run."""
    loader, other_host = loader_on("10.0.0.1", "loader-1"), loader_on("10.0.0.2", "loader-2")
    with metrics_port(loader) as first, metrics_port(loader) as second, metrics_port(other_host) as other:
        assert (first, second, other) == (SPRESSO_METRICS_PORTS[0], SPRESSO_METRICS_PORTS[1], SPRESSO_METRICS_PORTS[0])
    with metrics_port(loader) as again:
        assert again == SPRESSO_METRICS_PORTS[0]


@pytest.mark.usefixtures("no_ports_in_use")
def test_loaders_that_share_a_host_share_its_ports():
    """Gives the docker loaders, which all run on 127.0.0.1, ports apart."""
    with (
        metrics_port(loader_on("127.0.0.1", "loader-1")) as first,
        metrics_port(loader_on("127.0.0.1", "loader-2")) as second,
    ):
        assert (first, second) == (SPRESSO_METRICS_PORTS[0], SPRESSO_METRICS_PORTS[1])


@pytest.mark.usefixtures("no_ports_in_use")
def test_a_port_that_another_process_listens_on_is_skipped():
    """Skips a port that a process outside this run holds, such as the spresso of another test."""
    with metrics_port(loader_on("10.0.0.1", "loader-1", listening=SPRESSO_METRICS_PORTS[:2])) as port:
        assert port == SPRESSO_METRICS_PORTS[2]


@pytest.mark.usefixtures("no_ports_in_use")
def test_a_host_without_ss_still_serves_metrics():
    """Takes the first port when 'ss' cannot tell which ports are in use."""
    loader = loader_on("10.0.0.1", "loader-1")
    loader.remoter.result_map = {r"ss ": Result(stdout="", stderr="ss: not found", exited=127)}
    with metrics_port(loader) as port:
        assert port == SPRESSO_METRICS_PORTS[0]


@pytest.mark.usefixtures("no_ports_in_use")
def test_a_host_with_all_ports_in_use_serves_no_metrics():
    """Gives no port when all metrics ports of the host are in use."""
    loader = loader_on("10.0.0.1", "loader-1")
    with contextlib.ExitStack() as held:
        for _ in SPRESSO_METRICS_PORTS:
            held.enter_context(metrics_port(loader))
        with metrics_port(loader) as port:
            assert port is None


@pytest.mark.usefixtures("no_ports_in_use")
@pytest.mark.parametrize(
    "stress_cmd, expected",
    [
        pytest.param("spresso run -f write x.rn", f" --metrics-address 0.0.0.0:{SPRESSO_METRICS_PORTS[0]}", id="run"),
        pytest.param("spresso schema x.rn", "", id="schema"),
    ],
)
def test_only_a_run_serves_metrics(stress_cmd, expected):
    """Adds '--metrics-address' to 'run' commands only."""
    with make_thread(stress_cmd).extra_run_args(loader_on("10.0.0.1", "loader-1")) as extra_args:
        assert extra_args == expected


@pytest.mark.parametrize(
    "cpu_report, expected",
    [
        pytest.param("x86_64\nflags\t\t: fpu vme tsc constant_tsc nonstop_tsc rdtscp\n", (), id="x86-with-flags"),
        pytest.param("x86_64\nflags\t\t: fpu vme tsc rdtscp\n", ("constant_tsc", "nonstop_tsc"), id="x86-without"),
        pytest.param("x86_64\nflags\t\t: fpu tsc constant_tsc\n", ("nonstop_tsc",), id="x86-without-nonstop"),
        pytest.param("x86_64\n", ("constant_tsc", "nonstop_tsc"), id="x86-no-flags-line"),
        pytest.param("aarch64\n", (), id="arm64"),
    ],
)
def test_spresso_needs_the_tsc_flags_on_x86_only(cpu_report, expected):
    """Finds the missing TSC flags on x86_64, and needs none on arm64."""
    assert missing_tsc_flags(cpu_report) == expected


@pytest.mark.usefixtures("no_tsc_checked")
def test_the_tsc_check_runs_once_per_loader():
    """Reads the CPU flags of a loader once."""
    loader = loader_with_cpu("loader-1", "x86_64\nflags\t\t: fpu tsc constant_tsc nonstop_tsc\n")
    check_tsc(loader)
    check_tsc(loader)
    assert loader.remoter.run.call_count == 1


@pytest.mark.usefixtures("no_tsc_checked")
def test_a_loader_without_the_tsc_flags_fails_with_their_names():
    """Names the missing TSC flags and the loader in the error."""
    loader = loader_with_cpu("loader-1", "x86_64\nflags\t\t: fpu tsc constant_tsc\n")
    with pytest.raises(RuntimeError, match="CPU of loader-1 lacks nonstop_tsc"):
        check_tsc(loader)


@pytest.mark.parametrize("script, found", [("latte_cs_alike.rn", True), ("missing.rn", False)])
def test_the_config_checks_the_rune_script_of_a_spresso_command(monkeypatch, script, found):
    """Fails the config check when the rune script of a spresso command is missing."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_CONFIG_FILES", '["test-cases/PR-provision-test.yaml"]')
    monkeypatch.setenv("SCT_STRESS_CMD", f"spresso run --function write -d 10m data_dir/latte/{script}")
    conf = SCTConfiguration()
    assert "spresso" in conf.list_of_stress_tools
    if found:
        conf.check_required_files()
    else:
        with pytest.raises(AssertionError, match="missing.rn"):
            conf.check_required_files()


@pytest.mark.parametrize(
    "stress_tools, expected",
    [
        pytest.param({"spresso"}, True, id="spresso"),
        pytest.param({"latte"}, False, id="latte"),
    ],
)
def test_the_monitor_scrapes_spresso_only_for_spresso_commands(stress_tools, expected):
    """Scrapes the spresso metrics only when a stress command uses spresso."""
    monitor = types.SimpleNamespace(params=types.SimpleNamespace(list_of_stress_tools=stress_tools))
    assert BaseMonitorSet.uses_spresso.func(monitor) is expected


def test_the_dashboard_comes_from_the_spresso_release_of_the_image():
    """Fails when Renovate bumps the spresso image and the dashboard stays at the old release."""
    root = Path(get_sct_root_path())
    image = (root / "defaults/docker_images/spresso/values_spresso.yaml").read_text()
    image_version = re.search(r"scylladb/spresso:\{driver\}-driver-(\d+\.\d+\.\d+)", image).group(1)
    dashboard = json.loads((root / "data_dir/spresso-grafana-dashboard.json").read_text())["dashboard"]
    dashboard_version = re.search(r"of spresso (\d+\.\d+\.\d+)\.", dashboard["description"]).group(1)
    assert dashboard_version == image_version, (
        f"stress_image.spresso is {image_version} and the dashboard is from {dashboard_version}: copy "
        f"monitoring/grafana/spresso.json of spresso {image_version} to data_dir/spresso-grafana-dashboard.json"
    )


def run_container(thread, tmp_path, loader):
    """Run _run_container of *thread* on *loader* with a fake container. Gives the result, the event and the container."""
    thread.node_list = [types.SimpleNamespace(cql_address="10.0.0.9")]
    container = MagicMock()
    container.run.return_value = types.SimpleNamespace(stdout="")
    with (
        patch.object(thread, "local_log_file", return_value=str(tmp_path / "spresso.log")),
        patch.object(thread, "hdr_file", return_value=HdrFile("x.hdr", "/root/x.hdr", str(tmp_path / "x.hdr"))),
        patch.object(thread, "start_container", return_value=container),
        patch.object(thread, "report_version"),
        patch.object(thread, "exporters", return_value=contextlib.ExitStack()),
        patch.object(thread, "hdr_logger", return_value=contextlib.nullcontext()),
        patch.object(thread, "build_stress_cmd", side_effect=lambda *_: f"{thread.stress_cmd} -q"),
    ):
        _, result, event = thread._run_container(loader, 0, 0, mounts="")
    return result, event, container


@pytest.mark.usefixtures("no_tsc_checked", "no_ports_in_use")
def test_a_loader_without_the_tsc_flags_fails_the_run_and_removes_the_container(tmp_path):
    """Reports the missing TSC flags on a SpressoStressEvent, runs nothing and removes the container."""
    loader = loader_on("10.0.0.1", "loader-1")
    loader.remoter.result_map = {
        r"uname -m": Result(stdout="x86_64\nflags\t\t: fpu tsc\n", exited=0),
        **loader.remoter.result_map,
    }
    thread = make_thread()
    thread.stop_test_on_failure = True

    result, event, container = run_container(thread, tmp_path, loader)

    assert result == {}
    assert isinstance(event, SpressoStressEvent)
    assert event.severity == Severity.CRITICAL
    assert "lacks constant_tsc, nonstop_tsc" in event.errors[0]
    container.run.assert_not_called()
    container.__exit__.assert_called_once()


@pytest.mark.usefixtures("no_tsc_checked", "no_ports_in_use")
def test_a_run_shows_the_spresso_command_with_its_metrics_address(tmp_path):
    """Runs the Latte command line with a metrics address, and shows it as the 'spresso' command on the event."""
    loader = loader_on("10.0.0.1", "loader-1")
    loader.remoter.result_map = {r"uname -m": Result(stdout="aarch64\n", exited=0), **loader.remoter.result_map}
    thread = make_thread(use_hdrhistogram=False)

    _, event, container = run_container(thread, tmp_path, loader)

    built_cmd = container.run.call_args.kwargs["cmd"]
    assert built_cmd == (
        f"latte run -f write data_dir/latte/latte_cs_alike.rn -d 100 -q"
        f" --metrics-address 0.0.0.0:{SPRESSO_METRICS_PORTS[0]} -- 10.0.0.9 "
    )
    assert event.stress_cmd == "spresso" + built_cmd.removeprefix("latte")
    assert not event.errors
