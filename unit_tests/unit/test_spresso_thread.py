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

import types

import pytest

from performance_regression_gradual_grow_throughput import is_latte_command
from sdcm.cluster import BaseMonitorSet
from sdcm.sct_config import SCTConfiguration
from sdcm.stress import spresso_thread
from sdcm.stress.spresso_thread import (
    SPRESSO_METRICS_PORTS,
    SpressoStressThread,
    check_tsc,
    metrics_port,
    missing_tsc_flags,
    spresso_image,
    to_latte_cmd,
)

pytestmark = [
    pytest.mark.usefixtures("events"),
]


def _thread(stress_cmd="spresso run -f write data_dir/latte/latte_cs_alike.rn -d 100", **params):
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


@pytest.mark.parametrize(
    "stress_cmd, expected",
    [
        pytest.param("spresso run -f write x.rn", "latte run -f write x.rn", id="run"),
        pytest.param("  spresso schema x.rn", "latte schema x.rn", id="schema"),
        pytest.param('spresso run -P name="spresso" x.rn', 'latte run -P name="spresso" x.rn', id="first-only"),
    ],
)
def test_a_spresso_command_runs_as_latte(stress_cmd, expected):
    assert to_latte_cmd(stress_cmd) == expected


def test_the_thread_parses_the_command_as_latte():
    thread = _thread("spresso run --function write:1,read:1 data_dir/latte/latte_cs_alike.rn -d 100")
    assert thread.stress_cmd.startswith("latte run ")
    assert thread.stress_operation == "mixed"
    assert thread.records_hdr()


@pytest.mark.parametrize("driver", ["rust", "gocql", "java"])
def test_the_driver_selects_the_image(driver):
    assert spresso_image("scylladb/spresso:{driver}-driver-0.2.0", driver) == f"scylladb/spresso:{driver}-driver-0.2.0"


def test_an_unknown_driver_is_refused():
    with pytest.raises(ValueError, match="Unknown spresso driver"):
        spresso_image("scylladb/spresso:{driver}-driver-0.2.0", "python")


def test_rust_is_the_default_driver():
    thread = _thread(**{"stress_image.spresso": "scylladb/spresso:{driver}-driver-0.2.0"})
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
    assert _thread(spresso_bpf=bpf).docker_opts() == expected


@pytest.fixture
def no_ports_in_use(monkeypatch):
    monkeypatch.setattr(spresso_thread, "_PORTS_IN_USE", {})


@pytest.mark.usefixtures("no_ports_in_use")
def test_containers_on_one_loader_get_ports_apart():
    with metrics_port("loader-1") as first, metrics_port("loader-1") as second, metrics_port("loader-2") as other:
        assert (first, second, other) == (SPRESSO_METRICS_PORTS[0], SPRESSO_METRICS_PORTS[1], SPRESSO_METRICS_PORTS[0])
    with metrics_port("loader-1") as again:
        assert again == SPRESSO_METRICS_PORTS[0]


@pytest.mark.usefixtures("no_ports_in_use")
def test_a_loader_with_all_ports_in_use_serves_no_metrics():
    held = [metrics_port("loader-1") for _ in SPRESSO_METRICS_PORTS]
    for port in held:
        port.__enter__()
    with metrics_port("loader-1") as port:
        assert port is None
    for port in held:
        port.__exit__(None, None, None)


X86_FLAGS = "flags\t\t: fpu vme tsc constant_tsc nonstop_tsc rdtscp"


@pytest.mark.parametrize(
    "cpu_report, expected",
    [
        pytest.param(f"x86_64\n{X86_FLAGS}\n", (), id="x86-with-flags"),
        pytest.param("x86_64\nflags\t\t: fpu vme tsc rdtscp\n", ("constant_tsc", "nonstop_tsc"), id="x86-without"),
        pytest.param("x86_64\nflags\t\t: fpu tsc constant_tsc\n", ("nonstop_tsc",), id="x86-without-nonstop"),
        pytest.param("x86_64\n", ("constant_tsc", "nonstop_tsc"), id="x86-no-flags-line"),
        pytest.param("aarch64\n", (), id="arm64"),
    ],
)
def test_spresso_needs_the_tsc_flags_on_x86_only(cpu_report, expected):
    assert missing_tsc_flags(cpu_report) == expected


class _CpuLoader:
    def __init__(self, name, cpu_report):
        self.name = name
        self.calls = 0
        self.remoter = types.SimpleNamespace(run=self._run)
        self._cpu_report = cpu_report

    def _run(self, cmd, **_):
        self.calls += 1
        return types.SimpleNamespace(stdout=self._cpu_report)


@pytest.fixture
def no_tsc_checked(monkeypatch):
    monkeypatch.setattr(spresso_thread, "_MISSING_TSC_FLAGS", {})


@pytest.mark.usefixtures("no_tsc_checked")
def test_the_tsc_check_runs_once_per_loader():
    loader = _CpuLoader("loader-1", f"x86_64\n{X86_FLAGS}\n")
    check_tsc(loader)
    check_tsc(loader)
    assert loader.calls == 1


@pytest.mark.usefixtures("no_tsc_checked")
def test_a_loader_without_the_tsc_flags_fails_with_their_names():
    loader = _CpuLoader("loader-1", "x86_64\nflags\t\t: fpu tsc constant_tsc\n")
    for _ in range(2):
        with pytest.raises(RuntimeError, match="CPU of loader-1 lacks nonstop_tsc"):
            check_tsc(loader)
    assert loader.calls == 1


def test_the_default_port_of_spresso_stays_free():
    assert 9190 not in SPRESSO_METRICS_PORTS


def test_spresso_commands_take_the_latte_step_format():
    assert is_latte_command("spresso run --function read data_dir/latte/latte_cs_alike.rn")
    assert not is_latte_command("spresso schema data_dir/latte/latte_cs_alike.rn")


@pytest.mark.parametrize("script, found", [("latte_cs_alike.rn", True), ("missing.rn", False)])
def test_the_config_checks_the_rune_script_of_a_spresso_command(monkeypatch, script, found):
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
    monitor = types.SimpleNamespace(params=types.SimpleNamespace(list_of_stress_tools=stress_tools))
    assert BaseMonitorSet.uses_spresso.func(monitor) is expected


def test_the_events_carry_the_spresso_command():
    stress_cmd = "spresso run -f write data_dir/latte/latte_cs_alike.rn -d 100"
    thread = _thread(stress_cmd)
    assert thread.spresso_cmd == stress_cmd
    assert thread.stress_cmd.startswith("latte run ")
