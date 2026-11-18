"""Unit tests for sizing the gradual test's dataset from the DB nodes' RAM and data disk."""

import logging
from fractions import Fraction
from functools import partial
from types import SimpleNamespace

import pytest
import yaml

import performance_regression_gradual_grow_throughput as gradual_grow_module
from sdcm.utils.dataset_sizing import (
    GB,
    GIB,
    LATTE_CYCLES,
    LATTE_END,
    LATTE_OFFSET,
    LATTE_ROW_COUNT,
    LATTE_START,
    SEQ_RANGE,
    DatasetScale,
    DatasetSizingConfig,
    NodeSize,
    catalog_node_size,
    dataset_scale,
    scale_dataset_params,
    scale_stress_command,
    scale_stress_rate,
    split_stress_commands,
)

TEST_CASE = "test-cases/performance/perf-regression-predefined-throughput-steps.yaml"
CONFIG = DatasetSizingConfig()
# What the reference instance types report: MemTotal is below the nominal 128 GiB, the XFS data disk a bit
# below the nominal 3750 GB.
I4I_4XLARGE = (int(125.6 * GIB), int(3.74e12))


def load_test_case_params():
    """The params of the cassandra-stress predefined-steps test-case."""
    with open(TEST_CASE, encoding="utf-8") as test_case:
        return yaml.safe_load(test_case)


def command_ranges(commands):
    """The (start, end) of each command's -pop seq= range."""
    return [tuple(int(bound) for bound in SEQ_RANGE.search(cmd).groups()) for cmd in commands]


def split_per_loader(cs_cmd_tmpl, cs_cmd_warm_up, num_loaders):
    """Split a read workload's commands one per loader, as the test class does."""
    workload = gradual_grow_module.Workload(
        workload_type="read",
        cs_cmd_tmpl=cs_cmd_tmpl,
        cs_cmd_warm_up=cs_cmd_warm_up,
        num_threads=1,
        throttle_steps=[],
        preload_data=True,
        drop_keyspace=False,
        wait_no_compactions=True,
        step_duration="15m",
        prepare_schema=False,
    )
    instance = SimpleNamespace(log=logging.getLogger(__name__))
    return gradual_grow_module.PerformanceRegressionPredefinedStepsTest.split_commands_per_loader(
        instance, workload=workload, num_loaders=num_loaders
    )


def latte_params():
    """The params of the latte test-case, with the time-bound write commands of its overlay."""
    with open(LATTE_TEST_CASE, encoding="utf-8") as test_case:
        params = yaml.safe_load(test_case)
    with open(LATTE_TIME_BOUND_WRITE, encoding="utf-8") as overlay:
        return params | {"stress_cmd_w_time_bound": yaml.safe_load(overlay)["stress_cmd_w"]}


def latte_values(cmd):
    """The cycle range, row_count, offset and cycle-count duration of a latte command; None for a missing one."""
    return {
        name: int(match.group(1)) if (match := pattern.search(cmd)) else None
        for name, pattern in (
            ("start", LATTE_START),
            ("end", LATTE_END),
            ("row_count", LATTE_ROW_COUNT),
            ("offset", LATTE_OFFSET),
            ("cycles", LATTE_CYCLES),
        )
    }


def latte_key(cmd, cycle):
    """The key latte_cs_alike.rn derives from a cycle: 'cycle % row_count + offset'."""
    value = latte_values(cmd)
    return cycle % value["row_count"] + value["offset"]


def assert_same_keys(split, commands):
    """Each split command's first, middle and last cycle maps to the key of the original command with that cycle."""
    for cmd in split:
        value = latte_values(cmd)
        for cycle in (value["start"], (value["start"] + value["end"]) // 2, value["end"]):
            original = next(c for c in commands if latte_values(c)["start"] <= cycle <= latte_values(c)["end"])
            assert latte_key(cmd, cycle) == latte_key(original, cycle), f"cycle {cycle} reads or writes another key"


def with_offsets(commands, offset_for):
    """Set each command's offset to offset_for(its values)."""
    return [LATTE_OFFSET.sub(f"-P offset={offset_for(latte_values(cmd))}", cmd, count=1) for cmd in commands]


@pytest.mark.parametrize(
    "ram_bytes, disk_bytes, expected",
    [
        pytest.param(*I4I_4XLARGE, (1, 1, 1), id="reference_instance_rounds_to_1"),
        pytest.param(int(251 * GIB), int(7.48e12), (2, 2, 2), id="twice_the_reference"),
        pytest.param(int(503 * GIB), int(3.74e12), (4, 1, 1), id="ram_heavy_preload_capped_by_disk"),
        pytest.param(int(62 * GIB), int(7.48e12), (Fraction(1, 2), 2, Fraction(1, 2)), id="disk_heavy"),
        pytest.param(int(15 * GIB), int(0.47e12), (Fraction(1, 4), Fraction(1, 4), Fraction(1, 4)), id="minimum_step"),
    ],
)
def test_dataset_scale(ram_bytes, disk_bytes, expected):
    """The RAM, disk and preload scales follow the node's size relative to the reference, rounded to the step."""
    scale = dataset_scale(ram_bytes=ram_bytes, disk_bytes=disk_bytes, config=CONFIG)
    assert (scale.ram, scale.disk, scale.preload) == expected


def test_reference_instance_keeps_the_test_case_dataset_exactly():
    """On the reference instance every command stays exactly as the test-case wrote it."""
    params = load_test_case_params()
    scale = dataset_scale(*I4I_4XLARGE, config=CONFIG)
    scaled = scale_dataset_params(params, scale)

    assert set(scaled) == {
        "stress_cmd_r",
        "stress_cmd_m",
        "stress_cmd_cache_warmup",
        "prepare_write_cmd",
        "stress_cmd_read_disk",
        "stress_cmd_w",
    }
    assert all(scaled[param] == params[param] for param in scaled)


@pytest.mark.parametrize("factor", [Fraction(1, 2), Fraction(5, 4), 2, 4])
@pytest.mark.parametrize("param", ["prepare_write_cmd", "stress_cmd_w", "stress_cmd_r", "stress_cmd_read_disk"])
def test_scaled_ranges_stay_contiguous_and_cover_the_scaled_total(param, factor):
    """Scaled ranges start at 1, follow each other without gaps, and end at the scaled total."""
    commands = load_test_case_params()[param]
    scaled = [scale_stress_command(cmd, Fraction(factor)) for cmd in commands]

    ranges = command_ranges(scaled)
    assert ranges[0][0] == 1
    assert all(next_start == end + 1 for (_, end), (next_start, _) in zip(ranges, ranges[1:]))
    assert ranges[-1][1] == int(command_ranges(commands)[-1][1] * Fraction(factor))


def test_row_count_follows_the_scaled_range():
    """A command's row count (n=) scales with its key range."""
    cmd = (
        "cassandra-stress write cl=ALL n=162500001 -mode connectionsPerHost=8 cql3 native "
        "-col 'size=FIXED(1024) n=FIXED(1)' -pop seq=162500002..325000002"
    )
    scaled = scale_stress_command(cmd, Fraction(2))
    assert "-pop seq=325000003..650000004" in scaled
    assert " n=325000002 " in scaled
    # The column spec is not a row count.
    assert "n=FIXED(1)" in scaled
    assert "connectionsPerHost=8" in scaled


@pytest.mark.parametrize(
    "cmd, expected",
    [
        pytest.param("cassandra-stress write n=1000 -rate threads=10", "cassandra-stress write n=500 -rate threads=10"),
        pytest.param(
            "cassandra-stress read duration=$duration -pop seq=1..5000000",
            "cassandra-stress read duration=$duration -pop seq=1..2500000",
        ),
        pytest.param("latte run --duration 30m workload.rn", "latte run --duration 30m workload.rn"),
    ],
)
def test_commands_without_a_range_or_a_row_count(cmd, expected):
    """A command scales only what it has: its row count, its key range, or neither."""
    assert scale_stress_command(cmd, Fraction(1, 2)) == expected


@pytest.mark.parametrize(
    "factor, threads, throttle",
    [
        pytest.param(Fraction(6), 300, 225000, id="24xlarge"),
        pytest.param(Fraction(1, 4), 13, 9375, id="minimum_step"),
        pytest.param(Fraction(1), 50, 37500, id="reference"),
    ],
)
def test_preload_rate_scales_with_its_rows(factor, threads, throttle):
    """The preload's threads and throttle scale with its rows, so it takes as long as on the reference."""
    params = load_test_case_params()
    scale = DatasetScale(ram=factor, disk=factor, preload=factor)
    scaled = scale_dataset_params(params, scale)

    for cmd in scaled["prepare_write_cmd"]:
        assert f"-rate threads={threads} throttle={throttle}/s" in cmd
    # The measured steps keep their placeholders.
    assert all("'threads=$threads $throttle'" in cmd for cmd in scaled["stress_cmd_w"] + scaled["stress_cmd_r"])
    assert all("'threads=$threads'" in cmd for cmd in scaled["stress_cmd_cache_warmup"])


def test_scale_stress_rate_leaves_placeholders_and_other_options():
    """Scaling the rate leaves the step placeholders and the other options alone."""
    cmd = "cassandra-stress write n=10 -mode connectionsPerHost=8 cql3 native -rate 'threads=$threads $throttle'"
    assert scale_stress_rate(cmd, Fraction(2)) == cmd


@pytest.mark.parametrize(
    "ram, raises",
    [
        pytest.param(Fraction(8), False, id="x2iedn_ram_32x_the_disk"),
        pytest.param(Fraction(33, 4), True, id="ram_33x_the_disk"),
    ],
)
def test_hot_ranges_must_stay_within_the_preload(ram, raises):
    """A RAM-scaled read range that ends past the preload stops the test before it reads unwritten keys."""
    scale = DatasetScale(ram=ram, disk=Fraction(1, 4), preload=Fraction(1, 4))
    if raises:
        with pytest.raises(ValueError, match="past the preload"):
            scale_dataset_params(latte_params(), scale)
    else:
        scaled = scale_dataset_params(latte_params(), scale)
        assert max(latte_values(cmd)["end"] for cmd in scaled["stress_cmd_r"]) <= max(
            latte_values(cmd)["end"] for cmd in scaled["prepare_write_cmd"]
        )


def test_scale_for_each_command():
    """Each command takes the scale of what it sizes: hot reads RAM, the preload and the writes disk."""
    scale = DatasetScale(ram=Fraction(4), disk=Fraction(1), preload=Fraction(1))
    assert [scale.for_param(param) for param in ("stress_cmd_r", "prepare_write_cmd", "stress_cmd_w")] == [4, 1, 1]


@pytest.mark.parametrize(
    "sizing_params, expected",
    [
        pytest.param(None, None, id="not_set"),
        pytest.param({}, None, id="empty_is_not_set"),
        pytest.param({"scale_step": 0.5}, DatasetSizingConfig(scale_step=0.5), id="override"),
        pytest.param(
            {"reference_instance_type": "i8g.4xlarge"},
            DatasetSizingConfig(reference_instance_type="i8g.4xlarge"),
            id="reference_instance_type",
        ),
    ],
)
def test_config_from_params(sizing_params, expected):
    """perf_dataset_sizing gives the sizing config, or None when it is not set."""
    assert DatasetSizingConfig.from_params(sizing_params) == expected


def test_test_class_sizes_every_command_from_the_smallest_node():
    """A node type the instance catalog doesn't size is measured on the node."""

    def node(ram_kib, disk_bytes):
        def run(cmd):
            return SimpleNamespace(stdout=f"{ram_kib}\n" if "meminfo" in cmd else f"{disk_bytes}\n")

        return SimpleNamespace(name="db-node", db_node_instance_type="docker", remoter=SimpleNamespace(run=run))

    test_class = gradual_grow_module.PerformanceRegressionPredefinedStepsTest
    params = load_test_case_params()
    instance = SimpleNamespace(
        params=params,
        log=logging.getLogger(__name__),
        # The smallest node has twice the reference RAM and disk.
        db_cluster=SimpleNamespace(
            data_nodes=[node(int(251 * GIB / 1024), int(7.48e12)), node(int(503 * GIB / 1024), int(14.9e12))],
            is_additional_data_volume_used=lambda: False,
        ),
        _node_memory_bytes=test_class._node_memory_bytes,
        _node_data_disk_bytes=test_class._node_data_disk_bytes,
    )
    instance.node_size = partial(test_class.node_size, instance)
    sized_params = (
        "stress_cmd_r",
        "stress_cmd_m",
        "stress_cmd_cache_warmup",
        "prepare_write_cmd",
        "stress_cmd_read_disk",
        "stress_cmd_w",
    )
    original = {param: list(params[param]) for param in sized_params}

    scale = test_class.size_dataset(instance, DatasetSizingConfig())

    assert (scale.ram, scale.disk, scale.preload) == (2, 2, 2)
    for param in sized_params:
        assert command_ranges(params[param])[-1][1] == 2 * command_ranges(original[param])[-1][1], param


@pytest.mark.parametrize(
    "instance_types, expected",
    [
        pytest.param(["i8g.4xlarge"] * 3, (1, 1, 1), id="reference_size_keeps_the_dataset"),
        pytest.param(["i8g.8xlarge", "i8g.16xlarge"], (2, 2, 2), id="smallest_node_twice_the_reference"),
        pytest.param(["c4a-highmem-16-lssd"], (1, Fraction(1, 2), Fraction(1, 2)), id="gce_smaller_disk"),
    ],
)
def test_test_class_sizes_nodes_from_the_instance_catalog(instance_types, expected):
    """A node type the instance catalog sizes is not measured: both it and the reference get nominal sizes."""

    def unmeasured(cmd):
        raise AssertionError(f"measured a node the catalog sizes: {cmd}")

    test_class = gradual_grow_module.PerformanceRegressionPredefinedStepsTest
    instance = SimpleNamespace(
        params=load_test_case_params(),
        log=logging.getLogger(__name__),
        db_cluster=SimpleNamespace(
            data_nodes=[
                SimpleNamespace(
                    name=f"db-node-{i}", db_node_instance_type=instance_type, remoter=SimpleNamespace(run=unmeasured)
                )
                for i, instance_type in enumerate(instance_types)
            ],
            is_additional_data_volume_used=lambda: False,
        ),
    )
    instance.node_size = partial(test_class.node_size, instance)

    scale = test_class.size_dataset(instance, DatasetSizingConfig())

    assert (scale.ram, scale.disk, scale.preload) == expected


def test_test_class_measures_the_data_disk_of_an_additional_data_volume():
    """With an additional data volume, the data disk is measured; the RAM still comes from the catalog."""
    measured = []

    def run(cmd):
        measured.append(cmd)
        assert "meminfo" not in cmd, "measured the RAM of a node the catalog sizes"
        return SimpleNamespace(stdout=f"{500 * GB}\n")

    test_class = gradual_grow_module.PerformanceRegressionPredefinedStepsTest
    instance = SimpleNamespace(
        params=load_test_case_params(),
        log=logging.getLogger(__name__),
        # An i4i.4xlarge with its data on a 500 GB EBS volume instead of its 3750 GB local NVMe.
        db_cluster=SimpleNamespace(
            data_nodes=[
                SimpleNamespace(name="db-node", db_node_instance_type="i4i.4xlarge", remoter=SimpleNamespace(run=run))
            ],
            is_additional_data_volume_used=lambda: True,
        ),
        _node_data_disk_bytes=test_class._node_data_disk_bytes,
    )
    instance.node_size = partial(test_class.node_size, instance)

    scale = test_class.size_dataset(instance, DatasetSizingConfig())

    assert len(measured) == 1
    assert scale.ram == 1
    # 500 / 3750 GB is x0.13, which gets the smallest step, not the x1 of the local disk.
    assert scale.disk == scale.preload == Fraction(1, 4)


def test_catalog_node_size():
    """RAM in GiB and local disk in GB, from any cloud; None for a type without a local disk or not listed."""
    assert catalog_node_size("i4i.4xlarge") == NodeSize(ram_bytes=128 * GIB, disk_bytes=3750 * GB)
    assert catalog_node_size("c4a-highmem-16-lssd") == NodeSize(ram_bytes=128 * GIB, disk_bytes=1500 * GB)
    assert catalog_node_size("m5.large") is None
    assert catalog_node_size("docker") is None


@pytest.mark.parametrize("parts", [1, 2, 3, 6, 8])
@pytest.mark.parametrize(
    "param", ["stress_cmd_w", "stress_cmd_r", "stress_cmd_m", "stress_cmd_read_disk", "stress_cmd_cache_warmup"]
)
def test_split_commands_cover_the_same_range_in_equal_parts(param, parts):
    """Split commands cover the original range in equal, contiguous parts."""
    commands = load_test_case_params()[param]
    split = split_stress_commands(commands, parts)

    assert len(split) == parts
    ranges = command_ranges(split)
    assert ranges[0][0] == command_ranges(commands)[0][0]
    assert ranges[-1][1] == command_ranges(commands)[-1][1]
    assert all(next_start == end + 1 for (_, end), (next_start, _) in zip(ranges, ranges[1:]))
    lengths = [end - start + 1 for start, end in ranges]
    assert max(lengths) - min(lengths) <= 1
    # Only the range and the row count change.
    assert {SEQ_RANGE.sub("", cmd).split(" n=")[0] for cmd in split} == {SEQ_RANGE.sub("", commands[0]).split(" n=")[0]}


def test_split_row_count_follows_the_range():
    """Each split command's row count follows its part of the range."""
    commands = load_test_case_params()["stress_cmd_w"]
    split = split_stress_commands(commands, 8)

    assert "n=201326592 " in split[0]
    assert "-pop seq=1..201326592" in split[0]
    assert "-pop seq=1409286145..1610612736" in split[-1]
    assert all("n=FIXED(1)" in cmd for cmd in split)


def test_split_keeps_the_commands_when_they_already_match_the_loaders():
    """Commands that already match the loaders are kept as they are."""
    commands = load_test_case_params()["stress_cmd_r"]
    assert split_stress_commands(commands, 4) == commands


@pytest.mark.parametrize(
    "commands",
    [
        pytest.param(
            ["cassandra-stress read -pop seq=1..10", "cassandra-stress mixed -pop seq=11..20"], id="different_commands"
        ),
        pytest.param(["cassandra-stress read -pop seq=1..10", "cassandra-stress read -pop seq=12..20"], id="gap"),
        pytest.param(["latte run --duration 30m workload.rn"], id="no_range"),
        pytest.param(["cassandra-stress read -pop seq=1..2"], id="more_parts_than_rows"),
    ],
)
def test_commands_that_cant_be_split(commands):
    """Commands with different operations, a gap, no range, or more parts than rows can't be split."""
    assert split_stress_commands(commands, 3) is None


@pytest.mark.parametrize("num_loaders", [2, 6])
def test_test_class_gives_every_loader_one_command(num_loaders):
    """The test class gives every loader one measured and one warm-up command."""
    params = load_test_case_params()
    workload = split_per_loader(params["stress_cmd_r"], params["stress_cmd_cache_warmup"], num_loaders)

    assert len(workload.cs_cmd_tmpl) == num_loaders
    assert len(workload.cs_cmd_warm_up) == num_loaders


UNSPLITTABLE = ["cassandra-stress read -pop seq=1..10", "cassandra-stress mixed -pop seq=11..20"]


def test_test_class_rejects_measured_commands_it_cant_split():
    """Each step's rate is divided by the loaders, so 2 measured commands on 4 loaders would offer half of it."""
    with pytest.raises(ValueError, match="Can't split the 2 measured commands of 'read' into one per loader"):
        split_per_loader(UNSPLITTABLE, None, 4)


def test_test_class_keeps_warm_up_commands_it_cant_split(caplog):
    """Warm-up commands that can't be split are kept, with a log line saying so."""
    measured = ["cassandra-stress read -pop seq=1..10"] * 4
    workload = split_per_loader(measured, UNSPLITTABLE, 4)

    assert workload.cs_cmd_tmpl == measured
    assert workload.cs_cmd_warm_up == UNSPLITTABLE
    assert "Can't split" in caplog.text


LATTE_TEST_CASE = "test-cases/performance/latte-perf-regression-predefined-throughput-steps-tablets.yaml"
LATTE_TIME_BOUND_WRITE = "configurations/performance/best-throughput/latte_time_bound_write.yaml"


LATTE_PARAMS = [
    "prepare_write_cmd",
    "stress_cmd_w",
    "stress_cmd_w_time_bound",
    "stress_cmd_r",
    "stress_cmd_m",
    "stress_cmd_cache_warmup",
    "stress_cmd_read_disk",
]


def test_latte_reference_instance_keeps_the_test_case_dataset_exactly():
    """On the reference instance every latte command stays exactly as the test-case wrote it."""
    params = latte_params()
    scaled = scale_dataset_params(params, dataset_scale(*I4I_4XLARGE, config=CONFIG))
    assert all(scaled[param] == params[param] for param in scaled)


@pytest.mark.parametrize("factor", [Fraction(1, 2), Fraction(5, 4), 2])
@pytest.mark.parametrize("param", LATTE_PARAMS)
def test_latte_ranges_offsets_and_row_counts_scale_together(param, factor):
    """A latte command's cycle range, offset and row_count scale together."""
    commands = latte_params()[param]
    original = [latte_values(cmd) for cmd in commands]
    scaled = [latte_values(scale_stress_command(cmd, factor)) for cmd in commands]

    assert scaled[0]["start"] == 1
    assert all(after["start"] == before["end"] + 1 for before, after in zip(scaled, scaled[1:]))
    assert scaled[-1]["end"] == int(original[-1]["end"] * factor)
    per_range_offset = len({value["offset"] for value in original}) > 1
    for before, after in zip(original, scaled):
        if per_range_offset:
            assert after["offset"] == after["start"] - 1, "the offset is still the first cycle minus 1"
        else:
            assert after["offset"] == int(before["offset"] * factor), "a shared offset scales with the key space"
        assert after["row_count"] == int(before["row_count"] * factor)
        if before["cycles"] is not None:
            assert after["cycles"] == after["end"] - after["start"] + 1, "a whole-range duration follows the range"


def test_latte_time_bound_commands_keep_their_duration():
    """Scaling keeps a time-bound latte command's duration and step placeholders."""
    (cmd, *_) = latte_params()["stress_cmd_r"]
    scaled = scale_stress_command(cmd, Fraction(1, 2))
    assert "--duration $duration" in scaled
    assert "--threads $threads --concurrency $concurrency $throttle" in scaled


@pytest.mark.parametrize("factor, threads, rate", [(Fraction(1, 2), 30, 46875), (2, 120, 187500)])
def test_latte_preload_rate_scales_with_its_rows(factor, threads, rate):
    """The latte preload's threads and rate scale with its rows, and its concurrency stays."""
    (cmd, *_) = latte_params()["prepare_write_cmd"]
    scaled = scale_stress_rate(cmd, factor)
    assert f"--threads {threads} " in scaled
    assert f"--rate {rate}" in scaled
    assert "--concurrency 15" in scaled


@pytest.mark.parametrize("parts", [2, 3, 8])
@pytest.mark.parametrize("param", ["stress_cmd_w", "stress_cmd_w_time_bound", "stress_cmd_r", "stress_cmd_read_disk"])
def test_latte_split_commands_cover_the_same_range_in_equal_parts(param, parts):
    """Split latte commands cover the original cycle range in equal, contiguous parts."""
    commands = latte_params()[param]
    split = split_stress_commands(commands, parts)

    values = [latte_values(cmd) for cmd in split]
    assert len(split) == parts
    assert values[0]["start"] == latte_values(commands[0])["start"]
    assert values[-1]["end"] == latte_values(commands[-1])["end"]
    assert all(after["start"] == before["end"] + 1 for before, after in zip(values, values[1:]))
    assert max(v["end"] - v["start"] for v in values) - min(v["end"] - v["start"] for v in values) <= 1
    for value in values:
        assert value["row_count"] == latte_values(commands[0])["row_count"]
        if value["cycles"] is not None:
            assert value["cycles"] == value["end"] - value["start"] + 1
    if len({latte_values(cmd)["offset"] for cmd in commands}) > 1:
        assert all(value["offset"] == value["start"] - 1 for value in values)
    else:
        assert_same_keys(split, commands)


@pytest.mark.parametrize("offset", [0, 1000])
def test_latte_split_commands_with_a_shared_offset_keep_the_keys_of_each_cycle(offset):
    """Split latte commands that share one offset keep it, so every cycle keeps its key."""
    commands = with_offsets(latte_params()["stress_cmd_r"], lambda value: offset)
    split = split_stress_commands(commands, 3)

    assert all(latte_values(cmd)["offset"] == offset for cmd in split)
    assert_same_keys(split, commands)


def test_latte_split_commands_with_an_offset_per_range_get_the_offset_of_their_range():
    """Split latte commands with an offset per range get the offset of their own range."""
    commands = with_offsets(latte_params()["stress_cmd_r"], lambda value: value["start"] - 1)
    split = split_stress_commands(commands, 3)

    assert [latte_values(cmd)["offset"] for cmd in split] == [latte_values(cmd)["start"] - 1 for cmd in split]


def test_latte_commands_with_another_offset_cant_be_split():
    """Latte commands whose offsets are neither shared nor per range can't be split."""
    commands = with_offsets(latte_params()["stress_cmd_r"], lambda value: value["start"] - 1)
    shifted = [LATTE_OFFSET.sub("-P offset=7", commands[0], count=1), *commands[1:]]
    assert split_stress_commands(shifted, 2) is None
