"""The latte steps test cases read only keys that their prepare stage writes.

latte runs the cycles in [--start-cycle, --end-cycle) and wraps around at the end.
latte_cs_alike.rn (sequential distribution) maps a cycle to key 'cycle % row_count + offset'.
"""

import re
from pathlib import Path

import pytest
import yaml

TEST_CASES = Path(__file__).parents[2] / "test-cases" / "performance"
READ_KEYS = ("stress_cmd_cache_warmup", "stress_cmd_r", "stress_cmd_read_disk", "stress_cmd_m")
# The ranges of the cassandra-stress twin, perf-regression-predefined-throughput-steps.yaml
CS_PREPARED = (1, 650_000_004)
CS_READ = (1, 20_000_000)


def _int_arg(cmd, pattern, default=None):
    match = re.search(pattern, cmd)
    return int(match.group(1)) if match else default


def key_range(cmd):
    """First and last key of one latte command, as latte_cs_alike.rn computes them."""
    start = _int_arg(cmd, r"--start-cycle (\d+)", 0)
    end = _int_arg(cmd, r"--end-cycle (\d+)")
    rows = _int_arg(cmd, r"row_count=(\d+)", 1_000_000)
    offset = _int_arg(cmd, r"offset=(\d+)", 0)
    assert end is not None, f"no --end-cycle: {cmd}"
    assert end - start <= rows, f"the cycle range wraps row_count: {cmd}"
    first, last = start % rows + offset, (end - 1) % rows + offset
    assert first <= last, f"the key range wraps row_count: {cmd}"
    return first, last


def merged(ranges):
    out = []
    for first, last in sorted(ranges):
        if out and first <= out[-1][1] + 1:
            out[-1] = (out[-1][0], max(out[-1][1], last))
        else:
            out.append((first, last))
    return out


@pytest.mark.parametrize(
    "test_case",
    [
        "latte-perf-regression-predefined-throughput-steps-tablets.yaml",
        "latte-perf-regression-predefined-throughput-steps-vnodes.yaml",
    ],
)
def test_latte_steps_read_only_prepared_keys(test_case):
    data = yaml.safe_load((TEST_CASES / test_case).read_text())

    prepared = merged(key_range(cmd) for cmd in data["prepare_write_cmd"])
    assert prepared == [CS_PREPARED], "prepare must write the same keys as cassandra-stress"

    for key in READ_KEYS:
        for cmd in data[key]:
            first, last = key_range(cmd)
            assert any(p_first <= first and last <= p_last for p_first, p_last in prepared), (
                f"{key} reads keys {first}..{last}, which prepare does not write"
            )

    assert merged(key_range(cmd) for cmd in data["stress_cmd_r"]) == [CS_READ]
    assert merged(key_range(cmd) for cmd in data["stress_cmd_cache_warmup"]) == [CS_READ]
