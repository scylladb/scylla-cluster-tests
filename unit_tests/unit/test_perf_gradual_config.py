"""Unit tests for perf_gradual_throttle_steps dict format validation."""

import pytest

from sdcm.sct_config import SCTConfiguration
from sdcm.utils.dataset_sizing import DatasetSizingConfig


@pytest.fixture(autouse=True)
def _set_env(monkeypatch):
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-1234")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")


def test_string_format_backward_compatibility():
    """Test that string format (cassandra-stress) still works."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {"read": ["100000", "150000", "200000"], "write": ["50000", "100000"]},
            "perf_gradual_threads": {"read": 100, "write": 50},
        }
    )
    config.verify_configuration()


def test_dict_format_with_all_fields():
    """Test dict format with threads, concurrency, and rate."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {
                "read": [
                    {"threads": 10, "concurrency": 128, "rate": "100000"},
                    {"threads": 20, "concurrency": 256, "rate": "200000"},
                ]
            }
        }
    )
    config.verify_configuration()


def test_dict_format_with_only_threads_and_concurrency():
    """Test dict format with threads and concurrency but no rate (unthrottled)."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {
                "mixed": [{"threads": 30, "concurrency": 40}, {"threads": 35, "concurrency": 40}]
            }
        }
    )
    config.verify_configuration()


def test_dict_format_requires_perf_gradual_threads_when_missing_threads():
    """Test that dict without threads field requires perf_gradual_threads."""
    config = SCTConfiguration()
    config.update({"perf_gradual_throttle_steps": {"write": [{"concurrency": 128, "rate": "100000"}]}})
    with pytest.raises(ValueError, match="perf_gradual_threads should be defined"):
        config.verify_configuration()


def test_mixed_threads_without_fallback():
    """Test that mixing dict steps with and without threads, but no perf_gradual_threads fallback, raises."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {
                "read": [
                    {"threads": 10, "concurrency": 128, "rate": "100000"},
                    {"concurrency": 256, "rate": "200000"},  # missing threads
                ]
            }
        }
    )
    with pytest.raises(ValueError, match="perf_gradual_threads should be defined"):
        config.verify_configuration()


def test_mixed_format_same_workload():
    """Test that mixing string and dict in same workload works when fallback is provided."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {
                "read": [
                    "100000",  # string
                    {"threads": 20, "concurrency": 256, "rate": "200000"},  # dict
                ]
            },
            "perf_gradual_threads": {"read": 100},
        }
    )
    config.verify_configuration()


def test_mixed_format_different_workloads():
    """Test using string format for one workload, dict for another."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {
                "read": ["100000", "150000"],  # string format
                "write": [
                    {"threads": 15, "concurrency": 128, "rate": "50000"},
                    {"threads": 20, "concurrency": 256, "rate": "100000"},
                ],  # dict format
            },
            "perf_gradual_threads": {"read": 100},  # only needed for read (string format)
        }
    )
    config.verify_configuration()


@pytest.mark.parametrize(
    "steps,match",
    [
        pytest.param(
            [{"threads": "10", "concurrency": 128, "rate": "100000"}],
            "'threads' must be a positive integer",
            id="threads_string",
        ),
        pytest.param(
            [{"threads": -10, "concurrency": 128, "rate": "100000"}],
            "'threads' must be a positive integer",
            id="threads_negative",
        ),
        pytest.param(
            [{"threads": 10, "concurrency": "128", "rate": "100000"}],
            "'concurrency' must be a positive integer",
            id="concurrency_string",
        ),
        pytest.param(
            [{"threads": 10, "concurrency": 0, "rate": "100000"}],
            "'concurrency' must be a positive integer",
            id="concurrency_zero",
        ),
        pytest.param(
            [{"threads": 10, "concurrency": 128, "rate": 100000}],
            "'rate' must be a string",
            id="rate_int",
        ),
        pytest.param(
            [{}],
            "dict must have at least one key",
            id="empty_dict",
        ),
        pytest.param(
            [[100000]],
            "each step must be a string, int, or dict",
            id="list_step",
        ),
    ],
)
def test_invalid_step_values(steps, match):
    """Test that invalid step values are rejected with clear error messages."""
    config = SCTConfiguration()
    extra = {}
    # list step type needs perf_gradual_threads to avoid hitting that error first
    if any(isinstance(s, list) for s in steps):
        extra["perf_gradual_threads"] = {"read": 100}
    config.update({"perf_gradual_throttle_steps": {"read": steps}, **extra})
    with pytest.raises(ValueError, match=match):
        config.verify_configuration()


def test_rate_unthrottled_string():
    """Test that 'unthrottled' is a valid rate value."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_gradual_throttle_steps": {
                "read": [
                    {"threads": 10, "concurrency": 128, "rate": "100000"},
                    {"threads": 20, "concurrency": 256, "rate": "unthrottled"},
                ]
            }
        }
    )
    config.verify_configuration()


def test_latency_limit_default():
    """Test that the default latency limit is P99 of 10 ms for every sub-test."""
    config = SCTConfiguration()
    config.verify_configuration()
    assert config.get("perf_gradual_latency_limit") == {"default": {"percentile_99": 10}}


def test_latency_limit_per_workload_override():
    """Test that a sub-test can have its own latency limit next to the default."""
    config = SCTConfiguration()
    config.update(
        {"perf_gradual_latency_limit": {"default": {"percentile_99": 10}, "read_disk_only": {"percentile_99": 15.5}}}
    )
    config.verify_configuration()


@pytest.mark.parametrize(
    "latency_limit, match",
    [
        pytest.param({"default": 10}, "single 'percentile_99' key", id="not_a_dict"),
        pytest.param({"default": {"percentile_90": 5}}, "single 'percentile_99' key", id="wrong_percentile"),
        pytest.param(
            {"default": {"percentile_99": 10, "percentile_90": 5}}, "single 'percentile_99' key", id="extra_key"
        ),
        pytest.param({"default": {"percentile_99": 0}}, "positive number", id="zero"),
        pytest.param({"default": {"percentile_99": -1}}, "positive number", id="negative"),
        pytest.param({"default": {"percentile_99": "10"}}, "positive number", id="string"),
        pytest.param({"default": {"percentile_99": True}}, "positive number", id="bool"),
    ],
)
def test_invalid_latency_limit(latency_limit, match):
    """Test that malformed latency limits are rejected with clear error messages."""
    config = SCTConfiguration()
    config.update({"perf_gradual_latency_limit": latency_limit})
    with pytest.raises(ValueError, match=match):
        config.verify_configuration()


def test_best_throughput_search_is_off_by_default():
    """The rate search is off unless perf_best_throughput_search is set."""
    config = SCTConfiguration()
    config.verify_configuration()
    assert not config.get("perf_best_throughput_search")


def test_best_throughput_search_valid():
    """A complete search configuration passes the config check."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_best_throughput_search": {
                "default": {
                    "min_rate_per_shard": 1000,
                    "max_rate_per_shard": 60000,
                    "max_steps": 8,
                    "precision_pct": 5,
                },
                "read_disk_only": {
                    "max_rate_per_shard": 20000,
                    "min_sent_ratio": 0.9,
                    "baseline_range_pct": 20,
                    "max_loader_cpu_pct": 85,
                    "max_busiest_shard_util_pct": 98.5,
                    "repeat_runs": 0,
                    "max_repeat_steps": 4,
                },
            },
            "perf_best_throughput_baselines": {"i8g": {"read": 40000}, "i4i.4xlarge": {"write": 15000}},
        }
    )
    config.verify_configuration()


@pytest.mark.parametrize(
    "search, match",
    [
        pytest.param({"default": 16}, "should be a dict with keys from", id="not_a_dict"),
        pytest.param({"default": {"threads": 16}}, "should be a dict with keys from", id="unknown_key"),
        pytest.param({"default": {"min_rate_per_shard": 0}}, "positive integer", id="zero_min_rate"),
        pytest.param({"default": {"max_rate_per_shard": 1.5}}, "positive integer", id="float_max_rate"),
        pytest.param({"default": {"max_steps": True}}, "positive integer", id="bool_steps"),
        pytest.param({"default": {"max_steps": 1}}, "at least 2", id="one_step"),
        pytest.param({"default": {"precision_pct": -5}}, "positive number", id="negative_precision"),
        pytest.param({"read": {"min_sent_ratio": "0.9"}}, "positive number", id="string_sent_ratio"),
        pytest.param({"read": {"min_sent_ratio": 1.5}}, "at most 1", id="sent_ratio_above_one"),
        pytest.param({"default": {"min_rate_per_shard": 60000}}, "should be below", id="min_not_below_default_max"),
        pytest.param({"default": {"baseline_range_pct": 100}}, "below 100", id="baseline_range_too_wide"),
        pytest.param({"default": {"max_loader_cpu_pct": 120}}, "at most 100", id="loader_cpu_above_100"),
        pytest.param({"default": {"max_loader_cpu_pct": 0}}, "positive number", id="zero_loader_cpu"),
        pytest.param({"read": {"max_busiest_shard_util_pct": 101}}, "at most 100", id="busiest_shard_above_100"),
        pytest.param({"read": {"max_busiest_shard_util_pct": 0}}, "positive number", id="zero_busiest_shard"),
        pytest.param({"read": {"repeat_runs": -1}}, "non-negative integer", id="negative_repeat_runs"),
        pytest.param({"read": {"repeat_runs": 1.5}}, "non-negative integer", id="float_repeat_runs"),
        pytest.param({"read": {"max_repeat_steps": 0}}, "positive integer", id="zero_repeat_budget"),
        pytest.param(
            {"default": {"max_repeat_steps": 2}, "read": {"repeat_runs": 3}},
            "for read: 'max_repeat_steps' should be at least 'repeat_runs'",
            id="repeat_budget_below_repeat_runs",
        ),
        pytest.param(
            {"default": {"max_rate_per_shard": 5000}, "read": {"min_rate_per_shard": 5000}},
            "for read: 'min_rate_per_shard'",
            id="merged_bounds_of_a_workload",
        ),
    ],
)
def test_invalid_best_throughput_search(search, match):
    """An invalid search configuration fails the config check with a message that names the problem."""
    config = SCTConfiguration()
    config.update({"perf_best_throughput_search": search})
    with pytest.raises(ValueError, match=match):
        config.verify_configuration()


@pytest.mark.parametrize(
    "baselines",
    [
        pytest.param({"i8g": 40000}, id="no_sub_test"),
        pytest.param({"i8g": {"read": 0}}, id="zero"),
        pytest.param({"i8g": {"read": 4.5e4}}, id="float"),
    ],
)
def test_invalid_best_throughput_baselines(baselines):
    """Baselines must map sub-tests to a positive integer rate per shard."""
    config = SCTConfiguration()
    config.update({"perf_best_throughput_baselines": baselines})
    with pytest.raises(ValueError, match="should map sub-tests to a positive integer rate per shard"):
        config.verify_configuration()


def test_dataset_sizing_is_off_by_default():
    """Dataset sizing is off unless perf_dataset_sizing is set."""
    config = SCTConfiguration()
    config.verify_configuration()
    assert not config.get("perf_dataset_sizing")
    assert DatasetSizingConfig.from_params(config.get("perf_dataset_sizing")) is None


def test_dataset_sizing_valid():
    """A reference instance type from the catalog and a positive scale step pass the config check."""
    config = SCTConfiguration()
    config.update({"perf_dataset_sizing": {"reference_instance_type": "i8g.4xlarge", "scale_step": 0.25}})
    config.verify_configuration()


@pytest.mark.parametrize(
    "sizing, match",
    [
        pytest.param({"ram_gib": 128}, "should be a dict with keys from", id="unknown_key"),
        pytest.param({"scale_step": 0}, "positive number", id="zero_step"),
        pytest.param({"scale_step": "0.25"}, "positive number", id="string_step"),
        pytest.param({"scale_step": True}, "positive number", id="bool_step"),
        pytest.param({"reference_instance_type": "i4i.huge"}, "instance_catalog", id="type_not_in_catalog"),
        pytest.param({"reference_instance_type": "m5.large"}, "instance_catalog", id="type_without_a_local_disk"),
    ],
)
def test_invalid_dataset_sizing(sizing, match):
    """An invalid sizing configuration fails the config check with a message that names the problem."""
    config = SCTConfiguration()
    config.update({"perf_dataset_sizing": sizing})
    with pytest.raises(ValueError, match=match):
        config.verify_configuration()


def test_overload_steps_are_off_by_default():
    """Overload steps are off unless perf_overload_steps is set."""
    config = SCTConfiguration()
    config.verify_configuration()
    assert not config.get("perf_overload_steps")


def test_overload_steps_valid():
    """Overload factors with a goodput ratio, per sub-test or by default, pass the config check."""
    config = SCTConfiguration()
    config.update(
        {
            "perf_overload_steps": {
                "default": {"factors": [1.3, 2], "min_goodput_ratio": 0.9},
                "write": {"factors": [1.5]},
            }
        }
    )
    config.verify_configuration()


@pytest.mark.parametrize(
    "overload, match",
    [
        pytest.param({"default": [1.3]}, "should be a dict with keys from", id="not_a_dict"),
        pytest.param({"default": {"rates": [1.3]}}, "should be a dict with keys from", id="unknown_key"),
        pytest.param({"default": {"factors": []}}, "non-empty list of numbers above 1", id="no_factors"),
        pytest.param({"default": {"factors": [0.8]}}, "non-empty list of numbers above 1", id="factor_below_1"),
        pytest.param({"default": {"factors": "1.3"}}, "non-empty list of numbers above 1", id="factors_string"),
        pytest.param({"default": {"max_threads_multiplier": 4}}, "should be a dict with keys from", id="thread_cap"),
        pytest.param({"default": {"min_goodput_ratio": 1.5}}, r"in \(0, 1\]", id="ratio_above_1"),
        pytest.param({"read": {"min_goodput_ratio": 0}}, r"in \(0, 1\]", id="zero_ratio"),
    ],
)
def test_invalid_overload_steps(overload, match):
    """An invalid overload configuration fails the config check with a message that names the problem."""
    config = SCTConfiguration()
    config.update({"perf_overload_steps": overload})
    with pytest.raises(ValueError, match=match):
        config.verify_configuration()
