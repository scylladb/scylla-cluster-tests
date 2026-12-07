"""Tests for the duration-based `instance_provision` policy (SCT-850).

The policy must never override an explicit choice: performance jobs pin `on_demand` because spot noise and
reclamation invalidate latency numbers, and silently flipping them to spot would corrupt results rather than
just cost money. Both provenance channels (user config file and SCT_* env var, which the CLI also writes to)
are therefore tested against a real config load.
"""

import logging

import pytest

from sdcm.sct_config import SCTConfiguration


def _make_config(explicit: set[str] | None = None, **values):
    """Build a bare SCTConfiguration without running the full __init__ merge.

    `__init__` loads YAML defaults, resolves AMIs and talks to AWS; the policy under test only reads a handful
    of already-merged values, so it is exercised directly.
    """
    config = SCTConfiguration.model_construct()
    defaults = {
        "cluster_backend": "aws",
        "instance_provision": "spot",
        "test_duration": 240,
        "spot_max_test_duration": 720,
    }
    for key, value in {**defaults, **values}.items():
        setattr(config, key, value)
    config._explicitly_set_params = explicit or set()
    return config


@pytest.mark.parametrize(
    "duration, expected",
    [
        (60, "spot"),
        (719, "spot"),
        (720, "spot"),  # threshold is inclusive
        (721, "on_demand"),
        (7200, "on_demand"),
    ],
)
def test_duration_selects_provision_type(duration, expected):
    """Runs up to spot_max_test_duration (inclusive) get spot instances; longer runs get on_demand."""
    config = _make_config(test_duration=duration)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == expected


def test_explicit_on_demand_is_never_overridden():
    """A short perf job pinning on_demand must stay on_demand, or its latency numbers become meaningless."""
    config = _make_config(explicit={"instance_provision"}, instance_provision="on_demand", test_duration=90)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "on_demand"


def test_explicit_spot_is_never_overridden_for_long_tests():
    """An explicitly set spot stays spot even for a run longer than the threshold."""
    config = _make_config(explicit={"instance_provision"}, instance_provision="spot", test_duration=7200)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "spot"


def test_spot_fleet_is_not_flattened_to_spot():
    """spot_fleet is a spot variant; a short test must not lose the fleet request shape."""
    config = _make_config(instance_provision="spot_fleet", test_duration=120)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "spot_fleet"


def test_spot_fleet_still_moves_to_on_demand_for_long_tests():
    """A spot_fleet run longer than the threshold switches to on_demand."""
    config = _make_config(instance_provision="spot_fleet", test_duration=7200)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "on_demand"


@pytest.mark.parametrize("backend", ["docker", "k8s-eks", "oci", "xcloud"])
def test_policy_skipped_for_unsupported_backends(backend):
    """OCI DenseIO shapes cannot be spot at all, and docker/k8s have no spot concept here."""
    config = _make_config(cluster_backend=backend, instance_provision="on_demand", test_duration=60)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "on_demand"


@pytest.mark.parametrize(
    "provision",
    [pytest.param("spot", id="spot"), pytest.param("spot_fleet", id="spot_fleet")],
)
def test_kept_default_is_not_logged_as_the_run_decision(provision, caplog):
    """SCT-1770: steps that don't export SCT_INSTANCE_PROVISION (Argus run, SCT runner) keep the defaults/ value.

    An INFO "keeping instance_provision='spot'" there made an on_demand perf job look like a spot run, so the
    kept default is logged only at DEBUG and says it comes from defaults/.
    """
    config = _make_config(instance_provision=provision, test_duration=90)
    with caplog.at_level(logging.DEBUG):
        config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == provision
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (
            logging.DEBUG,
            f"Duration-based provision policy: keeping instance_provision='{provision}' from defaults/, not set by "
            "the test or job (test_duration=90 min, threshold=720 min)",
        )
    ]


@pytest.mark.parametrize(
    "explicit, provision, source",
    [
        pytest.param(None, "spot", " from defaults/, not set by the test or job,", id="default"),
        pytest.param({"instance_provision"}, "auto", "", id="auto"),
    ],
)
def test_switch_log_says_where_the_value_came_from(explicit, provision, source, caplog):
    """SCT-1770: a switch away from a defaults/ value must not read as overriding the job's choice."""
    config = _make_config(explicit=explicit, instance_provision=provision, test_duration=7200)
    with caplog.at_level(logging.DEBUG):
        config._apply_duration_based_provision_policy()
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (
            logging.INFO,
            f"Duration-based provision policy: instance_provision '{provision}'{source} -> 'on_demand' "
            "(effective duration=7200 min > threshold=720 min). Set instance_provision explicitly to override.",
        )
    ]


def test_policy_disabled_when_threshold_is_zero():
    """A spot_max_test_duration of 0 turns the policy off and keeps the configured provision type."""
    config = _make_config(spot_max_test_duration=0, instance_provision="spot", test_duration=99999)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "spot"


def test_policy_noop_without_test_duration():
    """`test_duration` is typed `int`, so 0 is the only falsy value it can hold."""
    config = _make_config(test_duration=0, instance_provision="spot")
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "spot"


def test_custom_threshold_is_respected():
    """A custom spot_max_test_duration sets where runs switch to on_demand."""
    config = _make_config(spot_max_test_duration=120, test_duration=180)
    config._apply_duration_based_provision_policy()
    assert config.get("instance_provision") == "on_demand"


def test_is_explicitly_set_reads_captured_provenance():
    """is_explicitly_set() reports True exactly for params recorded as explicitly set."""
    config = _make_config(explicit={"instance_provision", "region_name"})
    assert config.is_explicitly_set("instance_provision") is True
    assert config.is_explicitly_set("region_name") is True
    assert config.is_explicitly_set("availability_zone") is False


def test_is_explicitly_set_defaults_to_false_when_unset():
    """Configs built without going through __init__ must not crash the policy."""
    config = SCTConfiguration.model_construct()
    assert config.is_explicitly_set("instance_provision") is False


class TestProvenanceCapture:
    """Provenance must be captured from real config loading, not inferred from merged values.

    This is the risky half of the policy: if a value inherited from `defaults/` were mistaken for an explicit
    one (or the reverse), jobs would silently get the wrong provision type.
    """

    @staticmethod
    def _load(monkeypatch, **env):
        monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
        monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
        # a placement file left by an earlier run must not rewrite region/AZ under the test
        monkeypatch.setenv("SCT_IGNORE_RESOLVED_PLACEMENT", "1")
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        return SCTConfiguration()

    def test_defaults_are_not_explicit(self, monkeypatch):
        """`instance_provision: spot` comes from defaults/aws_config.yaml, so the policy may override it."""
        config = self._load(monkeypatch)
        assert config.is_explicitly_set("instance_provision") is False

    def test_env_var_marks_param_explicit(self, monkeypatch):
        """A param set through an SCT_* env var is recorded as explicit and takes that value."""
        config = self._load(monkeypatch, SCT_INSTANCE_PROVISION="on_demand")
        assert config.is_explicitly_set("instance_provision") is True
        assert config.get("instance_provision") == "on_demand"

    def test_user_config_file_marks_param_explicit(self, monkeypatch):
        """A test case listing instance_provision is an explicit choice; minimal_test_case.yaml does not."""
        config = self._load(monkeypatch, SCT_CONFIG_FILES="test-cases/artifacts/ami.yaml")
        assert config.is_explicitly_set("instance_provision") is True
        # sanity: a param the file really does set, and one it does not
        assert config.is_explicitly_set("n_db_nodes") is True
        assert config.is_explicitly_set("fallback_to_next_region") is False

    def test_short_test_gets_spot_from_policy(self, monkeypatch):
        """A short test loaded from config files ends up on spot."""
        config = self._load(monkeypatch)
        assert config.get("test_duration") <= config.get("spot_max_test_duration")
        assert config.get("instance_provision") == "spot"

    def test_long_test_gets_on_demand_from_policy(self, monkeypatch):
        """A test with a 7200-minute duration loaded from config files ends up on on_demand."""
        config = self._load(monkeypatch, SCT_TEST_DURATION="7200")
        assert config.get("instance_provision") == "on_demand"

    def test_explicit_pin_survives_full_config_load(self, monkeypatch):
        """End-to-end guard for the perf-job case: long test, explicitly pinned spot, must stay spot."""
        config = self._load(monkeypatch, SCT_TEST_DURATION="7200", SCT_INSTANCE_PROVISION="spot")
        assert config.get("instance_provision") == "spot"


class TestEffectiveDuration:
    """`stress_duration`, not `test_duration`, drives real runtime when set (see tester._init_test_duration)."""

    def test_uses_test_duration_when_no_stress_duration(self):
        """Without stress_duration, the effective duration is test_duration."""
        config = _make_config(test_duration=240, stress_duration=0, prepare_stress_duration=300)
        assert config.effective_test_duration() == 240

    def test_stress_duration_dominates(self):
        """With stress_duration set, the effective duration is prepare + stress + 60 minutes of overhead."""
        config = _make_config(test_duration=5, stress_duration=2880, prepare_stress_duration=300)
        assert config.effective_test_duration() == 300 + 2880 + 60

    def test_long_stress_run_is_not_classified_as_spot(self):
        """The bug this guards: test_duration=5 with stress_duration=2880 is a ~54h run that read as 'spot'."""
        config = _make_config(test_duration=5, stress_duration=2880, prepare_stress_duration=300)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"


class TestAutoProvisionType:
    """'auto' is the opt-in that makes the policy reachable under Jenkins.

    Every pipeline defaults the `provision_type` job param to a concrete value, and runSctTest.groovy exports
    SCT_INSTANCE_PROVISION whenever it is non-empty - so without 'auto' the value is always "explicitly set"
    in CI and the policy would never fire there.
    """

    def test_auto_resolves_to_spot_for_short_test(self):
        """'auto' resolves to spot for a test shorter than the threshold."""
        config = _make_config(explicit={"instance_provision"}, instance_provision="auto", test_duration=90)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "spot"

    def test_auto_resolves_to_on_demand_for_long_test(self):
        """'auto' resolves to on_demand for a test longer than the threshold."""
        config = _make_config(explicit={"instance_provision"}, instance_provision="auto", test_duration=7200)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"

    def test_auto_wins_over_explicitness(self):
        """'auto' arriving via SCT_INSTANCE_PROVISION is explicit, but explicitly means 'you decide'."""
        config = _make_config(explicit={"instance_provision"}, instance_provision="auto", test_duration=60)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") != "auto"

    @pytest.mark.parametrize("backend", ["oci", "docker", "k8s-eks"])
    def test_auto_resolves_on_backends_without_spot(self, backend):
        """'auto' must never survive to the step-11 validation, which rejects it."""
        config = _make_config(
            explicit={"instance_provision"}, instance_provision="auto", cluster_backend=backend, test_duration=60
        )
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"

    def test_auto_without_a_duration_falls_back_to_on_demand(self):
        """An unknown duration is not evidence of a short test, and the two wrong guesses are not equal:
        guessing spot can lose a multi-day run to a reclamation, guessing on_demand only costs money.
        """
        config = _make_config(explicit={"instance_provision"}, instance_provision="auto", test_duration=0)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"

    def test_auto_without_a_threshold_falls_back_to_on_demand(self):
        """'auto' resolves to on_demand when the threshold is 0."""
        config = _make_config(
            explicit={"instance_provision"}, instance_provision="auto", spot_max_test_duration=0, test_duration=60
        )
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"

    def test_missing_duration_says_what_to_fix(self, caplog):
        """The warning is the only thing pointing at the test case that needs a duration, so it must name it."""
        config = _make_config(explicit={"instance_provision"}, instance_provision="auto", test_duration=0)
        with caplog.at_level(logging.WARNING):
            config._apply_duration_based_provision_policy()
        assert "test_duration" in caplog.text

    def test_non_auto_without_a_duration_is_left_alone(self):
        """Only 'auto' asks to be decided; an inherited default with no duration keeps whatever it had."""
        config = _make_config(instance_provision="spot", test_duration=0)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "spot"


class TestNegativeDurationNormalization:
    """`abs()` mirrors step 13 of SCTConfiguration.__init__, which normalizes durations AFTER the policy runs.

    Reading the raw value would decide on a duration the run never has: stress=-421 + prepare=300 reads as
    -61 (spot) but the run is actually 781 min, which must be on_demand.
    """

    def test_negative_stress_duration_uses_magnitude(self):
        """A negative stress_duration counts by its absolute value in the effective duration."""
        config = _make_config(test_duration=5, stress_duration=-421, prepare_stress_duration=300)
        assert config.effective_test_duration() == 781

    def test_negative_stress_duration_selects_on_demand(self):
        """A negative stress_duration counted by magnitude pushes a long run to on_demand."""
        config = _make_config(test_duration=5, stress_duration=-421, prepare_stress_duration=300)
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"

    def test_negative_prepare_duration_uses_magnitude(self):
        """A negative prepare_stress_duration counts by its absolute value in the effective duration."""
        config = _make_config(test_duration=5, stress_duration=421, prepare_stress_duration=-300)
        assert config.effective_test_duration() == 781

    def test_negative_test_duration_uses_magnitude(self):
        """A negative test_duration counts by its absolute value and selects on_demand for a long run."""
        config = _make_config(test_duration=-900, stress_duration=0)
        assert config.effective_test_duration() == 900
        config._apply_duration_based_provision_policy()
        assert config.get("instance_provision") == "on_demand"
