"""`nemesis.runners` entries: validated by the config model of the runner class they name.

Uses the test-only ``TestRunnerBase`` hierarchy, not the real runners.
"""

import pytest
from pydantic import ValidationError

from sdcm.nemesis.registry import NemesisRegistry
from sdcm.sct_config.sections.nemesis import NemesisConfig
from unit_tests.unit.nemesis import (
    PlainTestRunner,
    TestBaseClass,
    TestRunnerBase,
    WeightedTestRunner,
    WeightedTestRunnerConfig,
)


class TestNemesisConfig(NemesisConfig):
    """`nemesis` section whose runners and disruptions come from the test-only hierarchies."""

    __test__ = False

    @classmethod
    def runner_classes(cls) -> list[type]:
        """Runner classes of the ``TestRunnerBase`` hierarchy."""
        return NemesisRegistry(base_class=TestRunnerBase, flag_class=TestBaseClass).get_subclasses()

    @classmethod
    def disruption_names(cls) -> frozenset[str]:
        """Nemesis class names of the ``TestBaseClass`` hierarchy."""
        registry = NemesisRegistry(base_class=TestBaseClass, flag_class=TestBaseClass)
        return frozenset(disruption.__name__ for disruption in registry.get_subclasses())


def test_runner_entry_is_validated_by_its_class_config_model():
    """Each runner entry is validated by the config model of its runner class."""
    config = TestNemesisConfig.model_validate(
        {
            "runners": [
                {"PlainTestRunner": {"selector": "flag_a"}},
                {"WeightedTestRunner": {"weights": {"CustomNemesisA": 2}}},
                {"PlainTestRunner": None},
            ]
        }
    )

    assert [runner.runner_class for runner in config.runners] == [PlainTestRunner, WeightedTestRunner, PlainTestRunner]
    assert isinstance(config.runners[1], WeightedTestRunnerConfig)
    assert config.runners[1].weights == {"CustomNemesisA": 2.0}
    assert config.runners[1].default_weight == 1


@pytest.mark.parametrize(
    "entry,error_location,error_message",
    [
        pytest.param(
            {"WeightedTestRunner": {}}, "runners.0.WeightedTestRunner.weights", "Field required", id="missing"
        ),
        pytest.param(
            {"PlainTestRunner": {"weights": {"CustomNemesisA": 2}}},
            "runners.0.PlainTestRunner.weights",
            "Extra inputs are not permitted",
            id="option_of_another_runner",
        ),
        pytest.param(
            {"WeightedTestRunner": {"weights": {"CustomNemesisA": -1}}},
            "runners.0.WeightedTestRunner.weights.CustomNemesisA",
            "greater than or equal to 0",
            id="out_of_range",
        ),
        pytest.param({"NoSuchRunner": {}}, "runners.0", "does not match any of the expected tags", id="unknown_class"),
        pytest.param(
            {"WeightedTestRunner": {"weights": {"NoSuchNemesis": 1}}},
            "",
            "runners.0.WeightedTestRunner: `weights` names unknown nemesis classes: ['NoSuchNemesis']",
            id="unknown_disruption",
        ),
        pytest.param(
            {"PlainTestRunner": {}, "WeightedTestRunner": {}},
            "runners.0",
            "exactly one key",
            id="several_classes_in_entry",
        ),
    ],
)
def test_runner_entry_is_rejected_by_its_class_config_model(entry, error_location, error_message):
    """An invalid runner entry fails with the location and message of its error."""
    with pytest.raises(ValidationError) as error:
        TestNemesisConfig.model_validate({"runners": [entry]})

    (details,) = error.value.errors()
    assert ".".join(str(part) for part in details["loc"]) == error_location
    assert error_message in details["msg"]


def test_resolve_runners_fills_unset_options_from_defaults():
    """resolve_runners fills each runner's unset options from the section defaults."""
    config = TestNemesisConfig.model_validate(
        {
            "interval": 7,
            "multiply_factor": 2,
            "seed": 10,
            "runners": [
                {"PlainTestRunner": {"interval": 15, "seed": 3}},
                {"WeightedTestRunner": {"weights": {"CustomNemesisA": 1}}},
            ],
        }
    )

    own_options, defaults = config.resolve_runners()

    assert (own_options.runner_class, own_options.config.interval, own_options.config.seed) == (PlainTestRunner, 15, 3)
    assert (defaults.runner_class, defaults.config.interval, defaults.config.multiply_factor) == (
        WeightedTestRunner,
        7,
        2,
    )
    assert defaults.config.seed == 10
    assert config.runners[1].interval is None, "resolving must not change the stored runners"


def test_runners_without_own_seed_take_the_default_seed():
    """Runners without their own seed take the section's seed."""
    config = TestNemesisConfig.model_validate(
        {"seed": 10, "runners": [{"PlainTestRunner": {}}, {"PlainTestRunner": {"seed": 3}}, {"PlainTestRunner": {}}]}
    )

    assert [thread.config.seed for thread in config.resolve_runners()] == [10, 3, 10]


def test_default_seed_of_zero_is_kept():
    """A section seed of 0 is a valid seed, given to runners without their own."""
    config = TestNemesisConfig.model_validate({"seed": 0, "runners": [{"PlainTestRunner": {}}]})

    assert config.resolve_runners()[0].config.seed == 0


def test_section_rejects_unknown_option_and_invalid_assignment():
    """The section rejects an unknown option and an assignment of the wrong type."""
    with pytest.raises(ValidationError, match="intervl"):
        TestNemesisConfig.model_validate({"intervl": 5})

    config = TestNemesisConfig.model_validate({"interval": 5})
    with pytest.raises(ValidationError, match="interval"):
        config.interval = "often"
