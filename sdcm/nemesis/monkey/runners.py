"""
NemesisRunner override, also known as Complex Nemesis
Runners are the entries of the `nemesis.runners` config option;
each runner's `config_model` validates its entry.
"""

import time
from typing import Callable, List, Set, Tuple

from pydantic import Field, NonNegativeFloat

from sdcm.mgmt.common import ObjectStorageUploadMode
from sdcm.nemesis import NemesisRunner
from sdcm.nemesis.monkey.manager import manager_backup
from sdcm.sct_config.sections.nemesis_runner import NemesisRunnerConfig, RunnerConfig


class SisyphusMonkey(NemesisRunner):
    """Run a shuffled list of disruptions chosen by the runner's `selector`."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_selector(self.config.selector)
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class FixedOrderMonkeyConfig(RunnerConfig):
    """Options of `FixedOrderMonkey`; it neither selects nor shuffles, so it takes no `selector` or `multiply_factor`."""

    order: list[str] = Field(
        min_length=1, description="Nemesis class names to run in this order, e.g. [DecommissionMonkey, RepairMonkey]"
    )

    def check_disruptions(self, disruption_names: frozenset[str]) -> None:
        """Fail when `order` names a class that is not a registered nemesis."""
        if unknown := sorted(set(self.order) - disruption_names):
            raise ValueError(f"`order` names unknown nemesis classes: {unknown}")


class FixedOrderMonkey(NemesisRunner):
    """Runs nemesis in the exact order given by `order`, repeating it.

    The `order` of a FixedOrderMonkey entry in `nemesis.runners` is an ordered list of
    nemesis class names, e.g. [DecommissionMonkey, RepairMonkey, DecommissionMonkey]. A name may
    repeat to run that nemesis more than once per cycle.

    The names are checked against the registered nemesis classes when the config loads (see
    ``FixedOrderMonkeyConfig.check_disruptions``). Each name is instantiated once; repeated names share
    that instance. The resulting list is cycled in order, and precheck_nemesis() (called from
    run()) prunes entries the current backend cannot run and reports them as SKIPPED.
    """

    config_model = FixedOrderMonkeyConfig

    def __init__(self, tester_obj, termination_event, config: FixedOrderMonkeyConfig):
        super().__init__(tester_obj, termination_event, config=config)
        self.disruptions_list = self.resolve_fixed_order(self.config.order)
        self.log.info(
            "FixedOrderMonkey resolved order: %s", [nemesis.__class__.__name__ for nemesis in self.disruptions_list]
        )

    def resolve_fixed_order(self, names: List[str]) -> List:
        """Map the nemesis class names to shared instances, in the given order."""
        classes_by_name = {cls.__name__: cls for cls in self.nemesis_registry.get_subclasses()}
        instances_by_name = {}
        resolved = []
        for name in names:
            if name not in instances_by_name:
                instances_by_name[name] = classes_by_name[name](runner=self)
            resolved.append(instances_by_name[name])
        return resolved


class NoOpMonkey(NemesisRunner):
    """Runner that sleeps instead of disrupting."""

    kubernetes = True

    def call_next_nemesis(self):
        """Sleep for five minutes."""
        time.sleep(300)


class ScyllaCloudLimitedChaosMonkey(NemesisRunner):
    """Run a shuffled set of disruptions that need no cloud provider API access."""

    # Limit the nemesis scope to only one relevant to scylla cloud, where we defined we don't have AWS api access:

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            [
                "NodeToolCleanupMonkey",
                "DrainerMonkey",
                "RefreshMonkey",
                "StopStartMonkey",
                "MajorCompactionMonkey",
                "EnospcMonkey",
                "StopWaitStartMonkey",
                "SoftRebootNodeMonkey",
                "TruncateMonkey",
            ]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class DisruptKubernetesNodeThenReplaceScyllaNode(NemesisRunner):
    """Alternate Kubernetes node disruption followed by replacing the Scylla node."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            [
                "DrainKubernetesNodeThenReplaceScyllaNode",
                "TerminateKubernetesHostThenReplaceScyllaNode",
            ]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class DisruptKubernetesNodeThenDecommissionAndAddScyllaNode(NemesisRunner):
    """Alternate Kubernetes node disruption followed by decommissioning and re-adding a Scylla node."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            [
                "DrainKubernetesNodeThenDecommissionAndAddScyllaNode",
                "TerminateKubernetesHostThenDecommissionAndAddScyllaNode",
            ]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class K8sSetMonkey(NemesisRunner):
    """Run the Kubernetes host disruption nemesis with Scylla node replace or decommission follow-ups."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            [
                "DrainKubernetesNodeThenReplaceScyllaNode",
                "TerminateKubernetesHostThenReplaceScyllaNode",
                "DrainKubernetesNodeThenDecommissionAndAddScyllaNode",
                "TerminateKubernetesHostThenDecommissionAndAddScyllaNode",
            ]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class ScyllaOperatorBasicOperationsMonkey(NemesisRunner):
    """Selected number of nemesis that is focused on scylla-operator functionality"""

    disruptive = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            [
                "OperatorNodetoolFlushAndReshard",
                "ClusterRollingRestartRandomOrder",
                "GrowShrinkClusterNemesis",
                "AddRemoveRackNemesis",
                "StopStartMonkey",
                "DrainKubernetesNodeThenReplaceScyllaNode",
                "TerminateKubernetesHostThenReplaceScyllaNode",
                "DrainKubernetesNodeThenDecommissionAndAddScyllaNode",
                "TerminateKubernetesHostThenDecommissionAndAddScyllaNode",
                "OperatorNodeReplace",
                "MgmtCorruptThenRepair",
                "MgmtRepair",
                "MgmtBackupSpecificKeyspaces",
                "MgmtBackup",
            ]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class ManagerRcloneBackup(NemesisRunner):
    """Run a Manager backup using rclone object storage uploads."""

    manager_operation = True
    disruptive = False
    supports_high_disk_utilization = False

    def call_next_nemesis(self):
        """Run a Manager rclone backup."""
        manager_backup(self, object_storage_upload_mode=ObjectStorageUploadMode.RCLONE, label="rclone_backup")


class ManagerNativeBackup(NemesisRunner):
    """Run a Manager backup using native object storage uploads."""

    manager_operation = True
    disruptive = False
    supports_high_disk_utilization = False

    def call_next_nemesis(self):
        """Run a Manager native backup."""
        manager_backup(self, object_storage_upload_mode=ObjectStorageUploadMode.NATIVE, label="native_backup")


class EnableDisableTableEncryptionAwsKmsProviderMonkey(NemesisRunner):
    """Run a shuffled choice of the AWS KMS table encryption nemesis with and without key rotation."""

    disruptive = True
    kubernetes = False  # Enable it when EKS SCT code starts supporting the KMS service

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            [
                "EnableDisableTableEncryptionAwsKmsProviderWithoutRotationMonkey",
                "EnableDisableTableEncryptionAwsKmsProviderWithRotationMonkey",
            ]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)


class CategoricalMonkeyConfig(NemesisRunnerConfig):
    """Options of `CategoricalMonkey`: the weight of each disruption, on top of the common runner options."""

    dist: dict[str, NonNegativeFloat] = Field(description="Weight of each disruption, keyed by nemesis class name")
    default_weight: NonNegativeFloat = Field(default=1, description="Weight of disruptions not listed in `dist`")

    def check_disruptions(self, disruption_names: frozenset[str]) -> None:
        """Fail when `dist` names a class that is not a registered nemesis."""
        if unknown := sorted(set(self.dist) - disruption_names):
            raise ValueError(f"`dist` names unknown nemesis classes: {unknown}")


class CategoricalMonkey(NemesisRunner):
    """Randomly picks disruptions to execute using the given categorical distribution.

    Each disruption is assigned a weight. The probability that a disruption D with weight W
    will be executed is W / T, where T is the sum of weights of all disruptions.

    The distribution is the `dist` dictionary of the monkey's config (its `nemesis.runners` entry).
    Keys in the dictionary are nemesis class names, e.g. `HardRebootNodeMonkey`; the value for
    each key is the weight of that disruption.

    The config's `default_weight` is assigned to each disruption that is not listed.
    In particular if the default weight is 0 then the unlisted disruptions won't be executed.
    """

    config_model = CategoricalMonkeyConfig

    def get_disruption_distribution(self, dist: dict, default_weight: float) -> Tuple[List[Callable], List[float]]:
        """Build the weighted population of disruptions from the `dist` weights.

        Args:
            dist: Disruption class names mapped to weights.
            default_weight: Weight of every disruption not listed in `dist`.

        Returns:
            Disruptions and their weights.
        """

        def is_nonnegative_number(val):
            try:
                val = float(val)
            except ValueError:
                return False
            else:
                return val >= 0

        all_methods = {
            method.__class__.__name__: method for method in self.build_disruptions_by_selector(self.config.selector)
        }

        population: List[Callable] = []
        weights: List[float] = []
        listed_methods: Set[str] = set()

        for _name, _weight in dist.items():
            name = str(_name)
            if _name not in all_methods.keys():
                raise ValueError(f"'{name}' is not a valid disruption. All methods: {all_methods.keys()}")

            if not is_nonnegative_number(_weight):
                raise ValueError(
                    "Each disruption weight must be a non-negative number. '{weight}' is not a valid weight."
                )

            weight = float(_weight)
            if weight > 0:
                population.append(all_methods[_name])
                weights.append(weight)
            listed_methods.add(_name)

        if default_weight > 0:
            for method_name, method in all_methods.items():
                if method_name not in listed_methods:
                    population.append(method)
                    weights.append(default_weight)

        if not population:
            raise ValueError("There must be at least one disruption with a positive weight.")

        return population, weights

    def __init__(self, tester_obj, termination_event, config: CategoricalMonkeyConfig):
        super().__init__(tester_obj, termination_event, config=config)
        population, weights = self.get_disruption_distribution(self.config.dist, self.config.default_weight)
        self._weight_by_nemesis = dict(zip(population, weights))
        self.disruptions_list = population
        self.disruption_distribution = (population, weights)

    def precheck_nemesis(self) -> list[tuple[str, str]]:
        """Prune infeasible members from disruption_distribution too, via disruptions_list.

        CategoricalMonkey keeps its executable candidates in disruption_distribution rather
        than disruptions_list, so the base precheck alone would leave infeasible weighted
        candidates selectable by select_next_nemesis(). Mirroring the population into
        disruptions_list lets the base pruning run once, then this resyncs the weights to
        match the survivors.
        """
        excluded = super().precheck_nemesis()
        self.disruption_distribution = (
            list(self.disruptions_list),
            [self._weight_by_nemesis[nemesis] for nemesis in self.disruptions_list],
        )
        return excluded

    def select_next_nemesis(self):
        """Pick a random disruption according to the configured weights."""
        population, weights = self.disruption_distribution
        assert len(population) == len(weights) and population

        return self.random.choices(population, weights=weights)[0]

    def call_next_nemesis(self):
        """Override parent method to change how nemesis are executed"""
        self.execute_nemesis(self.select_next_nemesis())


class MdcChaosMonkey(NemesisRunner):
    """Run a shuffled set of corrupt, repair and decommission disruptions for multi-DC clusters."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.disruptions_list = self.build_disruptions_by_name(
            ["CorruptThenRepairMonkey", "NoCorruptRepairMonkey", "DecommissionMonkey"]
        )
        self.disruptions_list = self.shuffle_list_of_disruptions(self.disruptions_list)
