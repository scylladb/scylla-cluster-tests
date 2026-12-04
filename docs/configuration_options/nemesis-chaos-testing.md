# Nemesis (chaos testing)

[← All configuration options](../configuration_options.md)

Which disruptions run, how often, and how targets are selected.

**12 options.**


<a id="nemesis_add_node_cnt"></a>

## **nemesis_add_node_cnt** / SCT_NEMESIS_ADD_NODE_CNT

Add/remove nodes during GrowShrinkCluster nemesis

**default:** 3

**type:** int


<a id="nemesis_class_name"></a>

## **nemesis_class_name** / SCT_NEMESIS_CLASS_NAME

Nemesis class to use (possible types in sdcm.nemesis).<br>Supported syntax:<br>- [`nemesis_class_name`](#nemesis_class_name): "NemesisName"<br>Run one nemesis in a single thread.<br>- [`nemesis_class_name`](#nemesis_class_name): ["NemesisA", "NemesisB"]<br>Run NemesisA and NemesisB each in their own thread.<br>- [`nemesis_class_name`](#nemesis_class_name): ["SisyphusMonkey", "SisyphusMonkey"]<br>Run two SisyphusMonkey threads in parallel.<br>Note: the former 'Class:N' count syntax (e.g. "ChaosMonkey:2") and<br>space-separated strings (e.g. "DisruptiveMonkey NonDisruptiveMonkey") are no<br>longer supported. Use an explicit YAML list instead.

**default:** NoOpMonkey

**type:** str | list[str] → list[str] (appendable)


<a id="nemesis_double_load_during_grow_shrink_duration"></a>

## **nemesis_double_load_during_grow_shrink_duration** / SCT_NEMESIS_DOUBLE_LOAD_DURING_GROW_SHRINK_DURATION

After growing (and before shrink) in GrowShrinkCluster nemesis it will double the load for provided duration.

**default:** 0

**type:** int


<a id="nemesis_during_prepare"></a>

## **nemesis_during_prepare** / SCT_NEMESIS_DURING_PREPARE

Run nemesis during prepare stage of the test

**default:** True

**type:** bool


<a id="nemesis_filter_seeds"></a>

## **nemesis_filter_seeds** / SCT_NEMESIS_FILTER_SEEDS

If true runs the nemesis only on non seed nodes

**default:** False

**type:** bool


<a id="nemesis_grow_shrink_instance_type"></a>

## **nemesis_grow_shrink_instance_type** / SCT_NEMESIS_GROW_SHRINK_INSTANCE_TYPE

Instance type to use for adding/removing nodes during GrowShrinkCluster nemesis

**default:** N/A

**type:** str (appendable)


<a id="nemesis_interval"></a>

## **nemesis_interval** / SCT_NEMESIS_INTERVAL

Nemesis sleep interval to use if None provided specifically in the test

**default:** 5

**type:** int


<a id="nemesis_multiply_factor"></a>

## **nemesis_multiply_factor** / SCT_NEMESIS_MULTIPLY_FACTOR

Multiply the list of nemesis to execute by the specified factor

**default:** 2

**type:** int


<a id="nemesis_seed"></a>

## **nemesis_seed** / SCT_NEMESIS_SEED

Seed for the per-runner random generator (NemesisRunner.random) that drives the<br>disruption order, target node choice and every other random decision a nemesis makes, so a run<br>can be replayed. A single value is broadcast to all nemesis threads, a list maps one seed per<br>entry of [`nemesis_class_name`](#nemesis_class_name). 0 is a valid seed. Unset: SCT picks one per thread in setUp and<br>writes the list back, so the run configuration in Argus always shows the seeds used.

**default:** N/A

**type:** int | list[int] → list[int]


<a id="nemesis_selector"></a>

## **nemesis_selector** / SCT_NEMESIS_SELECTOR

[`nemesis_selector`](#nemesis_selector) gets a list of "nemesis properties" and filters IN all the nemesis that has<br>ALL the properties in that list which are set to true (the intersection of all properties).<br>(In other words filters out all nemesis that doesn't ONE of these properties set to true)<br>IMPORTANT: An unknown property name evaluates to False, so NO nemesis is selected and the run fails.<br>For FixedOrderMonkey, it is instead a comma-separated ordered list of nemesis class names<br>(e.g. "DecommissionMonkey, RepairMonkey"), executed in that order and repeated once exhausted.

**default:** N/A

**type:** str | list[str] → list[str] (appendable)


<a id="nemesis_sequence_sleep_between_ops"></a>

## **nemesis_sequence_sleep_between_ops** / SCT_NEMESIS_SEQUENCE_SLEEP_BETWEEN_OPS

Sleep interval between nemesis operations for use in unique_sequence nemesis kind of tests

**default:** N/A

**type:** int


<a id="sla"></a>

## **sla** / SCT_SLA

run SLA nemeses if the test is SLA only

**default:** N/A

**type:** bool
