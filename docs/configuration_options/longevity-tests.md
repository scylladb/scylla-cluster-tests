# Longevity tests

[← All configuration options](../configuration_options.md)

Options specific to long-running longevity test scenarios.

**14 options.**


<a id="cluster_target_size"></a>

## **cluster_target_size** / SCT_CLUSTER_TARGET_SIZE

Used for scale test: max size of the cluster

**default:** N/A

**type:** int | list[int] → list[int]


<a id="grow_cluster_during_stress"></a>

## **grow_cluster_during_stress** / SCT_GROW_CLUSTER_DURING_STRESS

Used with [`cluster_target_size`](#cluster_target_size) in longevity_test.test_custom_time. When true, the [`stress_cmd`](stress-commands-and-load-generation.md#stress_cmd)<br>load and the nemesis are started first and the cluster is grown to [`cluster_target_size`](#cluster_target_size) while<br>they run. If [`stress_cmd`](stress-commands-and-load-generation.md#stress_cmd) ends before the cluster reaches its target size, it is run again,<br>unless it failed. It is run once more after the cluster reached its target size, so the<br>full-size cluster gets a full round of the load and the nemesis.<br>When false, the cluster is grown before [`stress_cmd`](stress-commands-and-load-generation.md#stress_cmd) and the nemesis start.

**default:** False

**type:** bool


<a id="minimum_nemesis_to_execute"></a>

## **minimum_nemesis_to_execute** / SCT_MINIMUM_NEMESIS_TO_EXECUTE

Used in longevity_test.test_custom_time. When [`stress_cmd`](stress-commands-and-load-generation.md#stress_cmd) ends and fewer nemeses than this number<br>were executed, [`stress_cmd`](stress-commands-and-load-generation.md#stress_cmd) is run again, one full round after another, until the number is reached.<br>A nemesis counts once it ran to its end, whether it succeeded or failed. A skipped nemesis does<br>not count. The count is checked only between the rounds. With [`grow_cluster_during_stress`](#grow_cluster_during_stress), it is<br>checked from the end of the round that runs on the full-size cluster.<br>The rounds stop before the number is reached when a round failed. They also stop, with a warning<br>event, when no nemesis thread is running or when one more round could outlast [`test_duration`](general-and-provisioning.md#test_duration): a<br>round is expected to take as long as the last one did, and up to 5 minutes more. For this check<br>[`test_duration`](general-and-provisioning.md#test_duration) is counted from the start of the cluster setup, as the Jenkins stage that runs the<br>test counts it, and not from the end of the setup as the timeout of the test does.<br>An integer, 0 or more. 0 means no minimum: [`stress_cmd`](stress-commands-and-load-generation.md#stress_cmd) is not run again for the nemesis.<br>Example: [`minimum_nemesis_to_execute`](#minimum_nemesis_to_execute): 5

**default:** 0

**type:** int


<a id="compaction_strategy"></a>

## **compaction_strategy** / SCT_COMPACTION_STRATEGY

Compaction strategy to use for pre-created schema

**default:** IncrementalCompactionStrategy

**type:** str (appendable)


<a id="data_validation"></a>

## **data_validation** / SCT_DATA_VALIDATION

Specify the type of data validation to perform

**default:** N/A

**type:** str (appendable)


<a id="post_prepare_cql_cmds"></a>

## **post_prepare_cql_cmds** / SCT_POST_PREPARE_CQL_CMDS

CQL Commands to run after prepare stage finished (relevant only to longevity_test.py)

**default:** N/A

**type:** str | list[str] → list[str] (appendable)


<a id="pre_create_keyspace"></a>

## **pre_create_keyspace** / SCT_PRE_CREATE_KEYSPACE

Command to create keyspace to be pre-created before running workload

**default:** N/A

**type:** str | list[str] → list[str] (appendable)


<a id="pre_create_schema"></a>

## **pre_create_schema** / SCT_PRE_CREATE_SCHEMA

Enable or disable pre-creation of schema before running workload

**default:** False

**type:** bool


<a id="run_commit_log_check_thread"></a>

## **run_commit_log_check_thread** / SCT_RUN_COMMIT_LOG_CHECK_THREAD

Flag to run a thread that checks commit logs

**default:** True

**type:** bool

**backend overrides:**
- `False`: xcloud


<a id="run_fullscan"></a>

## **run_fullscan** / SCT_RUN_FULLSCAN

Enable or disable running full scans during tests

**default:** []

**type:** list


<a id="run_tombstone_gc_verification"></a>

## **run_tombstone_gc_verification** / SCT_RUN_TOMBSTONE_GC_VERIFICATION

Enable or disable tombstone garbage collection verification during tests

**default:** N/A

**type:** str (appendable)


<a id="space_node_threshold"></a>

## **space_node_threshold** / SCT_SPACE_NODE_THRESHOLD

Space node threshold before starting nemesis (bytes)<br>The default value is 6GB (6x1024^3 bytes)<br>This value is supposed to reproduce<br>https://github.com/scylladb/scylla/issues/1140

**default:** 0

**type:** int


<a id="sstable_size"></a>

## **sstable_size** / SCT_SSTABLE_SIZE

Configure sstable size for pre-create-schema mode

**default:** N/A

**type:** int


<a id="validate_large_collections"></a>

## **validate_large_collections** / SCT_VALIDATE_LARGE_COLLECTIONS

Flag to validate large collections in the database

**default:** False

**type:** bool
