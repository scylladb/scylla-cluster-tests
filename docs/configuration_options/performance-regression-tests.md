# Performance regression tests

[← All configuration options](../configuration_options.md)

Throughput/latency measurement runs, including gradual-throughput steps and HDR histogram
settings.

**25 options.**


<a id="max_deviation"></a>

## **max_deviation** / SCT_MAX_DEVIATION

Max relative difference between best and current throughput, if current throughput larger then best on max_rel_diff, it become new best one

**default:** N/A

**type:** float


<a id="n_stress_process"></a>

## **n_stress_process** / SCT_N_STRESS_PROCESS

Number of stress processes per loader

**default:** N/A

**type:** int


<a id="num_loaders_step"></a>

## **num_loaders_step** / SCT_NUM_LOADERS_STEP

Number of loaders which should be added per step

**default:** N/A

**type:** int


<a id="num_threads_step"></a>

## **num_threads_step** / SCT_NUM_THREADS_STEP

Number of threads which should be added on per step

**default:** N/A

**type:** int


<a id="perf_best_throughput_search"></a>

## **perf_best_throughput_search** / SCT_PERF_BEST_THROUGHPUT_SEARCH

Rate search of the gradual performance test, which looks for the best throughput within [`perf_gradual_latency_limit`](#perf_gradual_latency_limit). When set, the sub-test runs fixed-rate steps whose rate the search picks, instead of perf_gradual_throttle_steps/perf_gradual_threads. Each step gets rate x the P99 limit requests in flight: latte keeps the threads of the sub-test's first [`perf_gradual_throttle_steps`](#perf_gradual_throttle_steps) entry and gets them split over its threads as its concurrency, which is per thread; other tools get them as threads. Keyed by sub-test, with 'default' used for sub-tests not listed; a sub-test's entry overrides 'default' key by key. Keys: min_rate_per_shard and max_rate_per_shard (the bounds, times the DB shards; without a baseline the first step runs at their middle on the log scale; each bound runs only when the search narrows to it, and there the minimum must pass and the maximum must fail, else the run reports an error), precision_pct (stop when the passing and failing rates are this close), max_steps (step budget per sub-test, the bounds included), min_sent_ratio (a step passes only when it measured at least this share of its rate, whatever its P99), baseline_range_pct (with a baseline in [`perf_best_throughput_baselines`](#perf_best_throughput_baselines), the search starts at it, between bounds this far below and above it, and moves a bound out by as much again when the result is past it), max_loader_cpu_pct (a loader over this CPU use during a step stops the search with an error and no Argus result, as the step measured the loaders), max_busiest_shard_util_pct (not set by default: a step passes only when the busiest DB shard's average reactor utilization, read from the monitor, stayed at or under this, so the result keeps headroom below the point where that shard tips into overload; every step logs and saves the value either way). The search bisects the rate on the plain middle with a baseline, and on the log scale between the bounds. A step that collected no results is run once more; a second miss stops the search with an error and no Argus result. Example: {'default': {'min_rate_per_shard': 1000, 'max_rate_per_shard': 60000, 'precision_pct': 5, 'max_steps': 10, 'min_sent_ratio': 0.98, 'baseline_range_pct': 25, 'max_loader_cpu_pct': 90}}

**default:** {}

**type:** dict | YAML/JSON string → dict


<a id="perf_best_throughput_baselines"></a>

## **perf_best_throughput_baselines** / SCT_PERF_BEST_THROUGHPUT_BASELINES

Known best throughput per DB shard, for the rate search of [`perf_best_throughput_search`](#perf_best_throughput_search) to start from instead of the middle of its bounds. Keyed by DB instance family (the instance type before the dot, such as 'i8g') or by a full instance type, then by sub-test, in op/s per shard; the full type wins. A sub-test without a baseline for the DB instance type searches between the bounds. Example: {'i8g': {'read': 40000, 'write': 15000}}

**default:** {}

**type:** dict | YAML/JSON string → dict


<a id="perf_dataset_sizing"></a>

## **perf_dataset_sizing** / SCT_PERF_DATASET_SIZING

Size the gradual performance test's dataset from the DB nodes' RAM and data disk. The test-case's stress commands define the dataset for reference_instance_type (i4i.4xlarge by default); on other nodes their row counts (n=) and key ranges (-pop seq=) are scaled by the least RAM and the smallest data disk of the DB nodes, which may be two different nodes, relative to the reference, each rounded to scale_step: read/mixed hot ranges and cache warmup by RAM, the write dataset by disk, the preload and disk-only reads by the smaller of the two. The sizes of the reference and of the DB nodes come from data/instance_catalog; a DB node whose type the catalog doesn't size (docker, a network data volume) is measured, and with an additional data volume ([`data_volume_disk_num`](general-and-provisioning.md#data_volume_disk_num), [`gce_pd_standard_disk_size_db`](gce-backend.md#gce_pd_standard_disk_size_db)) the data disk is measured, as the data is on that volume. The preload's throttle and threads scale with its rows, so it takes as long as on the reference. Keys: reference_instance_type, scale_step. Not set or empty (the default): the commands run as written. Example: {'reference_instance_type': 'i4i.4xlarge', 'scale_step': 0.25}

**default:** {}

**type:** dict | YAML/JSON string → dict


<a id="perf_gradual_latency_limit"></a>

## **perf_gradual_latency_limit** / SCT_PERF_GRADUAL_LATENCY_LIMIT

P99 latency limit of the best-throughput search, in ms under the 'percentile_99' key: a gradual performance test step must stay within it to count as passing when looking for the best throughput. Keyed by sub-test, with 'default' used for sub-tests not listed. Only 'percentile_99' is supported. It is the search's limit only: the best-throughput overlay sets the P99 fixed_limit of [`latency_decorator_error_thresholds`](general-and-provisioning.md#latency_decorator_error_thresholds) to null, because a search always has steps over the limit and those must not fail the run. Example: {'default': {'percentile_99': 10}, 'read_disk_only': {'percentile_99': 15}}

**default:** {'default': {'percentile_99': 10}}

**type:** dict | YAML/JSON string → dict


<a id="perf_gradual_step_duration"></a>

## **perf_gradual_step_duration** / SCT_PERF_GRADUAL_STEP_DURATION

Step duration of c-s load for gradual performance test per sub-test. Example: {'read': '30m', 'write': None, 'mixed': '30m'}

**default:** N/A

**type:** dict | YAML/JSON string → dict


<a id="perf_gradual_threads"></a>

## **perf_gradual_threads** / SCT_PERF_GRADUAL_THREADS

Threads amount of stress load for gradual performance test per sub-test. Example: {'read': 100, 'write': [200, 300], 'mixed': 300}

**default:** N/A

**type:** dict | YAML/JSON string → dict


<a id="perf_gradual_throttle_steps"></a>

## **perf_gradual_throttle_steps** / SCT_PERF_GRADUAL_THROTTLE_STEPS

Used for gradual performance test. Define throttle for load step in ops. Supports three formats: 1) String/int list (cassandra-stress): {'read': ['100000', '150000'], 'mixed': [100, 200]} 2) Dict list (latte/multi-param): {'read': [{'threads': 10, 'concurrency': 128, 'rate': '100000'}, ...]} Dict format allows specifying threads, concurrency, and rate per step. Integers are automatically converted to strings for backward compatibility.

**default:** N/A

**type:** dict | YAML/JSON string → dict


<a id="perf_gradual_write_preload_data"></a>

## **perf_gradual_write_preload_data** / SCT_PERF_GRADUAL_WRITE_PRELOAD_DATA

If true, preload data (via [`prepare_write_cmd`](stress-commands-and-load-generation.md#prepare_write_cmd)) before test_write_gradual_increase_load. Needed for LWT conditional-update workloads (e.g. UPDATE ... IF <cond>) that require existing rows to have a chance of applying; not needed for INSERT-based write workloads on a fresh table.

**default:** False

**type:** bool


<a id="perf_gradual_perf_stat"></a>

## **perf_gradual_perf_stat** / SCT_PERF_GRADUAL_PERF_STAT

If true, run `perf stat` on the scylla process of every DB node for 60 seconds in each step of the gradual performance test, and report to Argus its instructions, cycles and cache misses per local read/write, how far each node is from the median node, and a verdict ('slower host' or 'more work'). A node without `perf` or without the counters is skipped with a warning.

**default:** False

**type:** bool


<a id="perf_overload_steps"></a>

## **perf_overload_steps** / SCT_PERF_OVERLOAD_STEPS

Goodput under overload, run after the gradual performance test found its best throughput within [`perf_gradual_latency_limit`](#perf_gradual_latency_limit). One throttled step per factor offers factor x the best throughput, with the best step's requests in flight times the factor (its concurrency for latte, else its threads); the goodput (throughput of successful operations) is reported as a ratio of the best throughput, and a ratio under min_goodput_ratio fails the run. Keyed by sub-test, with 'default' used for sub-tests not listed; a sub-test's entry overrides 'default' key by key. Not set: no overload steps. Example: {'default': {'factors': [1.3, 2], 'min_goodput_ratio': 0.9}}

**default:** {}

**type:** dict | YAML/JSON string → dict


<a id="perf_simple_query_extra_command"></a>

## **perf_simple_query_extra_command** / SCT_PERF_SIMPLE_QUERY_EXTRA_COMMAND

Extra command line options to pass to perf_simple_query

**default:** N/A

**type:** str (appendable)


<a id="perf_stress_keyspace"></a>

## **perf_stress_keyspace** / SCT_PERF_STRESS_KEYSPACE

Keyspace name used in performance gradual throughput tests.<br>Required for all stress tools (cassandra-stress, scylla-bench, cql-stress-cassandra-stress, latte).<br>For latte, if not set, falls back to the 'keyspace' key in [`latte_schema_parameters`](stress-commands-and-load-generation.md#latte_schema_parameters).

**default:** N/A

**type:** str (appendable)


<a id="perf_stress_table"></a>

## **perf_stress_table** / SCT_PERF_STRESS_TABLE

Table name used in performance gradual throughput tests.<br>Required for all stress tools (cassandra-stress, scylla-bench, cql-stress-cassandra-stress, latte).<br>For latte, if not set, falls back to the 'table' key in [`latte_schema_parameters`](stress-commands-and-load-generation.md#latte_schema_parameters).

**default:** N/A

**type:** str (appendable)


<a id="run_db_node_benchmarks"></a>

## **run_db_node_benchmarks** / SCT_RUN_DB_NODE_BENCHMARKS

Flag for running db node benchmarks before the tests

**default:** False

**type:** bool


<a id="search_test_config"></a>

## **search_test_config** / SCT_SEARCH_TEST_CONFIG

Search test definition (datasets, shards, query sets and their runtime settings).<br>Accepts a full 's3://bucket/key' URL (downloaded into the workload's own data directory),<br>an absolute path, or one relative to the SCT root, e.g. data_dir/latte/fts_search/plan.yaml.<br>Required by a search test: it is the definition of what to run, so there is nothing to fall back on.<br>Per-dataset load and index-wait limits and per-query rate and duration live inside this file, not in SCT params.

**default:** N/A

**type:** str (appendable)


<a id="stop_on_hw_perf_failure"></a>

## **stop_on_hw_perf_failure** / SCT_STOP_ON_HW_PERF_FAILURE

Stop sct performance test if hardware performance test failed<br><br>Hardware performance tests runs on each node with sysbench and cassandra-fio tools.<br>Results stored in ES. HW perf tests run during cluster setups and not affect<br>SCT Performance tests. Results calculated as average among all results for certain<br>instance type or among all nodes during single run.<br>if results for a single node is not in margin 0.01 of<br>average result for all nodes, hw test considered as Failed.<br>If [`stop_on_hw_perf_failure`](#stop_on_hw_perf_failure) is True, then sct performance test will be terminated<br>after hw perf tests detect node with hw results not in margin with average<br>If [`stop_on_hw_perf_failure`](#stop_on_hw_perf_failure) is False, then sct performance test will be run<br>even after hw perf tests detect node with hw results not in margin with average

**default:** False

**type:** bool


<a id="stress_process_step"></a>

## **stress_process_step** / SCT_STRESS_PROCESS_STEP

add/remove num of process on each round

**default:** N/A

**type:** int


<a id="stress_step_duration"></a>

## **stress_step_duration** / SCT_STRESS_STEP_DURATION

Duration of time for stress round

**default:** 15m

**type:** str (appendable)


<a id="stress_threads_start_num"></a>

## **stress_threads_start_num** / SCT_STRESS_THREADS_START_NUM

Number of threads for c-s command

**default:** N/A

**type:** int


<a id="use_hdrhistogram"></a>

## **use_hdrhistogram** / SCT_USE_HDRHISTOGRAM

Enable hdr histogram logging for cs

**default:** False

**type:** bool


<a id="workload_name"></a>

## **workload_name** / SCT_WORKLOAD_NAME

Workload name, can be: write|read|mixed|unset. Used for e.g. latency_calculator_decorator (use with [`use_hdrhistogram`](#use_hdrhistogram) set to true). If unset, workload is taken from test name.

**default:** N/A

**type:** str (appendable)
