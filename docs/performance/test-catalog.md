# Performance Test Catalog

Every performance test in SCT: what it measures, where it lives, and whether it is still run.

Terminology in this folder: a **test module** is a `performance_*_test.py` file, a **test class**
is the class inside it, and a **test method** is the `test_*` function a Jenkins job selects
through `sub_tests`. "Driver" is deliberately avoided — in SCT it means a CQL driver.

---

## 1. What is actually maintained

`configurations/triggers/perf-regression.yaml` is the authoritative answer to "does this test
still run". Everything scheduled there falls into one of four families:

| Family | Question it answers | Test class / methods |
|---|---|---|
| **Throughput staircase** | Can the cluster hold rate X with P99 under Y, sustained? | `PerformanceRegressionPredefinedStepsTest.test_{read,write,mixed,read_disk_only}_gradual_increase_load` |
| **Performance under operations** | How much does a nemesis or a rolling upgrade hurt, and for how long? | `PerformanceRegressionTest.test_latency_{read,write,mixed}_with_nemesis`, `PerformanceRegressionUpgradeTest.test_latency_*_with_upgrade` |
| **Customer steady state** | What is latency for a specific customer workload, run on latte? | `PerformanceRegressionTest.test_latency_steady_state` |
| **Microbenchmarks** | Per-operation CPU cost, no cluster involved | `PerfSimpleQueryTest`, `PerfCqlRawTest`, `PerfAlternatorTest` |

Plus one weekly Alternator job (`PerformanceRegressionAlternatorTest.test_full`), owned outside
the perf team.

Cadence and version routing for all of these: [pipelines-and-scheduling.md](pipelines-and-scheduling.md).

## 2. What is not maintained

These modules and methods still exist in the tree and still have test-case YAMLs, but they are
**not in any trigger matrix and have not been run for years**. Treat them as unsupported: there
is no current baseline in Argus to compare against, and nobody has verified they still pass.
Do not build new work on them without reviving and revalidating them first.

| Module / class | What it was for |
|---|---|
| `PerformanceRegressionTest.test_{write,read,mixed}`, `test_latency` | Classic fixed-load throughput and latency runs. Superseded by the throughput staircase and by the nemesis latency tests. |
| `PerformanceRegressionTest.test_mv_*`, `PerformanceRegressionMaterializedViewLatencyTest` | Materialized-view cost matrix. |
| `performance_regression_cdc_test.py` — `PerformanceRegressionCDCTest` | CDC overhead: same workload with CDC off, then on, incl. preimage/postimage and the CDC log reader. |
| `performance_regression_lwt_test.py` — `PerformanceRegressionLWTTest` | LWT (Paxos) cost, with its own metric lists and an `lwt_subtests` loop. |
| `performance_search_max_throughput_test.py` — `MaximumPerformanceSearchTest` | Iterative search for maximum sustainable throughput. Flagged in [strategy.md](../performance-testing-strategy.md) as never having proven useful; slated for a rebuild on latte. |
| `ycsb_performance_regression_test.py` — `BaseYCSBPerformanceRegressionTest` and its `{1M,10M,100M,1B}RecordsTest` subclasses | YCSB workloads a-f at four dataset sizes. |
| `performance_regression_row_level_repair_test.py` | Repair duration under various divergence patterns. Requires `SCT_HINTED_HANDOFF_DISABLED=true`, 3 nodes, RF=3. |
| `performance_scale_up_test.py` — `ScaleUpTest` | Ingest time plus `nodetool rebuild` duration. |
| `performance_regression_user_profiles_test.py` | Runs the commented-out `cassandra-stress` commands embedded in `cs_user_profiles` files. |
| `performance_regression_manager_backup_test.py` | Latency impact of a Scylla Manager backup, driven by the Manager-backup nemesis. Jenkinsfiles exist but no trigger entry; if it runs, it runs on the Manager team's schedule. |

---

## 3. The maintained modules in detail

### `performance_regression_test.py` — the base module

`PerformanceRegressionTest(ClusterTester, LoaderUtilsMixin)`. Everything else inherits from
this: preload, fstrim, compaction waits, `run_workload`, and the latency-decorator wiring.
See [anatomy.md](anatomy.md).

| Test method | What it does |
|---|---|
| `test_latency_{read,write,mixed}_with_nemesis` | fstrim -> preload -> wait for no compactions -> fstrim -> `run_workload(nemesis=True)`. One cycle per disruption. |
| `test_latency_steady_state` | Multiple stress commands, possibly different op types. Groups HDR tags per stress operation — this is the latte path, where Rune function names become HDR tags. |

`PerformanceRegressionUpgradeTest(PerformanceRegressionTest, UpgradeTest)` — latency during a
rolling upgrade, via `test_latency_{read,write,mixed}_with_upgrade`. `upgrade_node` is wrapped
in `@latency_calculator_decorator(legend="Upgrade Node")`, so each node's upgrade is one cycle.

### `performance_regression_gradual_grow_throughput.py` — the staircase

`PerformanceRegressionPredefinedStepsTest(PerformanceRegressionTest)`.

Each step runs at a fixed throttle from `perf_gradual_throttle_steps`; the last step is
unthrottled. Per-step latency is read from the stress HDR file and reported to Argus.
Test methods: `test_{mixed,write,read,read_disk_only}_gradual_increase_load`, one per workload
key (`read_disk_only` is sized so nothing is served from cache).

Supporting types in the same module: `CSPopulateDistribution` (gauss/uniform) and the
`Workload` dataclass (`cmd` template, warm-up cmd, `num_threads`, `throttle_steps`,
`preload_data`, `drop_keyspace`).

**Step naming** (`get_sequential_throttle_steps`, `_step_names`) — this determines the key your
threshold YAML must use:

- All steps share one thread count -> step name is the rate string (`"300000"`, `unthrottled`).
- Thread counts vary per step -> step name is `<rate>_<threads>_threads`.
- A name repeats -> suffixed with an occurrence counter (`unthrottled_1`, `unthrottled_2`).

**Best-throughput search** (SCT-580, `sdcm/utils/rate_search.py`). With `perf_best_throughput_search` set for a
sub-test, it finds the highest rate the cluster holds with P99 within `perf_gradual_latency_limit` (10 ms). Every
step runs at a fixed rate that the search picks; `perf_gradual_throttle_steps` and `perf_gradual_threads` aren't
run. Steps are named `rate_<rate>`.

*A step passes* when the P99 of every operation is within the limit and the step measured at least
`min_sent_ratio` (0.98) of its rate. A step that measured less fails whatever its P99, since latte counts latency
from each request's scheduled start and a lagging loader goes over the limit too.
With `max_busiest_shard_util_pct` set (off by default), a step whose busiest DB shard was over it fails too.
Every step measures that shard's average reactor utilization and saves it as `busiest_shard_util_pct`.

*Choosing the rates.* Rates are per DB shard, times the cluster's shards.
- **Without a baseline**, the first step is the log-scale middle of `min_rate_per_shard` and
  `max_rate_per_shard` (1,000 and 60,000): `sqrt(min x max)`. Each next step bisects, on the log scale, between
  the highest passing and the lowest failing rate. This takes about 7 steps.
- **With a baseline** in `perf_best_throughput_baselines` for the instance family (`i8g` for `i8g.4xlarge`; a
  full type wins), the first step is the baseline, between bounds `baseline_range_pct` (25%) below and above it.
  The search bisects on the plain middle and takes about 4 steps. A bound that is crossed moves out by another 25%.
- **Bounds** count as passing (the lower) and failing (the upper) without being run, since a step at the maximum
  would overload the cluster and leave a compaction backlog. A bound runs only when the search narrows to it, or
  the minimum as the last step when nothing passed.

The search stops when the passing and failing rates are within `precision_pct` (5%), or after `max_steps` (10).

*Repeat runs.* The best rate then runs `repeat_runs` more times (2 in `best_throughput.yaml`, as runs on equal
clusters tip 5-10% apart), named `rate_<rate>_repeat_<n>`, and is the result only when every run passes. When one
fails, the next lower passing rate is repeated instead, within `max_repeat_steps` (6), and the search ends as
`repeat fell back`, with how far below the best rate the result is. The best step is then the highest throughput
of the confirmed rate's runs.

*How it ends.* The search ends `narrowed`, `budget` or `repeat fell back` with a result; the last two are less
precise than `precision_pct`. It ends with an error on `none passed`
(the budget ran out before a step passed, e.g. far below a baseline), `min rate fails` or `max rate passes` (the
bounds don't fit the cluster), `not repeatable` (no rate passed all its repeat runs
within `max_repeat_steps`), `no results` (a step collected none twice; it is rerun once as `rate_<rate>_retry`)
or `loader cpu` (a loader went over `max_loader_cpu_pct`, 90%). The last two send no row to Argus.
[runbook-best-throughput.md](runbook-best-throughput.md#4-read-the-result) says what each means for the result.

*Load per step.* Each step gets `rate x P99 limit` requests in flight (Little's law), split over the stress
commands. latte keeps the threads of the sub-test's first `perf_gradual_throttle_steps` entry and gets the
requests as its concurrency; other tools get them as threads.

*Configuration.* `configurations/performance/best-throughput/best_throughput.yaml` turns the search on for every
sub-test and drops the per-step P99 error limits, as steps over the limit are expected. It sets 30-minute steps
for write and mixed, so compactions and tablet splits happen within a step, and 10-minute steps for read and
read_disk_only. `latte_time_bound_write.yaml` makes the latte write steps time-bound, so a step writes
`rate x duration` rows instead of the whole 1.6B-row range. The result goes to Argus as `BestThroughputResult`
([results-and-regression.md](results-and-regression.md#best-throughput-table)). To run a search and read its
result, see [runbook-best-throughput.md](runbook-best-throughput.md).

**Goodput under overload** (`perf_overload_steps`, `sdcm/utils/overload.py`, SCYLLADB-3267). After the
best step, one throttled step per factor (`overload_1.3x`, `overload_2x`) offers that multiple of the best
throughput; the goodput (successful operations) is reported as a ratio of the best throughput, and a ratio
under `min_goodput_ratio` (0.9) fails the run. Each step also reports the rate it really attempted; a
closed-loop tool can fall short of the target, and a step under 0.95 of it logs a warning. See
[results-and-regression.md](results-and-regression.md#goodput-under-overload-table).

**Dataset sizing** (`perf_dataset_sizing`, `sdcm/utils/dataset_sizing.py`). The predefined-steps
test-case's stress commands are the dataset of `reference_instance_type`, i4i.4xlarge by default: 128 GiB
RAM and a 3750 GB local disk, as i8g.4xlarge. With `perf_dataset_sizing` set, `setUp` takes the least RAM and
the smallest data disk of the DB nodes and scales each command's dataset by them relative to the reference,
rounded to `scale_step` (0.25), so i4i.4xlarge and i8g.4xlarge keep today's dataset exactly. The sizes of the
reference and of the DB nodes come from the instance catalog (`data/instance_catalog`); a DB node whose type
the catalog doesn't size (docker, a network data volume) is measured from its `MemTotal` and
`/var/lib/scylla` size. With an additional data volume (`data_volume_disk_num`, `gce_pd_standard_disk_size_db`)
the data is on that volume, not on the local disk, so the data disk is measured from `/var/lib/scylla`. For cassandra-stress that is `n=` and
the `-pop seq=` range; for latte, the `--start-cycle`/`--end-cycle` range, `-P row_count`, `-P offset` and a
`--duration` given as a cycle count:

| Commands | Scale | Why |
|---|---|---|
| `stress_cmd_r`, `stress_cmd_m`, `stress_cmd_cache_warmup` | RAM | The hot range must keep fitting in cache |
| `prepare_write_cmd`, `stress_cmd_read_disk` | smaller of RAM and disk | Several times RAM so disk reads miss the cache, but never outgrowing the disk |
| `stress_cmd_w` | disk | Leaves the same share of the disk free for compaction |

The preload's literal `throttle=` and `threads=` (latte: `--rate` and `--threads`) scale with its rows, so it takes as long as on the
reference instance type (~72 minutes) and fits `prepare_stress_duration` and the test's setup allowance on any
node size; per DB shard it writes at about the reference rate, as i4i and i8g have the same RAM per vCPU.
When the disk limits the preload below the RAM scale, the run logs a warning: disk-only reads then
cover less data per GiB of RAM than on the reference instance type.
`configurations/performance/best-throughput/sized_dataset.yaml` turns sizing on.

**One command per loader** (`split_stress_commands`). The test-case's 4 commands of a workload split one
key range for 4 loaders, and round-robin runs one command per loader. When the rate search runs on
another `n_loaders`, the workload's commands and its cache warmup are split again over the same range, one
command per loader, so every loader generates load and a step's rate, divided by the number of loaders, adds
up to what it asks. A split latte command keeps the offset the commands share, so every cycle keeps its key;
commands whose offset is each their first cycle minus 1 get their own range's first cycle minus 1, and their
keys move. A split command's cycle-count duration follows its own range.
Commands that differ in more than their range run as written, with a warning.

### `performance_regression_alternator_test.py`

`PerformanceRegressionAlternatorTest(PerformanceRegressionTest)` — DynamoDB API via YCSB. All
methods delegate to `run_test_suite_by_configuration_name(mode)`; only `test_full` is
scheduled. The other methods (`test_latency*`, `test_throughput*`) select `basic-read`,
`basic-write`, `basic-mixed` and `basic-throughput` modes.

### `microbenchmarking_test.py`

`MicrobenchmarkTest(ClusterTester)` — base. Runs one `scylla perf-*` tool on a single DB node,
parses its JSON, calls `send_microbenchmark_result_to_argus`.

> Options must be passed as `--name value`, never `--name=value`.

| Class | Test methods | Notes |
|---|---|---|
| `PerfSimpleQueryTest` | `test_perf_simple_query` | `scylla perf-simple-query --json-result ... --smp 1 -m 1G`. In-process query processor; no ports or config collide with the live scylla-server. `perf_simple_query_extra_command: --write` selects the write workload. |
| `PerfCqlRawTest` | `test_read`, `test_write` | `scylla perf-cql-raw` — full networking and CQL frame parsing. Argus tables `<workload> - Perf CQL Raw`. |
| `PerfAlternatorTest` | `test_read`, `test_write` | `scylla perf-alternator` — DynamoDB API requests over HTTP to the in-process Alternator server. Its `SCYLLA_CONFIG` adds `alternator_port: 8000`, `alternator_address: 127.0.0.1`, `alternator_write_isolation: forbid` and `tablets_mode_for_new_keyspaces: enabled` (a tablets table, as on a production node). Writes `--json-result` only from 2026.2; the release trigger runs it from 2026.4, and the PGO offline-installer trigger on master. Argus tables `<workload> - Perf Alternator`. |

`PerfCqlRawTest` and `PerfAlternatorTest` share `InProcessServerMicrobenchmarkTest`: the tool
boots a real scylla in-process, so the test writes its own `SCYLLA_CONFIG` under
`--workdir /tmp/scylla-<tool>-workdir/`, passes the node's `io_properties.yaml`, **stops the
node's scylla-server** for the run and restarts it in `finally`.
`RESOURCE_OPTIONS = "--smp 2 --cpus 0,1 -m 3G"` and `DURATION = 60` are constants **because
changing them invalidates the Argus baseline**.

---

## 4. Configuration layout

A perf run's config is a merge of one test-case YAML plus one or more overlay configs, listed in
the Jenkinsfile's `test_config` parameter. Later entries win. Merging is a recursive dict merge
(`anyconfig.merge(..., ac_merge=MS_DICTS)` via `merge_dicts_append_strings` in
`sdcm/sct_config.py`), so nested keys accumulate rather than replace — which is why the
`default` threshold block from `defaults/test_default.yaml` survives an overlay that only
defines per-step keys.

| Directory | Holds |
|---|---|
| `test-cases/performance/` | The test case: cluster shape, dataset size, stress commands, duration |
| `configurations/performance/` | Overlays: gradual load steps per (tool, hardware), `latency-decorator-error-thresholds-*` threshold files, microbenchmark thresholds under `perf_simple/`, `perf_cql_raw/` and `perf_alternator/` |
| `configurations/triggers/perf-regression.yaml` | The trigger matrix — see [pipelines-and-scheduling.md](pipelines-and-scheduling.md) |
| `configurations/stress_images/` | Pinned Docker tags per stress tool |
| `test-cases/microbenchmarking/` | `amazon_perf_{alternator,cql_raw,simple_query}_{ARM,x86}.yaml` |
| `test-cases/upgrades/rolling-upgrade-latency-regression*.yaml` | The rolling-upgrade latency test cases |

Naming conventions, which matter because the pipeline picks files by name:

- Load steps: `<tool>_gradual_load_steps_<hardware>.yaml`
- Thresholds: `latency-decorator-error-thresholds-{steps,nemesis}-<variant>-<topology>.yaml`
- Test cases within a family keep the family prefix (`perf-regression-latency-650gb-*`,
  `perf-regression-predefined-throughput-steps-*`, `latte-perf-regression-*`)

Tablets and vnodes are always separate job families with separate step and threshold files;
their numbers are never compared to each other.

For the full current inventory, list the directories — it changes too often to mirror here.
