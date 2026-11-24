# Runbook: Find the Best Throughput of a Cluster

How to find "the highest throughput with P99 within 10 ms" for a DB instance type, node count and Scylla
version ([SCT-580](https://scylladb.atlassian.net/browse/SCT-580)), and how to read the result. How the search
picks its rates is in [test-catalog.md](test-catalog.md), "Best-throughput search".

## 1. What a run does

Each workload (read, write, mixed, read_disk_only) is a sub-test with its own cluster and its own Argus run.
Read, mixed and read_disk_only preload the data first; write starts on an empty table and recreates it for every
step. Then the sub-test runs steps at fixed rates that a search picks. A step passes when P99 of every operation
is within the limit and the cluster served at least 98% of the rate. The search narrows down to the highest
passing rate, runs it twice more to confirm it, and sends it to Argus as
`<workload> - best throughput under P99 limit`.

## 2. Get the job

The job is `scylla-enterprise/perf-regression/best-throughput/best-throughput-generic`, made from
`jenkins-pipelines/performance/branch-perf-v17/scylla-enterprise/perf-regression/best-throughput/best-throughput-generic.jenkinsfile`.

- Jenkins jobs are created from the `branch-perf-v17` branch: a change reaches it from a merged master PR with
  the `backport/perf-v17` label. The job creator, `QA-tools/create-sct-test-jobs-for-branch`, runs every Sunday;
  build it with `sct_branch` = `branch-perf-v17` to get a new job right away
  ([pipelines-and-scheduling.md](pipelines-and-scheduling.md)).
- A new job's build #1 only loads its parameters and fails; build it again.
- Argus imports new Jenkins jobs every few minutes, and a run of a job Argus doesn't know yet can't send
  results: before the first real build, check that Argus lists the job.

**One job per configuration.** Argus keeps one history per job, so a job should always run the same hardware and
settings. The generic job is for one-off runs. To follow a setup across Scylla versions, add a jenkinsfile for it
next to the generic one, named after it (e.g. `aws-i4i.4xlarge-3n-tablets.jenkinsfile`): a copy of the generic
one with its hardware in `extra_environment_variables` and any extra config file in `test_config`. Adding a job,
like changing a baseline (section 6), is a PR with the `backport/perf-v17` label.

## 3. Run it

Build with parameters:

| Parameter | Value |
|---|---|
| `scylla_version` (or `scylla_ami_id`, `scylla_repo`) | The Scylla to test, e.g. `2026.2.0` or `master:latest` |
| `sub_tests` | JSON list of the workloads: `["test_read_gradual_increase_load", "test_write_gradual_increase_load", "test_mixed_gradual_increase_load", "test_read_disk_only_gradual_increase_load"]` by default. Remove the ones you don't need |
| `region`, `availability_zone` | us-east-1 by default, where the weekly i8g perf jobs run. Pick a region with no perf run at the time ([perf-tests-region-scheduling.md](../perf-tests-region-scheduling.md)), so the runs don't compete |
| `use_job_throttling`, `job_throttle_category` | Unticked, the sub-tests run in parallel, each on its own cluster. Ticked, they run in the throttle category (default `SCT-perf-<region>`), which queues them with the other perf jobs of that category. The scheduled i8g jobs use `SCT-perf-<region>-i8g` |
| `requested_by_user` | Needed only when the build is started through the API with a shared account: your user name (the part of your email before `@`), so Argus assigns the run to you. A build started in the Jenkins UI takes your user from the build |
| `extra_environment_variables` | The hardware and any search setting (below and section 5), one `KEY=VALUE` per line |

By default it runs the latte predefined-steps tablets test-case: 3 x i8g.4xlarge DB nodes and 4 x c7i.8xlarge
loaders. For other hardware:

```
SCT_INSTANCE_TYPE_DB=i4i.4xlarge
SCT_N_DB_NODES=3
SCT_N_LOADERS=4
```

For vnodes, add `"configurations/tablets_disabled.yaml"` to the `test_config` parameter, before
`best_throughput.yaml`; for a job that follows vnodes, put it in that job's jenkinsfile.

The test-case uses capacity reservation and a placement group. A run that fails at the start with
`CapacityReservationError` didn't get the instances: run it again later, or in another availability zone.

**How long it takes.** Steps run 10 minutes for read and read_disk_only and 30 minutes for write and mixed. After
each step except on write, the test waits at least 3 minutes, and longer until compactions and tablet splits end.
A search takes about 7 steps, or 4 from a baseline (section 6), plus 2 repeat runs. Without a baseline, staging
runs took ~3.5 hours for read and read_disk_only and ~5.5-6 hours for write and mixed, setup included.

## 4. Read the result

Each sub-test is its own run in Argus, under the job. Its `<workload> - best throughput under P99 limit` table
has one row:

| Column | Meaning |
|---|---|
| `Throughput` | The result: the measured op/s of the best step. Of the 3 runs of the confirmed rate, the highest |
| `Rate`, `Threads` | The rate of that step and its latte threads |
| `P99 write`, `P99 read` | P99 at that step |
| `Step` | Its name: `rate_<rate>`, or `rate_<rate>_repeat_<n>` for a repeat run. `none passed` with `Throughput` 0 when there is no result |
| `Stop reason` | Why the search ended (below) |

| Stop reason | Meaning, and what to do |
|---|---|
| `narrowed` | The result: the search narrowed to within 5% of the limit, and its best rate passed all 3 runs |
| `budget` | The result, less precise: the 10-step budget ran out first. Usually the result is far from the baseline: update it (section 6) |
| `repeat fell back` | The result, less precise: the search's best rate failed a repeat run, and the result is the next lower rate that passed all its runs. The stop reason in the log says how far below the best rate it is; a big gap means the cluster was unstable near its limit |
| `none passed` | Error, no result: the budget ran out before any step passed. Usually the result is far below the baseline, a regression worth checking; the stop reason in the log names the lowest rate that failed |
| `min rate fails` | Error, no result: even the minimum rate went over the limit. Lower `min_rate_per_shard` (section 5) |
| `max rate passes` | Error: even the maximum rate passed, so `Throughput` is only a lower bound. Raise `max_rate_per_shard` |
| `not repeatable` | Error, no result: no passing rate passed all 3 of its runs, or the repeat budget ran out first. The cluster was unstable near its limit: check the run's monitor |
| `loader cpu` | Error, no row: a loader went over 90% CPU, so the step measured the loaders. Raise `SCT_N_LOADERS` |
| `no results` | Error, no row: a step collected no results twice. See the run's log |

Each step also has its own table, `<workload> - rate_<rate> - latencies`, with its throughput and latency. In the
run's `sct.log` (the Logs tab of the Argus run), every step has a line:

```
Rate search step rate_1293750: 1293710 op/s of 1293750; P99 within 10 ms: True; rate sent: True; busiest shard: 98.84%; passed: True
```

`busiest shard` is the highest average reactor utilization of a DB shard during the step.

A failing step's P99 is not a latency. latte measures each request from when it was scheduled, so in an
overloaded step P99 shows how far the loaders fell behind. Compare failing steps by their throughput against
their rate.

**How far to trust one run.** One run's number is good to about +-10%: four runs of 3 x i8g.4xlarge read found
1.378M-1.566M op/s. The limit is the busiest shard, and the rate where it tips into overload moves 5-10% between
equal clusters. Compare a new result with the range of several earlier runs before calling a regression.

## 5. Change the search

The search settings are in `configurations/performance/best-throughput/best_throughput.yaml`. To change one for a
run, add its variable to `extra_environment_variables`; it is merged into the file's value key by key, so set
only what changes:

| Want | Set |
|---|---|
| Another P99 limit | `SCT_PERF_GRADUAL_LATENCY_LIMIT={"default": {"percentile_99": 5}}` |
| Other bounds | `SCT_PERF_BEST_THROUGHPUT_SEARCH={"default": {"min_rate_per_shard": 500, "max_rate_per_shard": 80000}}` |
| Other step durations | `SCT_PERF_GRADUAL_STEP_DURATION={"read": "15m"}`. Longer steps also need a longer `SCT_TEST_DURATION` (minutes, 900 by default) |
| A result that repeats more closely | `SCT_PERF_BEST_THROUGHPUT_SEARCH={"read": {"max_busiest_shard_util_pct": 98.5}}`: a step whose busiest shard averaged more fails. The result is a little lower, with headroom left on that shard |
| No repeat runs | `SCT_PERF_BEST_THROUGHPUT_SEARCH={"default": {"repeat_runs": 0}}` |
| Goodput under overload ([SCYLLADB-3267](https://scylladb.atlassian.net/browse/SCYLLADB-3267)) | `SCT_PERF_OVERLOAD_STEPS={"default": {"factors": [1.3, 2]}}`: after the search, offer 1.3 and 2 times the best throughput. Argus `<workload> - goodput under overload`; a goodput under 0.9 of the best throughput fails the run |

A changed limit, step duration or loader setup changes the result: run it in a job of its own.

## 6. A new instance family

The rates are per DB shard, so the default bounds (1,000-60,000 op/s per shard) fit any cluster size.

1. Run it once. If a workload ends with `min rate fails` or `max rate passes`, change the bounds (section 5).
2. Add a baseline per workload to `perf_best_throughput_baselines` in `best_throughput.yaml`, by family (`i8g`)
   or full type (`i8g.4xlarge`): `Throughput` / the cluster's shards. The shards are the DB nodes x the shards of
   one node, which `sct.log` prints at the start of the search (`Rate search for 'read' on 45 DB shards`, for
   3 x i8g.4xlarge). Take the middle of a few runs, not one. Later runs start at the baseline and take about 4
   steps instead of 7.

**The dataset.** `sized_dataset.yaml` scales the test-case's dataset, written for i4i.4xlarge (128 GiB RAM,
3750 GB disk), to the DB nodes' RAM and data disk, in steps of 0.25. The sizes come from `data/instance_catalog`.
A type it doesn't list, or a run with an additional data volume (`data_volume_disk_num`), is measured on the
node. For a disk much smaller than 3750 GB, set a smaller step: `SCT_PERF_DATASET_SIZING={"scale_step": 0.05}`.
