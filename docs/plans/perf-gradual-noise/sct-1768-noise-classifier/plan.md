# Report per-node request-rate noise in the gradual-throughput perf test — plan

**Spec:** `docs/plans/perf-gradual-noise/sct-1768-noise-classifier/spec.md`

A decision during the build that changes what the spec states updates the spec in the same
commit. A line in its `Decisions` section records the decision when the Design section does not
state the reason.

Stage 1 is tasks 1-4, one PR. Stage 2 is tasks 5-6, a second PR on top of it.

## Rules

- The standards in `docs/INDEX.md`: unit tests in pytest style, no inline imports, events
  registered in `defaults/severities.yaml`, configuration options documented by `sct.py update-conf-docs`.
- Patch a name where it is called (`performance_regression_gradual_grow_throughput.PerfStepNoiseEvent`).
- Run each test before the change and confirm that its assertion fails.
- No provision labels: the change does not touch provisioning. Prove it locally first (see
  "Local proof"). A staging run of the i8g-tablets job only when the user asks.

## Task 1 — configuration options

**Files:**
- Modify: `sdcm/sct_config/mixins/performance.py` (`PerformanceConfigMixin`)
- Modify: `sdcm/sct_config/config.py` (`_validate_perf_gradual_throttle_steps`)
- Modify: `defaults/test_default.yaml`
- Modify: `docs/configuration_options.md`, `docs/configuration_options/performance-regression-tests.md` (generated)
- Test: `unit_tests/unit/test_perf_gradual_config.py`

**Internals:** `perf_noise_slow_threshold`, `perf_noise_wobble_threshold` (`gt=0, lt=1`),
`perf_noise_stop_after_step` (`StringOrList`). The validator rejects a stop-list name that is not a
key of `perf_gradual_throttle_steps`.

- [x] Tests: the defaults; `0`, `1` and `1.5` rejected for each threshold; a share taken from
      the environment; `["read", "read_disk_only"]` accepted; `["reads"]` rejected with its name in the message.
- [x] Run `uv run sct.py update-conf-docs` and `uv run sct.py pre-commit`.

## Task 2 — classifier

**Files:**
- Modify: `performance_regression_gradual_grow_throughput.py` (module level)
- Test: `unit_tests/unit/test_gradual_grow_throughput.py`

**Internals:** `StepNoise` (with `describe()`), `classify_step_noise`, `noise_argus_columns`,
and the constants `NOISE_RATE_QUERY`, `NOISE_SAMPLE_STEP` (30), `NOISE_EDGE` (120), `NOISE_MIN_SAMPLES` (4),
`NOISE_HEAD_SAMPLES` (12, the 6-minute slow-start head).

- [x] Fixed-input tests: `clean`; `steady-slow` (one flat node 25% behind); `transient` (one node at
      cv 8%); `cluster-wide`; a `wobbly-slow` node makes the step `transient`; the thresholds passed
      through (the same input is clean at 0.30 and steady-slow at 0.10, and likewise for the
      wobble threshold); a zero-rate node is `steady-slow`; a single node can be `clean` or
      `cluster-wide`; `None` for no nodes, too few samples and zero load; `spread`, `max_cv` and
      `describe()` values.
- [x] Slow-start tests: a node behind only in the head is `slow-start` and the step is `slow-start`;
      next to a node that wobbles in the tail the step is `transient`; a node still behind in the
      tail keeps its tag; a window under 36 samples has no `slow-start`; every node `slow-start`
      gives `slow-start`.

## Task 3 — event and Argus columns

**Files:**
- Modify: `sdcm/sct_events/system.py` (`PerfStepNoiseEvent`), `defaults/severities.yaml` (`ERROR`:
  the value is a cap, and the stop event is ERROR)
- Modify: `sdcm/argus_results.py` (`send_result_to_argus` adds the `argus_columns` of a result to
  the step's latency row), `sdcm/utils/decorators.py` (`_find_argus_columns` in the value the
  decorated call returns)

Task 4 covers both; one test loads `defaults/severities.yaml` and checks the cap.

## Task 4 — step reporter and step loop

**Files:**
- Modify: `performance_regression_gradual_grow_throughput.py`
  (`PerformanceRegressionPredefinedStepsTest.run_step`, `._query_step_rates`, `._report_step_noise`,
  `.run_gradual_increase_load`)
- Test: `unit_tests/unit/test_gradual_grow_throughput.py`

**Internals:** `run_step` calls `_classify_step(load_start, load_end) -> StepNoise | str` (a str is
the reason there is no classification) and adds `noise` and `argus_columns`
(`noise_argus_columns(noise)`) to its second return part. `_query_step_rates(start, end)`
maps the `instance` IP to `node-<index>` with `db_cluster.get_node_by_ip`, keeps an unknown IP
as its name, and drops `NaN`. `_report_step_noise(workload_type, step, noise) -> (summary, stop)`.

- [x] The existing `run_step` tests compare `["hdr_tags"]`, not the whole dict. A new test checks
      that the load window is classified and the decorator finds the columns.
- [x] Reporter tests, with a `SimpleNamespace` tester and a fake `prometheus_db.query`:
      one NORMAL event for a steady-slow step; the query window trimmed 120 s at both ends with
      a 30 s step; WARNING `not-classified` when the query raises; `not-classified` for no
      monitor, a step too short, too few samples and a cluster node with no rate series (its
      name in the reason); a listed workload on a noisy step gives
      NORMAL then ERROR and "stop"; an unlisted workload, a clean step and a slow-start step do not stop.
- [x] Column tests: the noisy nodes with their tags, the gap and wobble values with their units;
      `noise` and the reason in `noisy nodes` for a step that is not classified;
      `send_result_to_argus` adds them to the row.
- [x] Loop test (decorator patched to identity, three steps): no stop runs 3 steps; a stop at step 1
      runs 1, at step 2 runs 2; the summary has a `noise` key for each step that ran.
- [x] `uv run sct.py pre-commit`. Commit tasks 1-4 as the stage 1 PR.

## Task 5 — stage 2 option

**Files:**
- Modify: the files of task 1, for `perf_noise_stop_during_step`
- Test: `unit_tests/unit/test_perf_gradual_config.py`

## Task 6 — watcher

**Files:**
- Modify: `performance_regression_gradual_grow_throughput.py` (`run_step`, `run_gradual_increase_load`)
- Test: `unit_tests/unit/test_gradual_grow_throughput.py`

**Internals:** `_live_noise_check(now) -> (StepNoise, slow, peer) | None` (one check over
`[now - 300 s, now]`, then a confirmation over `[now - 120 s, now]` in which the slow node is
not `ok` either; no thread); `_collect_noise_data(slow, peer, step)` (`perf record -F 99 -g -p <scylla pid> -- sleep 30`
and `perf script | gzip` on both nodes in parallel, downloaded to `<logdir>/perf-noise/<step>/`,
and `_perf_stat_on_node` of SCT-1750 on both nodes);
a `threading.Thread` with a stop `threading.Event`, started in `run_step` when the workload is in
the live list and joined in a `finally`; `self._noise_stopped`, which the loop reads to end the run.
Choice of nodes: the slow node is the `*-slow` node with the lowest mean, or for `transient` and
`cluster-wide` the node with the highest cv. The peer is the `ok` node with the highest mean, or
the fastest other node.

- [ ] `_live_noise_check`: clean gives `None`; steady-slow and cluster-wide give the right slow node and peer;
      it queries only the last 5 minutes, so a node that recovered earlier in the step gives no hit;
      a node slow for 3 minutes that recovered in the last 2 gives no hit.
- [ ] The summary of a killed step has `"stopped_early": true`.
- [ ] On a hit: the collection runs before the kills, `kill()` is called once on each fake queue,
      `_noise_stopped` is set, and a failed collection still kills the queues.
- [ ] `run_step` with killed queues returns `[]` results, the merged `hdr_tags` and the step's `noise`.
- [ ] The watcher starts only for a listed workload and is joined when `run_step` raises.

## Local proof

1. Unit tests:
   `uv run --directory <worktree> pytest unit_tests/unit/test_gradual_grow_throughput.py unit_tests/unit/test_perf_gradual_config.py`.
   They cover the step loop, the stop and the failure paths with fakes.
2. Real data, stage 1: restore the Prometheus snapshot of two archived i8g read runs from the scan,
   one that the scan called `steady-slow` and one `clean`. Run the real `_report_step_noise`
   against it with the step windows of the run's Argus latency rows, from a scratch script, with
   the event publish and the Argus submit printed. The shapes must match the scan's. This proves
   the query, the IP mapping, the trim, the classifier and the stop decision on real data.
3. Stage 2 only: a minicloud run of `test_read_gradual_increase_load`, shrunk with the
   `downscaling-for-minicloud` skill (3 DB nodes, 1 loader, a 12 min step), with thresholds
   `0.0001` and `perf_noise_stop_during_step: [read]`. Expect a hit at about minute 8, files under
   `perf-noise/` (or a "no perf" warning), c-s killed with a WARNING event, a latency row of about
   9 min in the result file, no step 2. Only a live run proves the kill of real stress threads.

A staging run of the i8g-tablets job, when the user asks, proves that Argus accepts the new columns.
Stage 1 has no minicloud run: on 1-vCPU guests the shapes are random, and the unit tests already
cover the loop.

## Rollout

- Stage 1 merges with empty stop lists. Every gradual job reports shapes, and nothing stops.
  After a week, compare the reported shapes with the scan's numbers in `intent.md`.
- Then, when the perf team asks, add `perf_noise_stop_after_step: ["read", "read_disk_only"]` to the
  i8g-tablets jenkinsfile only.

## Open: a `degrading` shape (not planned yet)

The staging run (Argus run `d943478b-6c2d-4989-ba72-8aa70c88e0c2`, unthrottled read step) had
node-2 at about -3% for 20 minutes, then about -12% for the last 8 minutes. The whole-step numbers
(-6.2%, cv 3.7%) called it `wobbly`, so the step was `transient`. It was a level drop in the
middle of the step, not a wobble. A later or smaller drop can stay under both thresholds and the
step is `clean`.

A possible shape: classify the last third of the trimmed window as well, and call a node that is
slow there but not over the whole step `degrading`.

Before it is planned, check the archived i8g runs of the scan:
- How often does a node drop to a lower rate in the middle of a step and stay there?
- Do those steps already come out `steady-slow` or `transient`, or do some come out `clean`?
- Is the drop a different cause than the other shapes (compaction, tablet migration, a cache
  becoming cold) in the node's metrics and logs?
