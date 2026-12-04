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

- [ ] Tests: the defaults; `0`, `1` and `1.5` rejected for each threshold; a share taken from
      the environment; `["read", "read_disk_only"]` accepted; `["reads"]` rejected with its name in the message.
- [ ] Run `uv run sct.py update-conf-docs` and `uv run sct.py pre-commit`.

## Task 2 — classifier

**Files:**
- Modify: `performance_regression_gradual_grow_throughput.py` (module level)
- Test: `unit_tests/unit/test_gradual_grow_throughput.py`

**Internals:** `StepNoise` (with `nodes_tagged(word)` and `describe()`), `classify_step_noise`,
and the constants `NOISE_RATE_QUERY`, `NOISE_SAMPLE_STEP` (30), `NOISE_EDGE` (120), `NOISE_MIN_SAMPLES` (4).

- [ ] Fixed-input tests: `clean`; `steady-slow` (one flat node 25% behind); `transient` (one node at
      cv 8%); `cluster-wide`; a `wobbly-slow` node makes the step `transient`; the thresholds passed
      through (the same input is clean at 0.30 and steady-slow at 0.10, and likewise for the
      wobble threshold); a zero-rate node is `steady-slow`; a single node can be `clean` or
      `cluster-wide`; `None` for no nodes, too few samples and zero load; `spread`, `max_cv` and
      `describe()` values.

## Task 3 — event and Argus table

**Files:**
- Modify: `sdcm/sct_events/system.py` (`PerfStepNoiseEvent`), `defaults/severities.yaml`
- Modify: `sdcm/argus_results.py` (`PerfStepNoiseResult`)

No own tests. Task 4 covers both.

## Task 4 — step reporter and step loop

**Files:**
- Modify: `performance_regression_gradual_grow_throughput.py`
  (`PerformanceRegressionPredefinedStepsTest.run_step`, `._query_step_rates`, `._report_step_noise`,
  `.run_gradual_increase_load`)
- Test: `unit_tests/unit/test_gradual_grow_throughput.py`

**Internals:** `run_step` adds `load_window` to its second return part. `_query_step_rates(start, end)`
maps the `instance` IP to `node-<index>` with `db_cluster.get_node_by_ip`, keeps an unknown IP
as its name, and drops `NaN`. `_report_step_noise(workload_type, step, start, end) -> (summary, stop)`.

- [ ] The existing `run_step` tests compare `["hdr_tags"]`, not the whole dict. A new test checks `load_window`.
- [ ] Reporter tests, with a `SimpleNamespace` tester and a fake `prometheus_db.query`:
      one NORMAL event and one Argus table `"read - per-node noise"` for a steady-slow step; the
      query window trimmed 120 s at both ends with a 30 s step; WARNING `not-classified` and no
      Argus row when the query raises; `not-classified` for no monitor, a step too short and too
      few samples; an Argus failure does not change the result; a listed workload on a noisy
      step gives NORMAL then ERROR and "stop"; an unlisted workload and a clean step do not stop.
- [ ] Loop test (decorator patched to identity, three steps): no stop runs 3 steps; a stop at step 1
      runs 1, at step 2 runs 2; the summary has a `noise` key for each step that ran.
- [ ] `uv run sct.py pre-commit`. Commit tasks 1-4 as the stage 1 PR.

## Task 5 — stage 2 option

**Files:**
- Modify: the files of task 1, for `perf_noise_stop_during_step`
- Test: `unit_tests/unit/test_perf_gradual_config.py`

## Task 6 — watcher

**Files:**
- Modify: `performance_regression_gradual_grow_throughput.py` (`run_step`, `run_gradual_increase_load`)
- Test: `unit_tests/unit/test_gradual_grow_throughput.py`

**Internals:** `_live_noise_check(now) -> (StepNoise, slow, peer) | None` (one check over
`[now - 300 s, now]`, no thread); `_collect_noise_data(slow, peer, step)` (`perf record -F 99 -g -p <scylla pid> -- sleep 30`
and `perf script | gzip` on both nodes in parallel, downloaded to `<logdir>/perf-noise/<step>/`);
a `threading.Thread` with a stop `threading.Event`, started in `run_step` when the workload is in
the live list and joined in a `finally`; `self._noise_stopped`, which the loop reads to end the run.
Choice of nodes: the slow node is the `*-slow` node with the lowest mean, or for `transient` and
`cluster-wide` the node with the highest cv. The peer is the `ok` node with the highest mean, or
the fastest other node.

- [ ] `_live_noise_check`: clean gives `None`; steady-slow and cluster-wide give the right slow node and peer;
      it queries only the last 5 minutes, so a node that recovered earlier in the step gives no hit.
- [ ] The summary of a killed step has `"stopped_early": true`.
- [ ] On a hit: the collection runs before the kills, `kill()` is called once on each fake queue,
      `_noise_stopped` is set, and a failed collection still kills the queues.
- [ ] `run_step` with killed queues returns `[]` results, the merged `hdr_tags` and `load_window`.
- [ ] The watcher starts only for a listed workload and is joined when `run_step` raises.

## Local proof

Show this test plan and its commands to the user before anything runs.

1. Unit tests:
   `uv run --directory <worktree> pytest unit_tests/unit/test_gradual_grow_throughput.py unit_tests/unit/test_perf_gradual_config.py`.
2. Real data, stage 1: restore the monitor of two archived i8g read runs from the scan, one that
   the scan called `steady-slow` in the unthrottled step and one `clean`, with
   `hydra investigate show-monitor <test-id>`. Run `_query_step_rates` and `classify_step_noise` against it
   with the step windows of the run's Argus latency rows, from a scratch script. The shapes must
   match the scan's. This proves the query, the IP mapping and the trim.
3. Minicloud: `scripts/run-minicloud-test.sh` has a fixed test for each flavor and no perf flavor.
   Start minicloud with it (or `sct.py start-minicloud`) and run
   `sct.py run-test performance_regression_gradual_grow_throughput.PerformanceRegressionPredefinedStepsTest.test_read_gradual_increase_load --backend aws`
   with `test-cases/performance/perf-regression-predefined-throughput-steps.yaml`,
   `configurations/performance/cassandra_stress_gradual_load_steps_small_dataset.yaml`,
   `configurations/minicloud.yaml` and a scratch overlay from the `downscaling-for-minicloud`
   skill (3 DB nodes, 1 loader, a small prepare, 2 steps of 10 min, 12 min for stage 2). On
   1-vCPU guests the shapes are random, so the thresholds fix the outcome:
   - stage 1, run A: thresholds `0.99` → both steps `clean`, two NORMAL events, two Argus rows.
   - stage 1, run B: thresholds `0.0001`, `perf_noise_stop_after_step: [read]` → ERROR after step 1,
     no step 2, normal teardown.
   - stage 1, run C: run B with the monitor's Prometheus stopped in the middle of the run → WARNING `not-classified`, the test goes on.
   - stage 2: thresholds `0.0001`, `perf_noise_stop_during_step: [read]` → a hit at about minute 8,
     files under `perf-noise/` (or a "no perf" warning), c-s killed with a WARNING event, a latency
     row of about 9 min for step 1 in the result file and in Argus, no step 2.

## Rollout

- Stage 1 merges with empty stop lists. Every gradual job reports shapes, and nothing stops.
  After a week, compare the reported shapes with the scan's numbers in `intent.md`.
- Then, when the perf team asks, add `perf_noise_stop_after_step: ["read", "read_disk_only"]` to the
  i8g-tablets jenkinsfile only.
