# Report per-node request-rate noise in the gradual-throughput perf test

**Jira:** SCT-1768

## Problem

Near reactor saturation, one DB node of the gradual-throughput perf test often falls 25-30% behind
its peers, or its request rate wobbles over the step. The test does not see this. The run passes,
its latency and throughput numbers go to Argus, and nobody is told that one node held the cluster
back during the step.

The noise is visible only when somebody opens the per-node graph in Grafana. Then the load is gone
and the slow node can no longer be examined. A latency regression and a noisy node look the same
in Argus, so each noisy run costs time to triage, and the cause of the slow node is still unknown.

## Who it affects

- `performance_regression_gradual_grow_throughput.PerformanceRegressionPredefinedStepsTest`, all
  its sub-tests: read, read_disk_only, write, mixed and dual_engine_mixed.
- First of all the job `scylla-enterprise-perf-regression-predefined-throughput-steps-i8g-tablets`,
  where the scan was done, and the other predefined-throughput-steps jobs.
- The perf team, which triages these runs, and the Scylla developers who look for the cause of the
  slow node (SCT-1751).

## Evidence

A scan of 230 archived runs of `scylla-enterprise-perf-regression-predefined-throughput-steps-i8g-tablets`.
Report: https://claude.ai/artifact/94t8PEgE47rTtcA1DPURq7

The scan used this classifier on the per-node request rate of each step, from the monitor's
Prometheus, with 30-second samples and 2 minutes trimmed at both ends of the step:

```
sum by(instance)(rate(scylla_transport_requests_served[1m]))
```

- slow: the node's mean rate is more than 10% below the fastest node's.
- wobbly: stddev / mean of the node's rate is above 3%.
- step shape: `cluster-wide` when every node wobbles, else `transient` when some nodes wobble,
  else `steady-slow` when a node is slow with a flat line, else `clean`.

Steps that are not clean, per test (runs with all steps only):

| Test | Step | Measured load (K op/s) | Reactor util % | Not clean | Shapes |
|---|---|---|---|---|---|
| read | 1200K | 1200 | 94.9 | 7 of 54 (13%) | clean 47, cluster-wide 5, transient 2 |
| read | 1500K | 1500 | 99.1 | 20 of 54 (37%) | clean 34, transient 11, cluster-wide 8, steady-slow 1 |
| read | unthrottled | 1609 | 99.6 | 39 of 54 (72%) | transient 24, clean 15, steady-slow 8, cluster-wide 7 |
| read_disk_only | unthrottled | 534 | 97.3 | 49 of 49 (100%) | cluster-wide 23, transient 21, steady-slow 5 |
| mixed | 750K | 750 | 90.7 | 16 of 55 (29%) | clean 39, cluster-wide 7, transient 5, steady-slow 4 |
| mixed | unthrottled | 888 | 97.4 | 55 of 55 (100%) | cluster-wide 51, transient 3, steady-slow 1 |
| write | 600K | 600 | 91.6 | 20 of 56 (36%) | clean 36, cluster-wide 9, transient 9, steady-slow 2 |
| write | unthrottled | 709 | 98.3 | 56 of 56 (100%) | cluster-wide 50, transient 6 |

The steps at low load are almost always clean (the read steps at 500K and 900K: 105 of 108 clean). In write and
mixed steps, compaction makes the rate wobble for a legitimate reason.

## Definition of done

1. Every step of every gradual-throughput sub-test reports its shape and the tag of each node
   (`ok`, `steady-slow`, `wobbly`, `wobbly-slow`), as an SCT event and in the Argus results of
   the run.
2. The classifier has unit tests with fixed inputs for the `clean`, `steady-slow`, `transient` and
   `cluster-wide` shapes.
3. The 10% and 3% limits are configuration options. They were tuned on i8g read runs, and other
   instance types can need other values.
4. A failed Prometheus query, or a step with too little data, does not fail the test: the step is
   reported as not classified.
5. Behind an option that is off by default, and per workload, a step that is not clean ends the
   test with an error event and skips the remaining steps. The stop can be on for the read tests
   and off for write and mixed in the same job.
6. Behind a second option that is off by default, a node that goes slow during a step is detected
   within a few minutes. Data is collected from that node and from a healthy peer while the load
   still runs (a flame graph, and `perf stat` when SCT-1750 is available). Then the load stops and
   the test ends. The latency results of the shortened step still reach Argus.
7. With both options off, the test behaves as today, apart from the new event and result fields.

## Out of scope

- Finding and fixing the cause of the slow node (SCT-1751).
- Turning the stop on in a job. That is a one-line change in a jenkinsfile, made when the perf team asks.
- Thresholds for steps that compact (write and mixed). They report only.
- The other signals of the scan (reactor utilization, queued reads, CPU per request).
- Any change to `latency_calculator_decorator` or to the existing latency tables in Argus.
