# Report per-node request-rate noise in the gradual-throughput perf test

**Jira:** SCT-1768

**Status:** draft

## Overview

After each step, the gradual-throughput test reads the per-node request rate of the step from the
monitor's Prometheus. A pure classifier names the shape of the step and tags each node. The test
publishes one event for each step, and adds the noise as columns of the step's own latency row in
Argus. If the step's workload is in an opt-in
list and the shape is neither `clean` nor `slow-start`, the test stops and skips the remaining steps. In stage 2, a watcher
runs the same classifier during the step. On a hit it collects data from the slow node and a
healthy peer, kills the step's stress threads and ends the test the same way.

## Constraints

- The latency results of a step, also of a step the watcher stops early, reach Argus as they do today.
- One job config runs read, read_disk_only, mixed and write. The stop must be selectable per workload.
- A step can finish without a monitor (`prometheus_db` is `None`), or with a Prometheus that does not answer.
- The decorated call's duration includes the decorator's HDR and screenshot collection. The noise
  check must use only the window in which the load ran.
- Latency tables of other tests keep their columns.
- Stage 2 must judge the node as it is now: data collected after the slow episode ended explains nothing.

## Design

Components:

- **Classifier**: a pure function. It takes per-node rate samples and the two thresholds, and gives
  back a `StepNoise`, or `None` when there is too little data.
- **Step classification**: in `run_step`, after the load. It queries and classifies the load
  window and returns the result with the Argus columns. It never raises.
- **Latency decorator**: it adds the columns that `run_step` returns to the step's latency row.
- **Step reporter**: a method of the test. It publishes the event and decides whether to stop.
- **Step loop**: `run_gradual_increase_load`. It hands the step's classification to the reporter.
  When the reporter returns "stop", it ends the loop.
- **Watcher** (stage 2): a thread that runs during `run_step` only when the workload is in the
  live list.

Stage 1, after each step:

```mermaid
sequenceDiagram
    participant L as Step loop
    participant D as Latency decorator
    participant S as run_step
    participant P as Prometheus (monitor)
    participant A as Argus
    participant R as Step reporter
    L->>D: run the step
    D->>S: run the step
    S->>P: rate by instance, load window trimmed 120 s at both ends, 30 s step
    P-->>S: samples per node
    S->>S: classify
    S-->>D: results, hdr_tags, noise, argus_columns
    D->>A: "<workload> - <step> - latencies" row, with the noise columns
    D-->>L: results, hdr_tags, noise, argus_columns
    L->>R: workload, step, noise
    R->>R: PerfStepNoiseEvent
    R-->>L: summary, stop
    L->>L: stop? end the loop, skip the remaining steps
```

Stage 2, during a step:

```mermaid
sequenceDiagram
    participant S as run_step
    participant W as Watcher
    participant P as Prometheus
    participant N as Slow node and healthy peer
    participant Q as Step's stress threads
    S->>Q: start
    S->>W: start (workload in live list)
    loop every 60 s from minute 8
        W->>P: rate by instance, the last 5 min (now - 300 s .. now)
        W->>W: classify
    end
    W->>P: not clean: confirm over the last 2 min (now - 120 s .. now)
    W->>W: the slow node is not ok there either, else no hit
    W->>W: publish PerfStepNoiseEvent (ERROR, message "live: ...")
    W->>N: flame graph data, perf stat (parallel, about 60 s)
    W->>Q: kill()
    Q-->>S: results return (killed loaders give no summary)
    S-->>S: return results, hdr_tags, noise, argus_columns, stopped_early
    Note over S: the decorator measures the shortened step and sends it to Argus
```

The classification rules:

```mermaid
flowchart TD
    A["node mean < (1 - slow) x fastest mean"] -->|slow| T
    B["node pstdev / mean > wobble"] -->|wobbly| T
    T["tag: ok, steady-slow, wobbly, wobbly-slow"] --> C{"every node wobbly?"}
    C -->|yes| CW[cluster-wide]
    C -->|no| D{any node wobbly?}
    D -->|yes| TR[transient]
    D -->|no| E{any node slow?}
    E -->|yes| SS[steady-slow]
    E -->|no| CL[clean]
```

A slow start: on a long enough step, a node that is behind only at the start of the judged window
is tagged `slow-start` and left out of the shape. Its own tag is not `ok` over the whole window,
but it is `ok` over the tail.

```mermaid
flowchart TD
    W["judged window, at least 36 samples (18 min)?"] -->|no| K[tags as above]
    W -->|yes| H["head: first 12 samples (6 min), tail: the rest"]
    H --> N{"node not ok over the window, ok over the tail?<br/>(tail tags: slow against the fastest tail mean, wobble over the tail)"}
    N -->|yes| SS2[node tag: slow-start]
    N -->|no| K
    SS2 --> S{"shape of the other nodes, as above"}
    K --> S
    S -->|clean, or no other node| ST[shape: slow-start]
    S -->|any other| O[that shape]
```

The shape is `slow-start` only when one node or more is `slow-start` and the others are `ok`. A
`slow-start` node next to a node that is still noisy in the tail gives that node's shape, and both
are listed in `noisy nodes`. The rule is per node, so it is the same at every load. A step whose
judged window is shorter than 18 minutes (a step under 22 minutes) has no split and no `slow-start`:
a shorter head would hide real noise.

Failure behavior:

| Condition | Behavior |
|---|---|
| No monitor, the Prometheus query fails, or the step is shorter than 240 s | WARNING event `shape=not-classified` with the reason, the test goes on |
| No nodes, a node with fewer than 4 samples, or zero load on every node | Same as above (the classifier returns `None`) |
| A node of the cluster has no rate series at all (its scrape failed for the whole step) | Same as the first row, the reason names the node: a step classified without it could be `clean` |
| A node served nothing during the step | Tagged `steady-slow` with cv 0 |
| An `instance` IP that is not in the cluster (a node replaced during the step) | Kept under its IP, not dropped |
| The Argus submit fails | As for any latency row today: the decorator reports it, the event and the stop decision stand |
| The workload is listed and the shape is neither `clean` nor `slow-start` | ERROR event, the loop ends before the post-step wait, the summary file is still written, teardown follows `post_behavior_*` |
| Stage 2: the data collection fails | Warning in the log, the stress threads are still killed |

## Contracts

### Configuration

```python
# sdcm/sct_config/mixins/performance.py, PerformanceConfigMixin
perf_noise_slow_threshold: float = SctField(gt=0, lt=1, description="...")
perf_noise_wobble_threshold: float = SctField(gt=0, lt=1, description="...")
perf_noise_stop_after_step: StringOrList = SctField(description="...")
perf_noise_stop_during_step: StringOrList = SctField(description="...")  # stage 2
```

```yaml
# defaults/test_default.yaml
perf_noise_slow_threshold: 0.10
perf_noise_wobble_threshold: 0.03
perf_noise_stop_after_step: []
perf_noise_stop_during_step: []   # stage 2
```

Each name in the two stop lists must be a key of `perf_gradual_throttle_steps`. A configuration with an
unknown name fails its verification.

### Inputs

```
GET <monitor>:9090/api/v1/query_range
    query=sum by(instance)(rate(scylla_transport_requests_served[1m]))
    start=<load start + 120>  end=<load end - 120>  step=30
# fields: data.result[].metric.instance (node IP), data.result[].values[][1]
```

### Outputs

```python
class PerfStepNoiseEvent(InformationalEvent):  # sdcm/sct_events/system.py, default NORMAL
    step: str      # step name, as in the latency tables: "100000", "unthrottled", ...
    shape: str     # clean | slow-start | steady-slow | transient | cluster-wide | not-classified
    message: str   # "node-1=ok(+0.0% vs fastest, wobble 1.1%) node-3=steady-slow(-27.1% vs fastest, wobble 1.2%) ..."
                   # stage 2 prefixes it with "live: " and names the slow node and the peer
# defaults/severities.yaml: "PerfStepNoiseEvent: ERROR". The value is a cap, and the stop event is ERROR.
```

Columns added to the row that holds the step's `duration` and screenshots: the step's row of
`"<workload> - <step> - latencies"`, or, when the step has more than two HDR tags, the row of
`"<workload> - <step> - Summary latencies"`. A read or write step with exactly two HDR tags has no
such row, so its noise is only in the event and the summary file, as its `duration` is today. The
gradual jobs give one tag per read or write step. A step that is not classified has only `noise` and
`noisy nodes`, which holds the reason, such as `no monitor to query`.

| Column | Type | Unit | Value |
|---|---|---|---|
| `noise` | TEXT | | the shape, or `not-classified` |
| `noisy nodes` | TEXT | | every node that is not `ok`, with its tag: `node-1 slow-start, node-2 wobbly, node-3 steady-slow` |
| `slowest node gap` | FLOAT | `% below fastest node` | how far the slowest node's mean rate is below the fastest node's |
| `worst node wobble` | FLOAT | `% stddev/mean` | the highest stddev/mean of a node's rate over the step |

`result_gradual_increase.log`, one more key in each step:

```json
"noise": {"shape": "steady-slow", "tags": {"node-1": "ok", "node-3": "steady-slow"}, "slowest_node_gap_pct": 27.1, "worst_node_wobble_pct": 1.2}
```

A step that stage 2 killed has no c-s summary, so its `ops_rate` is 0. The step entry also gets
`"stopped_early": true`, so nobody reads that 0 as a throughput.

Stage 2 files: `<logdir>/perf-noise/<step>/<node>.perf-script.gz` on a hit.

### Module API

```python
# performance_regression_gradual_grow_throughput.py
@dataclass
class StepNoise:
    shape: str
    tags: dict[str, str]        # node -> ok | slow-start | steady-slow | wobbly | wobbly-slow
    means: dict[str, float]     # over the whole judged window, like cvs, spread and max_cv
    cvs: dict[str, float]
    spread: float               # (fastest - slowest) / fastest mean: the "slowest node gap"
    max_cv: float               # the "worst node wobble"

def classify_step_noise(
    rates: dict[str, list[float]], slow_threshold: float, wobble_threshold: float
) -> StepNoise | None: ...

def noise_argus_columns(noise: StepNoise | str) -> dict[str, tuple[str, str | float]]: ...
# {column: (unit, value)}; a str is the reason the step is not classified

# run_step keeps its two-part return. The second part gets two more keys:
# (results, {"hdr_tags": [...], "noise": StepNoise | str, "argus_columns": {...}})
# sdcm/utils/decorators.py: the latency decorator passes "argus_columns" of the value the decorated
# call returns to send_result_to_argus, which adds them to the row. Other callers return none.
```

## Risks

| Risk | Response |
|---|---|
| The thresholds were tuned on i8g read runs and do not fit other instance types | Both are options. The reports of the first week show which overlays need other values |
| With the stop on, most i8g read runs stop in the unthrottled step until the cause is fixed | Both stops are off by default. A job turns the stop on only when the perf team asks |
| Stage 2 fires on the first non-clean check, and one short dip can stop a healthy step | The 5-minute window holds 10 samples, so one 30 s dip moves cv little. Add "two hits in a row" if staging shows false hits |
| The `perf` binary is missing on the DB node image | Collection logs a warning for that node, the stop goes on |

## Deferred work

None

## Decisions

- Two stages, each its own PR: stage 1 (after-step report and stop), then stage 2 (live detection). Stage 1 is useful alone. (spec)
- The stops are lists of workloads, not booleans, so one job can stop read and report write and mixed. (spec)
- Classification and reporting are always on, for every sub-test. Only the stops are opt-in. (spec)
- The classification goes into the step's own latency row, not a table of its own: one place to read a step. So `run_step` classifies before it returns, and the decorator adds the columns it returns. (review)
- The columns say what they measure: `slowest node gap` (`% below fastest node`) and `worst node wobble` (`% stddev/mean`), not `spread` and `max cv`. (review)
- One event class, with severity by outcome: NORMAL report, WARNING not classified, ERROR stop. Events of this class are easy to filter across runs. (spec)
- The noise window is the load's own window in `run_step`, because the columns must be ready when the decorator sends the row, and the decorator's own window exists only after `run_step` returns. (review)
- Stage 2 ends the load with `kill()` on the step's own stress threads, so the decorator still measures and reports the shortened step. Every stress tool already reports exit 137 as a WARNING. (review)
- Stage 2 judges the last 5 minutes, not the step so far, so a hit means the node is slow when the data is collected. The after-step check keeps the whole step. (review)
- A stage 2 hit also needs the slow node not `ok` over the last 2 minutes (4 samples, the classifier's minimum), so no data is collected from a node that already recovered. (review)
- A step is classified only when every node of the cluster has a rate series. A node with none would leave the step `clean` without it. (review)
- Stage 2 collects `perf stat` with the per-node code of SCT-1750 (merged), next to the flame graph data. (spec)
- The 2-minute trim, the 30 s sample step, the 6-minute slow-start head, minute 8 and the 5-minute live window are constants. They come from the scan and do not change. (spec)
- Flame graph data is `perf record` of the Scylla process for 30 s, collected as `perf script` output. The graph is drawn offline. (spec)
- A node that is behind only in the first 6 minutes of the judged window is `slow-start`, and a step whose only noisy nodes are `slow-start` never stops the test. On the unthrottled read step of the 17 runs that are clean up to 1.5M, it turned the 2 runs a person called "slow start" (f994daf2, 73c9b192: one node at about 400K for 3-5 minutes of the window) into `slow-start`, and kept the 15 called "real" `transient`. 6 minutes covers the longest lag seen (about 5.5 minutes). (review)
- Stage 2 can see a slow start: its first window (minutes 3 to 8) overlaps the head, and 73c9b192 would hit there. Either start the live checks at minute 13, or apply the head rule to the step so far. Decide in the stage 2 PR. (open)
- Split stage 2 into its own flow directory before its PR. (open)
