# Report per-node request-rate noise in the gradual-throughput perf test

**Jira:** SCT-1768

**Status:** draft

## Overview

After each step, the gradual-throughput test reads the per-node request rate of the step from the
monitor's Prometheus. A pure classifier names the shape of the step and tags each node. The test
publishes one event and one Argus row for each step. If the step's workload is in an opt-in
list and the shape is not clean, the test stops and skips the remaining steps. In stage 2, a watcher
runs the same classifier during the step. On a hit it collects data from the slow node and a
healthy peer, kills the step's stress threads and ends the test the same way.

## Constraints

- The latency results of a step, also of a step the watcher stops early, reach Argus as they do today.
- One job config runs read, read_disk_only, mixed and write. The stop must be selectable per workload.
- A step can finish without a monitor (`prometheus_db` is `None`), or with a Prometheus that does not answer.
- The step loop sees only the decorated call, whose duration includes the decorator's HDR and
  screenshot collection. The decorator does not return its own window. The noise check must use
  only the window in which the load ran.
- Stage 2 must judge the node as it is now: data collected after the slow episode ended explains nothing.

## Design

Components:

- **Classifier**: a pure function. It takes per-node rate samples and the two thresholds, and gives
  back a `StepNoise`, or `None` when there is too little data.
- **Step reporter**: a method of the test. It queries, classifies, publishes, sends the Argus row
  and decides whether to stop. It never raises.
- **Step loop**: `run_gradual_increase_load`. It gets the load window from `run_step` and calls the reporter.
  When the reporter returns "stop", it ends the loop.
- **Watcher** (stage 2): a thread that runs during `run_step` only when the workload is in the
  live list.

Stage 1, after each step:

```mermaid
sequenceDiagram
    participant L as Step loop
    participant S as run_step (in latency decorator)
    participant R as Step reporter
    participant P as Prometheus (monitor)
    participant A as Argus
    L->>S: run the step
    S-->>L: results, hdr_tags, load_window
    L->>R: workload, step, load_window
    R->>P: rate by instance, window trimmed 120 s at both ends, 30 s step
    P-->>R: samples per node
    R->>R: classify
    R->>A: PerfStepNoiseEvent + "<workload> - per-node noise" row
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
    W->>W: not clean: publish PerfStepNoiseEvent (ERROR, message "live: ...")
    W->>N: flame graph data, perf stat (parallel, about 60 s)
    W->>Q: kill()
    Q-->>S: results return (killed loaders give no summary)
    S-->>S: return results, hdr_tags, load_window, stopped_early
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

Failure behavior:

| Condition | Behavior |
|---|---|
| No monitor, the Prometheus query fails, or the step is shorter than 240 s | WARNING event `shape=not-classified` with the reason, the test goes on |
| No nodes, a node with fewer than 4 samples, or zero load on every node | Same as above (the classifier returns `None`) |
| A node served nothing during the step | Tagged `steady-slow` with cv 0 |
| An `instance` IP that is not in the cluster (a node replaced during the step) | Kept under its IP, not dropped |
| The Argus submit fails | Warning in the log, the event and the stop decision stand |
| The workload is listed and the shape is not clean | ERROR event, the loop ends before the post-step wait, the summary file is still written, teardown follows `post_behavior_*` |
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
    shape: str     # clean | steady-slow | transient | cluster-wide | not-classified
    message: str   # "node-1=ok(+0.0%, cv 1.1%) node-3=steady-slow(-27.1%, cv 1.2%) ..."
                   # stage 2 prefixes it with "live: " and names the slow node and the peer
```

```python
class PerfStepNoiseResult(StaticGenericResultTable):  # sdcm/argus_results.py
    # name: "<workload> - per-node noise", one row per step (row = step name)
    # columns: shape (TEXT), slow nodes (TEXT), wobbly nodes (TEXT), spread (FLOAT, %), max cv (FLOAT, %)
```

`result_gradual_increase.log`, one more key in each step:

```json
"noise": {"shape": "steady-slow", "tags": {"node-1": "ok", "node-3": "steady-slow"}, "spread_pct": 27.1, "max_cv_pct": 1.2}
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
    tags: dict[str, str]        # node -> ok | steady-slow | wobbly | wobbly-slow
    means: dict[str, float]
    cvs: dict[str, float]
    spread: float               # (fastest - slowest) / fastest mean
    max_cv: float

def classify_step_noise(
    rates: dict[str, list[float]], slow_threshold: float, wobble_threshold: float
) -> StepNoise | None: ...

# run_step keeps its two-part return. The second part gets one more key:
# (results, {"hdr_tags": [...], "load_window": (load_start, load_end)})
```

## Risks

| Risk | Response |
|---|---|
| The thresholds were tuned on i8g read runs and do not fit other instance types | Both are options. The reports of the first week show which overlays need other values |
| With the stop on, most i8g read runs stop in the unthrottled step until the cause is fixed | Both stops are off by default. A job turns the stop on only when the perf team asks |
| Stage 2 fires on the first non-clean check, and one short dip can stop a healthy step | The 5-minute window holds 10 samples, so one 30 s dip moves cv little. Add "two hits in a row" if staging shows false hits |
| The `perf` binary is missing on the DB node image | Collection logs a warning for that node, the stop goes on |

## Deferred work

- `perf stat` counters in the stage 2 collection depend on SCT-1750. The collection step has room
  for them, and stage 2 adds them if SCT-1750 merges first.

## Decisions

- Two stages, each its own PR: stage 1 (after-step report and stop), then stage 2 (live detection). Stage 1 is useful alone. (spec)
- The stops are lists of workloads, not booleans, so one job can stop read and report write and mixed. (spec)
- Classification and reporting are always on, for every sub-test. Only the stops are opt-in. (spec)
- The classification has its own Argus table, sent by the test. The latency row is sent inside the decorator before the step is classified, and the decorator does not change. (spec)
- One event class, with severity by outcome: NORMAL report, WARNING not classified, ERROR stop. Events of this class are easy to filter across runs. (spec)
- The noise window comes from `run_step` (when the load ran), because the decorator does not return its own window. (review)
- Stage 2 ends the load with `kill()` on the step's own stress threads, so the decorator still measures and reports the shortened step. Every stress tool already reports exit 137 as a WARNING. (review)
- Stage 2 judges the last 5 minutes, not the step so far, so a hit means the node is slow when the data is collected. The after-step check keeps the whole step. (review)
- The 2-minute trim, the 30 s sample step, minute 8 and the 5-minute live window are constants. They come from the scan and do not change. (spec)
- Flame graph data is `perf record` of the Scylla process for 30 s, collected as `perf script` output. The graph is drawn offline. (spec)
- Split stage 2 into its own flow directory before its PR. (open)
