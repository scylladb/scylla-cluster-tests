# Case: i8g throughput steps, read path

Status: ported, not run. First case of Phase 1 ([spec](../spec.md)).

## Question

The c-s i8g steps job is noisy: its read P99 at the high steps changes by orders
of magnitude from run to run. Does latte, with the same data and rates, show the
same noise? If it does, the noise comes from the cluster or the infrastructure.
If it does not, it comes from the c-s loaders.

## Jobs

| c-s job (v17) | Latte job (v18) | Sub-tests |
|---|---|---|
| `scylla-enterprise-perf-regression-predefined-throughput-steps-i8g-tablets` | `...-i8g-tablets-latte` | read only |
| `scylla-enterprise-perf-regression-predefined-throughput-steps-i8g-vnodes` | `...-i8g-vnodes-latte` | read only |

The latte jobs replace the v17 `latte-perf-regression-predefined-throughput-steps-{tablets,vnodes}`
jobs, which a `_deprecated_jobs.yaml` disables. Mixed, disk-only read and write
come back after the read path passes the switch gate.

## Data layout

Both tools write the same keys and read the same keys:

| Stage | c-s `-pop seq` | latte keys | Per loader |
|---|---|---|---|
| Prepare (CL=ALL) | 1..650,000,004 | 1..650,000,004 | 162.5M |
| Cache warmup (CL=ALL) | 1..20,000,000 | 1..20,000,000 | 5M |
| Read steps (CL=QUORUM) | 1..20,000,000 | 1..20,000,000 | 5M |

`latte_cs_alike.rn` maps a cycle to key `cycle % row_count + offset`, and latte
runs the cycles in `[--start-cycle, --end-cycle)`. The old latte job set both a
cycle range and an offset, so each loader added its offset twice. Its prepare
wrote 4 separate 162.5M chunks, up to key 1.14B, and its reads hit 4 separate
5M slices. The port uses offset 0, an end cycle one above the c-s end, and a
`row_count` above every cycle, so the key is the cycle number.
`unit_tests/unit/test_latte_steps_key_ranges.py` keeps the ranges aligned.

Values are 1 column of 1024 incompressible bytes, and the table has no
compression, as with c-s (`compression = {}` is the c-s default).

Both tools measure latency from the scheduled time of the request, so a loader
or a cluster that falls behind the rate shows up in P99 for both.

## c-s baseline

Source: Argus, all read runs of the c-s jobs, 2026-03-29 to 2026-12-01 (tablets:
78 runs with steps; vnodes: 9). `runs > 3x` counts runs with P99 above 3 times
the median.

### i8g tablets

| Step | Ops/s median | P99 median (ms) | P99 p25 | P99 p75 | P99 p90 | Runs > 3x |
|---|---|---|---|---|---|---|
| 500k | 499,646 | 0.72 | 0.70 | 0.76 | 0.83 | 0 / 78 |
| 900k | 899,458 | 0.99 | 0.96 | 3.12 | 8.00 | 20 / 78 |
| 1.2M | 1,199,246 | 1.30 | 1.22 | 4.22 | 938.90 | 22 / 78 |
| 1.5M | 1,499,134 | 17.28 | 1.99 | 24,662 | 126,400 | 37 / 78 |
| unthrottled | 1,611,034 | 12.96 | 2.73 | 17.09 | 20.15 | 1 / 83 |

### i8g vnodes

| Step | Ops/s median | P99 median (ms) | P99 p25 | P99 p75 | P99 p90 | Runs > 3x |
|---|---|---|---|---|---|---|
| 500k | 499,732 | 0.73 | 0.70 | 0.77 | 0.87 | 0 / 9 |
| 900k | 899,532 | 0.97 | 0.95 | 3.01 | 5.32 | 2 / 9 |
| 1.2M | 1,199,298 | 1.24 | 1.14 | 2.98 | 5.94 | 2 / 9 |
| 1.5M | 1,499,025 | 2.24 | 1.68 | 33,286 | 188,442 | 4 / 9 |
| unthrottled | 1,599,125 | 14.54 | 2.56 | 16.74 | 20.84 | 0 / 9 |

### What the noise looks like

The runs fall in two groups. The group is a property of the whole run, not of
one step:

| Group | Tablets runs | Unthrottled ops/s | Unthrottled P99 | 1.5M step P99 |
|---|---|---|---|---|
| Fast | about half | about 1.7M | 2.5-3 ms | about 2 ms |
| Slow | about half | 1.3M-1.5M | 13-21 ms | 0.1 s to 300 s |

Of the 37 tablets runs with a 1.5M step P99 above 100 ms, 34 also have an
unthrottled P99 of 6 ms or more. In a slow run the cluster delivers about
1.5M ops/s or less, so the 1.5M step is at or above capacity. The requests then
queue behind their schedule and P99 grows for as long as the step runs. The
lower steps stay stable in most slow runs.

The group does not follow the Scylla version: master, release candidates and
releases are in both groups.

## Latte parameters

The rates are the c-s rates, divided by 4 loaders. Threads are 32 per loader
(c7i.8xlarge has 32 vCPUs). Concurrency per thread:

| Step | Rate per loader | c-s P99, fast runs | In flight (x3) | Concurrency |
|---|---|---|---|---|
| 500k | 125,000 | 0.72 ms | 270 | 10 (320) |
| 900k | 225,000 | 0.99 ms | 670 | 24 (768) |
| 1.2M | 300,000 | 1.3 ms | 1,170 | 40 (1,280) |
| 1.5M | 375,000 | 1.8 ms | 2,030 | 64 (2,048) |
| unthrottled | - | - | c-s: 620 threads | 20 (640) |

The unthrottled step starts at the c-s in-flight count. The tuning raises it by
1.5 times for each run, until ops/s grows less than 5 % or loader CPU passes 70 %.

The job uses 32 x 20 for every read step, with the latte options
`--replica-selection least-in-flight --tokio-event-interval 8`
([scylladb/latte#255](https://github.com/scylladb/latte/pull/255)). Without them,
latte stopped at 1.37M: each request waited about 1.3 ms in the client, and more
requests in flight made one shard queue thousands of reads (SCT-1029, builds #9-#13).

First full read run with the options, on the Scylla build of c-s run 1ea44881
(2027.1.0~dev-0.20261130), Argus e6c1aa70:

| Step | latte ops/s | latte P99 | c-s ops/s (1ea44881) |
|---|---|---|---|
| 500k | 500k | 1.17 ms | 500k |
| 900k | 900k | 1.19 ms | 900k |
| 1.2M | 1.20M | 1.64 ms | 1.20M |
| 1.5M | 1.40M (backlog, P99 210 s) | - | 1.50M |
| unthrottled | 1.40M | 3.22 ms | 1.53M |

In the unthrottled step, Scylla was at 93.6 % median reactor load (42 of 45 cores),
30 µs CPU per request, and no shard queued reads. c-s filled all 45 cores at 29.4 µs.

## Steps

The job reaches its final form one change at a time. Each step runs 3 times on
the same Scylla build, on a staging copy of the job, and gets a row below.

| # | Change | Purpose | Result |
|---|---|---|---|
| 1 | Same data and settings as c-s (incompressible values, no table compression, KMS off) | Answer the question: same noise or not | not run |
| 2 | KMS on (remove `disable_kms.yaml`) | Cost of encryption at rest on the read path | not run |
| 3 | Compressible values (`-P repeat_pct=64 -P alphabet_size=40`) and LZ4 table compression | Cost of decompression on the read path | not run |

`repeat_pct=64, alphabet_size=40` saves about 49 % with LZ4 and 65 % with zstd
and a dictionary (latte 0.55 calibration). Step 3 is a different workload from
c-s: from step 3 on, the comparison with c-s is the step 1 result, and the job
gets its own thresholds.

## Switch gate

Not evaluated. For each latte run, record per step: ops/s, P50, P99, loader CPU,
and which group (fast or slow) the run is in by its unthrottled ops/s and P99.
Latte passes the noise question when its 3 runs all land in one group, and its
P99 IQR per step is no worse than the c-s fast-run IQR.

## Open items

- The c-s thresholds file `latency-decorator-error-thresholds-steps-ent-i8g-tablets.yaml`
  uses read step keys 150k..700k, which are not the job's rates (500k..1.5M), so
  all read steps use the default threshold. Not fixed here.
- Loader CPU is not in the Argus results; it comes from the monitoring snapshot.
