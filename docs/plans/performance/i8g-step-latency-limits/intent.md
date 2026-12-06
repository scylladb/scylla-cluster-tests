# Latency limits for the i8g predefined throughput steps

**Jira:** SCT-291

## Problem

The i8g predefined throughput steps jobs check each throttled step against
the 10 ms P99 default, not against a limit for i8g.

The jobs run the steps of
`configurations/performance/cassandra_stress_gradual_load_steps_i8g.yaml`:

- read: 500000, 900000, 1200000, 1500000
- mixed: 250000, 480000, 600000, 750000
- read_disk_only: 110000, 220000, 330000, 400000
- write: 350000, 600000

The thresholds file of the tablets job,
`configurations/performance/latency-decorator-error-thresholds-steps-ent-i8g-tablets.yaml`,
is a copy of the i4i tablets file. Commit db9425d6e changed only its
`Throughput` limits. Its step keys are still the i4i steps:

- read: 150000, 300000, 450000, 600000, 700000
- mixed: 50000, 150000, 300000
- read_disk_only: 80000, 165000, 250000, 300000
- write: no throttled step, only `unthrottled`

`send_result_to_argus()` in `sdcm/argus_results.py` merges the `default`
limits with the limits of the step name. The step name is the step rate
(`cycle_name` in `performance_regression_gradual_grow_throughput.py`). No i8g
step name is a key of the file. Thus each throttled i8g step gets the
`default` limits of `defaults/test_default.yaml`: P99 10 ms.

The vnodes job uses the i4i vnodes file,
`configurations/performance/latency-decorator-error-thresholds-steps-ent-vnodes.yaml`.
It has the same step key mismatch. Its `Throughput` limits are also the i4i
limits.

The i4i files allow 40 ms and 50 ms at their two highest read steps. The
1500000 op/s step is about 84% of the unthrottled i8g read rate. The Argus
history of the i8g jobs shows if 17.87 ms is a normal P99 at this step.

## Who it affects

- `scylla-enterprise-perf-regression-predefined-throughput-steps-i8g-tablets`
- `scylla-enterprise-perf-regression-predefined-throughput-steps-i8g-vnodes`
- The triage of their Argus results.

## Evidence

[Argus run](https://argus.scylladb.com/tests/scylla-cluster-tests/d943478b-6c2d-4989-ba72-8aa70c88e0c2):
`test_read_gradual_increase_load` (tablets, 2027.1.0~dev) failed the
1500000 op/s step with client P99 17.87 ms against the limit 10 ms.

Triage linked the run to SCYLLADB-3195. That issue is a vnodes run with a
client P99 of 40 s from the read admission queue of one node. A P99 of
17.87 ms is not that symptom.

## Definition of done

1. For each i8g job, put the latency limits in a thresholds file of that job.
2. In each file, use the step rates of the i8g steps file as the step keys.
3. Remove each step key that no i8g step uses.
4. Set each P99 limit from the Argus history of the i8g job.
5. Set the `Throughput` limits of the vnodes job from its Argus history.
6. Point the i8g vnodes jenkinsfile to its new file.
7. Remove this plan in the commit of the fix.

After the fix, a P99 limit of each throttled i8g step comes from the file of
its job, not from `default`.

## Out of scope

- A change of the i8g steps, the step duration or the instance type.
- The Scylla latency at the 1500000 op/s step, and SCYLLADB-3195.
- The i4i thresholds files.
