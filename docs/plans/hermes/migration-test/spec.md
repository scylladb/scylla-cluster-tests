# Hermes migration test

**Jira:** SCT-1330

**Status:** draft

## Overview

A new test, `hermes_test.py:HermesMigrationTest`, runs a Hermes migration on a `mixed_scylla`
setup: the oracle cluster is the origin, the cluster under test is the target.
A new module, `sdcm/hermes/`, runs Hermes from the private `scylladb/scylla-hermes` image
on a loader that latte also uses, and drives its CLI.
The test follows Hermes's recommended rollout, with nemesis on each cluster.
It fails on any mismatch that Hermes's two-way check finds, and on writes Hermes could not record.

## Constraints

- **The image is private.** The Hermes license allows no distribution, so the image is on
  Docker Hub as a private repo. A Hermes release builds and pushes it
  ([scylladb/scylla-hermes#415](https://github.com/scylladb/scylla-hermes/pull/415)).
  SCT can't pull Hermes before the first release after that.
- **Client limits.** Hermes speaks CQL protocol v4 only, with no compression.
- **Write times.** Hermes stamps each write with its host's clock, so the loader clock must be
  synced.
- **Data model limits.** No counters. LWT needs `lwt_dual_write: true`.
  No TTL on non-frozen collections. The schema shows counters, but not a TTL in a write:
  the test's workloads write no TTL to non-frozen collections.
- **Schema copy.** `create-schema` copies keyspaces, types and tables. It creates no indexes and no
  views, and it runs before the proxy starts.
- **Two DB clusters at most.** SCT provisions no more today, so the test has one target.
- **No new VM type.** Hermes shares a loader with latte. The test case picks an instance type
  that fits both.
- **No cloud-provider code.** The module uses only the loader and the cluster objects.
- **latte is the latest release.** The Hermes authors run their load through Hermes with latte.

## Design

```mermaid
sequenceDiagram
    participant T as Test
    participant L as latte
    participant H as Hermes (loader)
    participant O as Origin (oracle cluster)
    participant G as Target (cluster under test)
    participant N as Nemesis threads
    T->>L: preload the "old" data
    L->>O: writes, latte's schema with them
    T->>O: schema check (system_schema)
    T->>H: create-schema, then start the proxy, wait for /health
    H->>G: keyspaces, types, tables
    T->>L: start the live load through Hermes
    L->>H: reads and writes
    H->>O: every request (authoritative)
    H->>G: every write
    T->>N: start the threads of each cluster
    T->>H: migrate --skip-errors, then --retry-failed until no range failed
    T->>N: stop, at the later of the copy's end and the nemesis duration
    T->>H: replay-failed, then the two-way check (live load still on)
    T->>H: read_from the target, reload
    T->>L: stop the load after the read-switch duration
    T->>T: verdict, Argus
```

| Component | Role |
|---|---|
| Hermes module, `sdcm/hermes/` | Owns all Hermes logic: the config, the container, the CLI, the verdict. The test, the options and the stress tools only call it |
| Registry login | Loaders log in to Docker Hub before the pull, with a KeyStore credential that can read `scylladb/scylla-hermes` |
| Stress-thread base | Connects a tool to the module's endpoint instead of a DB node. A tool declares the driver settings Hermes needs; a tool without them is refused |
| latte thread | Declares protocol v4 and no compression |
| Monitoring | SCT's Prometheus scrapes Hermes's `metrics_addr`. Hermes's dashboard ([`scylla-hermes.json`][dashboard]) goes into the run's Grafana |
| Hermes test and test case | The flow above, on `mixed_scylla` |
| Nemesis per DB cluster | A separate change: [nemesis-per-db-cluster](../nemesis-per-db-cluster/spec.md). The test case gives a list for each cluster |
| Jenkins job and docs | `test_metadata`, the job, and `docs/hermes.md`: what the test checks, how to run it, how to bump the Hermes version |

[dashboard]: https://github.com/scylladb/scylla-hermes/blob/v26.11.4/examples/monitoring/grafana/scylla-hermes.json

### Nemesis duration

The nemeses run from the start of the live load for `hermes.nemesis_duration` minutes.
The test also waits for the copy, so the threads stop at the later of the two.
The test case sets the duration to fit a full cycle of its longest list.
With a short copy, the live load and the nemeses go on alone, as in production after the copy.

### Nemesis lists

Each group comes from a production case in the Hermes docs:

| Group | Clusters | Nemeses | Production case in the Hermes docs |
|-------|----------|---------|------------------------------------|
| Node down | origin, target | `StopStartMonkey`, `ScyllaKillMonkey`, `HardRebootNodeMonkey`, `StopWaitStartMonkey` (target only) | A target node down under load, then replay; `migrate` through a source node restart ([real-cluster-tests.md][real], [TEST_SCENARIOS.md][scenarios] 2.3) |
| Rolling restart | origin, target | `ClusterRollingRestart` | A rolling upgrade; a rolling restart during `migrate` ([error-handling.md][errors], [real-cluster-tests.md][real]) |
| Network loss | origin, target | `BlockNetworkMonkey` (needs `extra_network_interface: true`) | A network partition between the proxy and a cluster; real packet loss ([error-handling.md][errors], [real-cluster-tests.md][real]) |
| Node replace and bootstrap | target | `NodeTerminateAndReplace`, `GrowShrinkClusterNemesis`, `DecommissionMonkey`, `TerminateAndRemoveNodeMonkey` | A target node replaced; a target busy bootstrapping ([error-handling.md][errors]) |
| Tablet moves | target | `SplitMergeTabletsWithAlter` (tablets only) | Tablet migration during traffic ([real-cluster-tests.md][real]) |
| Compaction and repair | target | `MajorCompactionMonkey`, `RestartThenRepairNodeMonkey` | A target busy with compaction or repair ([error-handling.md][errors]) |

[real]: https://github.com/scylladb/scylla-hermes/blob/v26.11.4/docs/real-cluster-tests.md
[scenarios]: https://github.com/scylladb/scylla-hermes/blob/v26.11.4/TEST_SCENARIOS.md
[errors]: https://github.com/scylladb/scylla-hermes/blob/v26.11.4/docs/error-handling.md

The test case names the nemeses of each cluster in its selector, from these lists.
The lists are static, so they get no new nemesis flag or group.

A nemesis that doesn't apply skips itself: `BlockNetworkMonkey` without
`extra_network_interface`, `SplitMergeTabletsWithAlter` without tablets.

The other nemeses are left out. Most of them match no production case.
These would fail the run with a false mismatch, because they change one cluster alone:
- deletes and truncates (the `delete_rows` flag);
- schema and table-property changes (the `schema_changes` and `modify_table` flags);
- data loaded straight into one cluster: `RefreshMonkey`, `RefreshBigMonkey`,
  `LoadAndStreamMonkey`, `MgmtRestore`.

### Failure behavior

| Condition | Behavior |
|---|---|
| The image pull or the login fails | The setup fails |
| `/health` doesn't answer `ok` in time | The setup fails, with the Hermes log collected |
| The origin's schema has a counter table | The test stops before the proxy starts |
| A range of `migrate` still fails after the last `--retry-failed` run | `Critical` event |
| The two-way check reports `MISSING`, `VALUE_MISMATCH`, `EXTRA_ON_TARGET` or `NULL_ON_ORIGIN` | `Critical` event, with the count per target |
| `scylla_hermes_failed_txn_log_dropped_total` rises above 0 | `Critical` event: a divergence nobody can replay |
| `scylla_hermes_clock_synchronized` is 0 | `Error` event: write times from an unsynced clock |
| latte reports client errors after the read switch | `Critical` event |
| Any Hermes command exits non-zero | `Critical` event, with its output |

### Order of work

| # | Change | Needs |
|---|---|---|
| 0 | Outside SCT: the release workflow (scylladb/scylla-hermes#415), its two Docker Hub secrets, and a Hermes release | — |
| 1 | Registry login, if SCT's Docker Hub account can't read the private repo | 0 |
| 2 | The module (start, stop, endpoint, logs), latte through it, the monitoring, an integration test on the Docker backend with an origin and two targets | 0, 1 |
| 3 | The schema copy, the copy, the verdict, the read switch, the options, the test, the job and the docs | 2, nemesis-per-db-cluster |

[nemesis-per-db-cluster](../nemesis-per-db-cluster/spec.md) needs no Hermes, so it can start now.

## Contracts

### Configuration

```yaml
# defaults/docker_images/hermes/values_hermes.yaml
hermes:
  image: scylladb/scylla-hermes:26.11.4
```

The test options are a `hermes` section, as the `agent` section is:

```python
class HermesConfig(ConfigSection):
    """Settings of the Hermes migration test."""

    nemesis_duration: int | None = SctField(
        description="Minutes the nemesis threads run, from the start of the live load. "
        "The threads stop at the later of this and the end of the copy.",
    )
    read_switch_duration: int | None = SctField(
        description="Minutes the live load runs after the reads move to the target.",
    )
    config: dict | None = SctField(
        description="Keys merged into the Hermes config the module builds, e.g. {'proxy': {'lwt_dual_write': True}}.",
    )
```

```yaml
# defaults/test_default.yaml
hermes:
  nemesis_duration: 0
  read_switch_duration: 30
  config: {}
```

The image file above feeds only the image lookup of the stress tools, so its `hermes` key
doesn't clash with the section.

### Inputs

The Hermes config the module builds, one entry under `targets` for each target:

```yaml
proxy:
  listen_addr: "0.0.0.0:9042"
  metrics_addr: "0.0.0.0:9100"
  failed_txn_log_path: /var/log/scylla-hermes/failed_txn.log
  read_from: "<target name>"     # unset until the read switch
origin:
  contact_points: [<origin nodes>]
  backend: scylla
targets:
  <target name>:
    contact_points: [<target nodes>]
    backend: scylla
    writes: true
```

The commands, run in the Hermes container:

```
scylla-hermes --config <cfg> create-schema --target <name> --all --replication "<that target's replication>" --tablets <true|false>
scylla-hermes --config <cfg> migrate --all --target <name> --skip-errors --collection-anchor-timestamp <proxy start, µs> --checkpoint <file>
scylla-hermes --config <cfg> migrate --all --target <name> --retry-failed --checkpoint <file>
scylla-hermes --config <cfg> replay-failed --input /var/log/scylla-hermes/failed_txn.log
scylla-hermes --config <cfg> migrate --target <name> --validate --keys-from <one "<ks>.<table>," line per table>
docker kill --signal HUP <hermes container>  # after the read_from edit: a live switch
GET http://<loader>:9100/health               # "ok"
GET http://<loader>:9100/metrics              # Prometheus target
```

### Outputs

```python
class HermesEvent(InformationalEvent):  # subtypes and severities as in the failure table
    target: str
    command: str
    details: str
```

Argus gets the mismatch count per target, by kind, and the Hermes version.

### Module API

```python
class HermesMigration:
    def __init__(self, loader: BaseNode, origin: BaseCluster, targets: list[BaseCluster], image: str): ...

    def start(self) -> None: ...        # container up, /health answers "ok"
    def stop(self) -> None: ...         # graceful stop within the Hermes grace period
    @property
    def endpoint(self) -> str: ...      # host:port that CQL clients connect to
    @property
    def metrics_endpoint(self) -> str: ...  # host:port for Prometheus
    def collect_logs(self, dest_dir: str) -> None: ...  # logs and failed-write log

    def check_schema(self, keyspaces: list[str]) -> None: ...   # raises on what Hermes can't carry
    def create_schema(self, keyspaces: list[str]) -> None: ...  # on each target, before start()
    def migrate(self, keyspaces: list[str]) -> None: ...        # retries failed ranges
    def replay_failed(self) -> None: ...
    def validate(self, keyspaces: list[str]) -> HermesValidationResult: ...  # two-way, per target
    def read_from(self, target: BaseCluster | None) -> None: ...  # None: reads go to the origin
```

## Risks

| Risk | Response |
|---|---|
| The Hermes CLI changes; its commands were renamed on 2026-11-26 | The image tag is pinned. Only the module calls the CLI, so a bump changes one place |
| A Hermes limit looks like a Scylla bug | The schema check stops the test before the proxy starts. A failure is triaged against the Hermes limits first |
| A workload writes a TTL to a non-frozen collection | The check reports it as a mismatch. The test's workloads write none, and `docs/hermes.md` states the rule |
| The check under live load catches a row mid-write | Hermes reads the row on the origin again after `--keys-recheck-ms` before it reports it. A run that shows the race goes to the Hermes authors |
| The release workflow waits for review or secrets | Nothing in SCT can pull Hermes before it. The nemesis change goes on meanwhile |

## Deferred work

- More targets, once SCT provisions more than two DB clusters. The module takes a list already.
- Other stress tools, each with its driver settings.
- A Cassandra origin. It depends on [Cassandra Cluster Support](../../infrastructure/cassandra-cluster-support.md):
  `mixed_cassandra` is AWS-only.
- Hermes HA mode and Hermes's WAL.

## Decisions

- The test follows the production rollout only: the copy beside live writes. (spec)
- No repair: a mismatch after the replay is the bug to report. (spec)
- The module is the interface. The SCT options only wrap it. (spec)
- Hermes shares a loader with the stress tools. (spec)
- The image is private, on Docker Hub only, multi-arch, tagged with the Hermes version and `latest`. (spec)
- latte is always its latest release. (spec)
- The nemeses of each cluster come from the test config. (spec)
- No image built by SCT meanwhile: the Hermes release workflow publishes it. (review)
- The nemeses run for a set duration, not only during the copy. (review)
- Hermes's metrics go to the run's monitoring, and two of them are verdicts. (review)
- Nemesis per DB cluster is its own change. (review)
- The workloads write no TTL to non-frozen collections; the schema check can't see it. (review)
- The test options are a `hermes` section, the direction of SCT's config. (review)
- The test case names its nemeses from the lists; no new flag or group. (review)
- How many `--retry-failed` runs a failed range gets before it fails the test. (open)
