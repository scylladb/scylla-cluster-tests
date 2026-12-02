# Nemesis on each DB cluster

**Jira:** SCT-1330

**Status:** draft

## Overview

Each DB cluster of a test gets its own nemesis threads.
The cluster under test keeps today's `nemesis_*` options; the oracle cluster gets the same options
with an `_oracle` suffix. A nemesis runner takes the cluster it disrupts, and the node allocator
keeps a node pool for each cluster, so a runner picks only its own cluster's nodes.
With no `_oracle` options, a test runs exactly as today.

## Constraints

- Existing tests and their configs don't change.
- The `_oracle` suffix follows the other oracle options, such as `instance_type_db_oracle`
  and `n_test_oracle_db_nodes`.
- It works on every backend that provisions an oracle cluster: AWS, GCE, Azure and OCI.

## Design

```mermaid
flowchart LR
    C[test config] -->|nemesis_*| R1[runners of the cluster under test]
    C -->|nemesis_*_oracle| R2[runners of the oracle cluster]
    R1 --> A[node allocator]
    R2 --> A
    A -->|pool of db_cluster| N1[cluster under test nodes]
    A -->|pool of cs_db_cluster| N2[oracle cluster nodes]
```

| Component | Change |
|---|---|
| Nemesis runner | Takes the cluster it disrupts. With none, it takes the cluster under test, as today |
| Node allocator | Keeps a pool for each cluster, and gives a runner only nodes of the runner's cluster. One record of busy nodes for all runners stays, so two runners never pick the same node |
| Nemesis code | Code that reaches `tester.db_cluster` directly, such as adding and replacing nodes, uses the runner's cluster |
| Tester | Builds the runners of each cluster from that cluster's options, adds them to that cluster, and starts them. The teardown stops the threads of every cluster |
| Events and Argus | Each disruption names its cluster |

| Condition | Behavior |
|---|---|
| No `_oracle` options | The oracle cluster gets no thread |
| `_oracle` options with no oracle cluster | The config check fails at the start of the run |
| A nemesis that adds a node runs on the oracle cluster | The new node gets the oracle's instance type and version |

## Contracts

### Configuration

The new options mirror the existing three, with the same types and syntax:

```python
nemesis_class_name_oracle: list[str] = SctField(
    description="Nemesis runner classes for the oracle cluster, as nemesis_class_name. Unset: no thread.",
)
nemesis_selector_oracle: list[str] = SctField(
    description="Nemesis selector for the oracle cluster, as nemesis_selector.",
)
nemesis_seed_oracle: list[int] = SctField(
    description="Nemesis seed for the oracle cluster, as nemesis_seed.",
)
```

```yaml
# a test case: different nemeses on each cluster
nemesis_class_name: SisyphusMonkey
nemesis_selector: "StopStartMonkey or NodeTerminateAndReplace or MajorCompactionMonkey"
nemesis_class_name_oracle: SisyphusMonkey
nemesis_selector_oracle: "StopStartMonkey or ClusterRollingRestart"
```

The other nemesis options, such as `nemesis_interval`, apply to both clusters.

These options follow the flat form of today's nemesis options. If SCT's approach to the nemesis
config changes first, for example to the nested `nemesis` section of
[#16733](https://github.com/scylladb/scylla-cluster-tests/pull/16733), they take that form.
The design doesn't change.

### Module API

```python
class NemesisRunner:
    def __init__(self, tester_obj, termination_event, *args,
                 cluster: BaseScyllaCluster | None = None,   # None: tester_obj.db_cluster
                 nemesis_selector: str | None = None, nemesis_seed=None, **kwargs): ...

class ClusterTester:
    def get_nemesis_class(self, cluster: BaseScyllaCluster | None = None) -> list[dict]: ...  # that cluster's options
```

### Outputs

Each nemesis event and each Argus nemesis record carries the cluster name.

## Risks

| Risk | Response |
|---|---|
| A nemesis still reaches the cluster under test while it runs for the oracle | Unit tests run each nemesis of the Hermes lists through the allocator with a runner given the oracle cluster, and check every touched node |
| A change to the runner or the allocator alters existing tests | The default is the cluster under test. The existing unit tests run unchanged |

## Deferred work

- More than two clusters: the options become a list or a map keyed by cluster, once SCT
  provisions more DB clusters.

## Decisions

- The nemeses of each cluster come from the test config only. (spec)
- Its own change, before the Hermes test, because it needs no Hermes. (review)
- The allocator keys its pools by cluster; it isn't an open question. (review)
