# Nemesis on each DB cluster

**Jira:** SCT-1330

## Problem

A test with two DB clusters can disrupt only one of them: the cluster under test.
The nemesis options have no per-cluster form, and the nemesis code takes its cluster and its
nodes from the cluster under test. The oracle cluster of a `mixed_scylla` test is never disrupted.

The Hermes migration test needs both. In production, a node of the origin restarts during the
copy, and a node of the target goes down under the live writes. The test must show both cases.

## Who it affects

- The Hermes migration test ([migration-test](../migration-test/intent.md)): its origin is the
  oracle cluster.
- Any future test with more than one DB cluster.
- Existing tests: they must keep their behavior.

## Evidence

`sdcm/nemesis/__init__.py:NemesisRunner` takes the cluster under test:

```python
self.cluster: Union[BaseCluster, BaseScyllaCluster] = tester_obj.db_cluster
```

`sdcm/nemesis/utils/node_allocator.py:NemesisNodeAllocator` picks target nodes from
`sdcm/tester.py:ClusterTester.all_db_nodes`:

```python
def all_db_nodes(self) -> list[BaseNode]:
    """Returns a list of all DB nodes from the DB cluster."""
    return list(self.db_cluster.nodes) if self.db_cluster else []
```

So a runner given the oracle cluster still picks a node of the cluster under test.
Some nemeses also reach `tester.db_cluster` directly, for example to add or replace nodes.
The teardown stops the nemesis threads of `db_cluster` only.

The Hermes repo lists origin failures among its first real-cluster cases
([`docs/real-cluster-tests.md`](https://github.com/scylladb/scylla-hermes/blob/v26.11.4/docs/real-cluster-tests.md)):

> | `migrate` through a source node restart, range splitting on timeouts | `prodlike/` (node killed) | none | a node down for longer than a range's retries; a rolling restart | 1 |

## Definition of done

- The test config sets the nemeses of each DB cluster. A cluster with no settings gets no thread.
- Each cluster runs its own nemesis threads, and each thread disrupts only its own cluster's nodes.
- A nemesis that adds or replaces a node does it in its own cluster, with that cluster's
  instance type.
- Events and Argus name the cluster of each disruption.
- The teardown stops the threads of every cluster.
- An existing test runs the same threads on the same cluster as before, with no config change.
- It needs no Hermes, so it can merge before the Hermes image exists.

## Out of scope

- More than two DB clusters: SCT doesn't provision them.
- The K8S multi-tenant tests: they already have a tester object per tenant.
- A nemesis that disrupts two clusters at once.
