# One down node costs the health gate one retry budget

**Jira:** SCT-1779

**Status:** built

## Overview

The node checks of one health gate share a record of the nodes that are
confirmed down. A health event about another node's state names that node as
its subject. A node check that publishes its events on its last attempt adds
their subjects to the record. A later node check whose events all name
recorded nodes publishes them at once and does not retry. Events about the
reporting node itself name no subject and keep the full retry.

## Constraints

- The published events do not change: same types, same text, same severity.
- The subject is not serialized with the event, so the event files and Argus
  see no new field.
- The change stays inside the per-node retry. The gate's nemesis condition is
  Phase 5's (SCT-1311) and does not change here.
- No new configuration parameter.

## Design

The gate creates one empty record for each run and gives it to every node
check, in the sequential path and in the parallel path. A node check that
gets no record makes its own empty one, so it retries as before.

The health checker marks each event about another node's state with that
node as the subject:

| Event | Subject |
|---|---|
| A node is not UN in nodetool status | That node |
| A node is in gossip but not in nodetool status | That node |
| A node is UN in nodetool status but not in gossip | That node |
| Gossip and nodetool status disagree about a node | That node |
| Any of the above about the reporting node itself | None |
| Schema, `system.peers`, nulls, group0 and token-ring events | None |

Each attempt of a node check:

```mermaid
flowchart TD
    A[Gather the events of this attempt] --> B{Any events?}
    B -- no --> H[Healthy: stop]
    B -- yes --> C{Every event names a node in the record?}
    C -- yes --> P[Add the subjects to the record, publish all events, stop]
    C -- no --> D{Last attempt?}
    D -- yes --> P
    D -- no --> S[Discard the events, wait the backoff delay, retry]
    S --> A
```

An event with no subject is never in the record, so a problem on the reporting
node always takes the "no" branch and retries.

| Condition | Behavior |
|---|---|
| X stays down | The first node check to run out of attempts records X. Every later node check publishes its X events at once. The gate fails with the same events as before |
| X comes back during the retries | The node check finds no events and stops. X is not recorded |
| Another node check records X while this one retries on X | This node check publishes at its next attempt and stops waiting |
| The reporting node also disagrees about itself | The node check uses its full retry budget, then records X with the rest |
| The node has no raft | The group0 check yields no events. The node is healthy |

Worst case, one node down, 5 workers (arithmetic from the retry budget, not a
measured failing gate):

| Cluster | Before | After |
|---|---|---|
| 6 nodes | ~5 min (2 waves) | ~2.5 min |
| 60 nodes | ~30 min (12 waves) | ~2.5 min + a healthy gate |

## Contracts

### Module API

```python
class BaseNode:
    def check_node_health(
        self, retries: int = CHECK_NODE_HEALTH_RETRIES, confirmed_down: set[BaseNode] | None = None
    ) -> None: ...
```

### Outputs

The subject is a private attribute of the event. `SctEvent.__getstate__`
skips attributes that start with `_`, so the serialized event is unchanged.

```python
event._subject: BaseNode  # set only on events about another node's state
```

## Risks

| Risk | Response |
|---|---|
| A real problem on the reporting node is hidden | Only events about another node's state get a subject. Events about the reporting node keep the full retry |
| A node that comes back late fails the gate on a later reporter | The gate already fails for X on the node that recorded it, so the result does not change |
| A new validator yields an object that is not an event | The node check treats every yielded item as an event. A validator with nothing to report yields nothing |

## Deferred work

None

## Decisions

- Built ahead of Phase 5, by the owner's decision, not after parallel-nemesis gates show retries. (spec)
- Events about recorded nodes are published, not dropped, so a failing gate reports the same events. (spec)
- The record lives in one gate run and is passed to each node check. A record on the cluster would outlive the gate and reach the node checks of the upgrade and artifacts tests. (build)
- A node without raft yields no group0 events instead of `None`. The node check reads every yielded item as an event. (review)
