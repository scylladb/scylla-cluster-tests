# One down node costs the health gate one retry budget

**Jira:** SCT-1779

## Problem

The cluster health gate checks every node. Each node gathers the state of the
whole cluster: nodetool status, gossip, `system.peers`, group0 and the token
ring, as that node sees them. When one node X is down, every node finds that
X is not UN.

Each node then retries on its own, up to 12 times, with 1, 2, 4 and 8 s and
then 15 s between the attempts. That is about 2.5 minutes per node. The gate
checks 5 nodes at a time. On 60 nodes the gate waits through 12 waves, about
30 minutes, and then reports the same fact 60 times.

Only one thing is wrong, but the cost of the failing gate grows with the size
of the cluster.

## Who it affects

Longevity and other nemesis tests on large clusters, on all backends. The cost
shows only when the gate fails: a node stays down, or stays missing from the
view of the other nodes. It is the remaining cause of the original "two hours
per gate" report on a 60-node, 5-DC run.

## Evidence

From SCT-1779:

> each node retries up to 12 times with the backoff from #16966 (1, 2, 4, 8,
> then 15 s), about 120 s of sleep plus about 2.4 s of work per attempt, so
> roughly 2.5 minutes per node
>
> the gate runs 5 nodes at a time (cluster_health_check_parallel_workers)
>
> on 60 nodes that is 12 waves x 2.5 min, about 30 minutes before the gate
> gives up and reports the same fact 60 times

> The numbers above are arithmetic from the measured per-node cost (6-node
> staging run after #16651), not a measured failing gate.

From `docs/plans/infrastructure/health-check-optimization.md`:

> Across 683 measured gates the retry path did not fire once

> the retry path has not fired in 6,679 samples

## Definition of done

- One node down costs the gate one retry budget, not one per node.
- A disagreement about the reporting node itself (its schema, its
  `system.peers` rows, its group0 view) still retries per node.
- The gate still fails, with the same events, for a node that stays down.
- A healthy gate costs the same as before.
- Calls to the node check outside the gate (upgrade and artifacts tests) keep
  the full retry.
- Unit tests cover one node down across many reporting nodes, a problem on
  the reporting node, and a condition that clears during the retries.
- The worst-case gate cost before and after is recorded in the plan.

## Out of scope

- The schema-agreement wait. Its nodes already retry at the same time
  (#17028), so its cost is one wait per group of nodes, not one per node.
- Excluding nodes under nemesis from the gate (Phase 5, SCT-1311).
- A change to the retry budget or to the backoff delays.
