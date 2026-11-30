# Lab builders as baremetal test nodes, reserved through Jenkins

**Jira:** SCT-900

**Status:** draft

## Overview

Jenkins is only the resource manager. A perf sub-test in lab mode runs on a
lab runner agent. The SCT option `lab_hosts` names the Jenkins agents of each
role, and SCT checks them against the node counts. The runner reads them
with `sct.py get-lab-hosts` and holds those
lab agents: one parallel branch per host sits in `node(<label>)`, so the
single executor of the agent stays busy. A host can take several roles, and
the runner's own agent can take roles too. Each host is held once, however
many roles it takes, and the runner's agent is never held again. Each holder
reports its host's address. The runner checks the hosts over SSH and writes
a baremetal hosts file. The SCT baremetal backend then reaches the hosts over
SSH, as it does any baremetal host. When the sub-test ends for any reason,
the holder branches end and Jenkins frees the agents.

## Constraints

- Jenkins runs no test code on a held host. The holder branch runs one
  read-only command there, which reports the host's address. Everything else
  reaches the host from the runner, over SSH.
- The hold needs no script approval and no new Jenkins plugin.
- The library runs sandboxed through `legacySCM`. A call into Jenkins
  internals needs script approval, so the design avoids them.
- The hosts file must still exist when post-run cleanup reads it.
- Cloud perf runs keep their behavior and their throttle categories.
- The lab and the cloud perf runs never block each other.

## Design

```mermaid
sequenceDiagram
    autonumber
    participant J as Jenkins controller
    participant R as Runner agent (lab)
    participant H as Held lab hosts
    J->>R: start the sub-test on the runner label
    R->>R: sct.py get-lab-hosts gives the agents per role
    R->>J: one holder branch per distinct host (not the runner)
    J-->>R: executors taken, node names known
    H-->>R: each holder reports its host's address
    R->>H: preflight over SSH (key, sudo, SELinux)
    R->>R: write lab-<test_id>.json, set SCT_S3_BAREMETAL_CONFIG
    R->>H: SCT test over SSH (outside Jenkins)
    R->>H: collect logs, baremetal host cleanup
    R->>J: holder branches end, executors free
```

```mermaid
flowchart LR
    cfg["test config<br/>lab_hosts"] --> check["SCT checks lab_hosts<br/>against n_db_nodes / n_loaders / n_monitor_nodes"]
    check --> agents["sct.py get-lab-hosts<br/>agents per role"]
    agents --> hold["hold each distinct host once"]
    hold --> db["db: lab-baremetal hosts"]
    hold --> ld["loader: lab-baremetal hosts, or the runner"]
    hold --> mon["monitor: the runner, or a minipc host"]
    db & ld & mon --> json["BareMetalCredentials hosts file"]
    json --> sct["SCT baremetal backend"]
```

| Component | Role |
|---|---|
| `lab_hosts` (SCT option) | Names the Jenkins agents of each role: node names, labels with a count, or the runner's own agent. SCT checks it against the node counts |
| `sct.py get-lab-hosts` | Prints the agents of each role from the merged test configuration, one entry per host |
| Hold step (library) | Holds each distinct host of `lab_hosts` once, collects the addresses the holders report, runs a body with the held hosts, ends the holders on every exit |
| Preflight step (library) | Probes every held host over SSH, fails once with a table of all problems |
| Hosts file step (library) | Writes and archives the hosts file, exports its name |
| `perfRegressionParallelPipeline` lab mode | Runs the sub-test on the runner label, skips the SCT runner and cloud provisioning, as `local_agent` does in `longevityPipeline` |
| Lab overlay | Switches the test-case to the `baremetal` backend, sets `simulated_racks` to match the RF, and sets `lab_hosts` |
| Lab host runbook | The one-time setup of a host, and of the runner when it takes a role: test user, key, passwordless sudo, the data NIC as the default route, Docker Engine 20.10 or newer that the test user can run on loader and monitor hosts, the monitoring stack's ports free on the monitor host, SELinux on loader hosts, the `lab-baremetal` label on the eligible hosts |

The sub-test runs these stages in order: lab hosts, hold, preflight, hosts
file, test, log collection, host cleanup, release. Lab mode runs the
sub-tests one after another.

Each holder reports its host's address: the source address of the host's
default route, from `ip -4 route get`. The runner can't resolve the
addresses itself. The lab DNS doesn't know Jenkins node names such as
`minipc5` and `mini-spider1` (proof-of-concept build #8), and DHCP moved
minipc5 between three addresses in one month, so a static address table
would go stale. The same command works on AWS builder agents, so no EC2 API
lookup is needed. The runner's own address is its source address on the
route to the held hosts. Preflight reports a host that reported no address.

A host takes one or more roles. The pipeline picks the runner agent, and
`lab_hosts` names it with the keyword `runner`. The runner's agent takes the
roles that `lab_hosts` gives it, and it is not held a second time: a single-executor agent
would wait for itself until the acquire time limit. A host that two roles
name is held once and listed under both roles in the hosts file. The
proof-of-concept `lab-10g` layout runs the runner as a loader and the
monitor, with one more held loader and one held DB host.

Preflight checks every host for the key and passwordless sudo. On loader
hosts it also checks that SELinux is not enforcing. It leaves Docker to SCT:
SCT never installs or changes Docker on a baremetal loader or monitor
(#16535), and its own host preflight checks the Docker version, the free
space for the images, and the monitoring stack's ports before the first
image pull (#16538, `docs/plans/baremetal/host-preflight`). DB hosts don't
need the check: `scylla_setup` runs `setenforce 0`. Loaders never run
`scylla_setup`, so an enforcing loader stays enforcing. SCT already handles
the two failures seen on an enforcing Fedora 44 loader: stress containers
relabel their bind mounts (#16407), and sshd may bind the reverse tunnel
ports (#16408). Other paths may still fail, and only at the stress phase,
so preflight fails an enforcing loader before the test starts.

The failure behavior:

| Condition | Behavior |
|---|---|
| `lab_hosts` doesn't match the node counts, or the backend isn't `baremetal` | SCT's configuration check fails the run before any host is held |
| Not every host is held before the acquire time limit | Fail the build. Free the hosts that are held |
| A host fails preflight | Fail before the test. One report lists every host and every problem |
| The runner branch fails | `failFast` cancels the holders still in the queue |
| Abort or build timeout during the test | Collect the logs, clean the hosts, then end the holders |
| A held agent disconnects | Its holder branch fails, the run fails, the host goes back to the pool |
| A second lab run starts | It waits on the lab throttle category |

## Contracts

### Configuration

A new option of the baremetal backend, in `BaremetalConfigMixin`. It has no
default: a run without it, or with `lab_hosts: null`, holds no host.

```python
# sdcm/sct_config/types.py
class LabHostsFromLabel(BaseModel):
    label: str              # a Jenkins label
    count: PositiveInt = 1  # that many different agents with the label

LabHost = str | LabHostsFromLabel   # str: a Jenkins node name, or "runner"

class LabHosts(BaseModel):
    db: list[LabHost]
    loader: list[LabHost]
    monitor: list[LabHost] = []

# sdcm/sct_config/mixins/baremetal.py
lab_hosts: LabHosts | None = SctField(
    description="The Jenkins agents that a lab run holds for each role. An entry is a node name, "
                "`runner` (the agent the run is on), or a label with a count.",
)
```

The lab overlay sets the backend, the racks, and the hosts. The hosts file
name comes from the environment, not from the overlay.

```yaml
cluster_backend: baremetal
simulated_racks: 3
n_db_nodes: 3
n_loaders: 2
n_monitor_nodes: 1
lab_hosts:
  db:      [{label: lab-baremetal, count: 3}]
  loader:  [runner, {label: lab-baremetal}]
  monitor: [runner]
```

SCT's configuration check rejects `lab_hosts` when:

- the backend isn't `baremetal`,
- a node count has more than one DC value, because the baremetal backend runs
  one DC,
- the hosts of a role, a label entry counting `count`, are not the node count
  of that role,
- an entry holds `#`, which `get-lab-hosts` keeps for its own suffixes,
- a role names the same node name twice, because each host is held once.

A role can name the runner, and two roles can name the same node name. The
hold step counts each host once. Label entries never share a host: each one
holds `count` agents of its own. The SSH username is the lab test user, one
value in the library for every lab host.

`lab-baremetal` is a dedicated label. It is set only on the hosts allocated
to this work and prepared per the runbook. `lab_hosts` doesn't use
`builders_x86`, because that label is Scylla CI's whole x86 builder pool: 16
agents, spider1-8, spider12-18 and `mini-spider1`. A sub-test would hold
close to half of it for hours, and could land on hosts such as spider2,
whose only NVMe holds the OS and leaves no spare disk for Scylla.

Lab mode uses its own throttle category with a limit of 1. A Jenkins admin
creates it once. Lab mode ignores the `job_throttle_category` parameter.

### Inputs

```
sct.py get-lab-hosts -o lab-hosts.json      # for the overlay above, writes:
{"db": ["lab-baremetal#db1", "lab-baremetal#db2", "lab-baremetal#db3"],
 "loader": ["runner", "lab-baremetal#loader1"],
 "monitor": ["runner"]}
```

The command takes the same test-case and overlay arguments as
`sct.py get-db-arch`, and runs the same configuration check. It writes one
entry per host to the `-o` file, which the job reads with `readJSON`; stdout
also holds SCT's startup log. The text before `#` is what the holder passes to
`node(...)`. The same entry in two roles is the same host. A run without
`lab_hosts` fails the command.

### Outputs

The hosts file, `lab-<test_id>.json`, in the directory that hydra runs from.
It is a build artifact. Its shape is `BareMetalCredentials`:

```json
{
  "db_nodes":      {"username": "<user>", "node_list": [{"public_ip": "<ip>", "private_ip": "<ip>"}]},
  "loader_nodes":  {"username": "<user>", "node_list": [{"public_ip": "<ip>", "private_ip": "<ip>"}]},
  "monitor_nodes": {"username": "<user>", "node_list": [{"public_ip": "<ip>", "private_ip": "<ip>"}]}
}
```

```
SCT_S3_BAREMETAL_CONFIG=lab-<test_id>    # set for the test and the cleanup stages
```

`KeyStore.get_baremetal_config` reads the local `<name>.json` before S3, so
the run uploads nothing to S3.

The build description lists the runner and the held hosts.

## Risks

| Risk | Response |
|---|---|
| Scylla's disk setup takes over the data disks of a shared dtest host | Only hosts with the `lab-baremetal` label are held, and the label goes only on hosts whose spare disks are for this work. Check the disk layout before the label is set. Host cleanup undoes the RAID |
| Old coredumps of CI builds on a shared host fail the run: spider2 held about 1,900, and an October run raised 57 `CoreDumpEvent` errors in its first 15 s | A baremetal node sets `journal_since` to the run start, and the coredump monitor lists cores with `coredumpctl --since` from it (#16493). Cores from before the run are neither reported nor uploaded |
| Two lab runs each hold part of the pool and wait for each other | The lab throttle category has a limit of 1, and the hold has an acquire time limit |
| The pool is too small: 9 hosts for each sub-test | The demo has one sub-test, and lab mode runs sub-tests in order. The open footprint questions can bring a sub-test down to 5 hosts |
| One loader host cannot drive the target rates and skews the results | Measure the loader CPU before the overlay uses one loader. Keep more loader hosts when the loader saturates first |
| The runner cannot reach S3, Argus, or the KeyStore from the lab network | The proof of concept on lab hosts runs hydra on a minipc runner |
| A host is set up wrong | Preflight fails the run in minutes with one report |
| A test changes the host for its other users: the disk setup, `SELINUX=disabled`, and a prune of unused Docker images when the image store is short of space (#16538) | Tell the host owners before the first run, and record it in the runbook |
| The baremetal backend cannot reboot a node | The throughput-steps test does not reboot nodes |
| A host's data NIC isn't its default route, so the host reports its management address and the test traffic takes the slower link | The runbook sets the data NIC as the default route. A `lab_hosts` entry that names the interface is deferred work |
| A typo in a node name or a label makes its holder wait until the acquire time limit | `get-lab-hosts` prints the entries in the build log before the hold. A check of each name against the live agents is deferred work |

## Deferred work

- A clean boot by reboot, when the hosts get a separate boot disk. A
  rebooted agent drops its Jenkins connection, so the hold then marks the
  host temporarily offline and waits for the agent to reconnect. That needs
  script approval for the node APIs.
- A `lab_hosts` entry that names the interface whose address a host
  reports, for hosts whose data NIC isn't the default route. The entry
  models leave room for more fields.
- A check of each node name and label against the live agents before the
  hold, if a step that lists them needs no script approval.
- lockable-resources, for an atomic "N agents with label X" and a view of
  who holds what, if a limit of one lab run at a time is too coarse.

## Decisions

- A busy executor is the reservation. The branch ends on success, abort, and
  timeout, so the agent is always freed. (spec)
- Lab runs get their own throttle category, so a lab run never lands in a
  cloud perf category. (spec)
- The hosts file goes through a local file and an environment variable, not
  S3. Staging run #2 showed that hydra reads it from the checkout. (build)
- Each holder reports its host's address with one read-only command. The lab
  DNS doesn't know the Jenkins node names, and DHCP changes the addresses.
  (build)
- A host can take several roles and is held once. The runner's own agent
  takes roles without being held again. (build)
- The agents of each role are an SCT option, `lab_hosts`, not a map in the
  library or a pipeline parameter. Each test-case or overlay picks its hosts,
  and SCT's configuration check keeps them in line with the node counts,
  overlays included. (review)
- `lab_hosts` runs one DC: a node count with more than one DC value fails
  the check. (review)
- The pipeline picks the runner agent, and `lab_hosts` names it `runner`.
  The runner needs an agent before it can read the configuration. (review)
- DB and loader hosts come from a dedicated `lab-baremetal` label, not from
  `builders_x86`, so a run never takes Scylla CI builders or a host without
  spare disks. (review)
- Preflight fails a loader host whose SELinux is enforcing. (review)
- The library preflight doesn't check Docker: SCT's host preflight (#16538)
  already checks it on every loader and monitor, with the disk and the
  ports. (series)
- The monitoring stack runs on the runner agent instead of on one more held
  host. The proof-of-concept `lab-10g` runs (builds #10, #12-#14) did this,
  with the runner also a loader. (build)
- One large lab host does the work of the 4 `c7i.8xlarge` loaders, with
  `round_robin`, without the loader CPU saturating before the DB. (open)
