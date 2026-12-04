# Limit SSH to the SCT runners to known sources

**Jira:** SCT-1421

**Status:** draft

## Overview

The runner gets the same ingress as the Jenkins builder from SCT-1422: SSH
from the sources in `builder_ssh_sources.json`, all traffic from the SCT
networks, nothing else. On AWS, GCE and OCI the pipelines connect to the
runner on its private IP. On Azure the runner accepts SSH from the public IP
of the builder that created it. The runner stays the bastion of `hydra ssh`
and `hydra tunnel`, for people in an allowed source. A restored monitor runner
also opens Grafana port 3000 to anyone, and nothing else. `hydra
prepare-regions` removes the rules that it does not own from `SCT-2-sg`.

Visual overview: https://claude.ai/artifact/B3P9qHDxkFXQENHjCfuPas

## Constraints

- The runner keeps its public IP for egress: it pulls images and packages,
  and it talks to Argus. Only the ingress changes.
- A runner and its builder are in the same region: `getJenkinsLabels`
  returns one region, and `createSctRunner` uses it.
- A runner that runs now keeps its rules until it ends. The change applies to
  new runners.
- `hydra create-runner-instance` from a laptop still works from an allowed
  source.

## Design

### Ingress per cloud

| Cloud | Runner today | Runner after the change |
|---|---|---|
| AWS | `SCT-2-sg` + `SCT-ssh-sg` | `SCT-2-sg` + `SCT-builder-sg` |
| GCE | no network tag | network tag `sct-runner`, a target of the builder rules |
| OCI | public subnet, security list `SCT-2-sl` | builder subnet, security list `SCT-2-sl-builder` |
| Azure | per-test NSG, SSH from any source | per-test NSG, SSH from the creating builder and the allowed sources |

The runner keeps `SCT-2-sg` on AWS: the test nodes accept the runner through
the self-reference rule of that group.

`SCT-builder-sg`, the `sct-builder` firewall rules and `SCT-2-sl-builder`
already allow SSH from the allowed sources and all traffic from `10.0.0.0/8`.
`hydra configure-jenkins-builders` keeps them in step with the keystore. The
GCE rules have priority 50 and 60, so their deny-all overrides the untagged
`0.0.0.0/0` rules of the SCT network.

### Builder to runner

```mermaid
sequenceDiagram
    participant B as Jenkins builder
    participant H as hydra create-runner-instance
    participant C as Cloud API
    participant R as SCT runner
    B->>H: --private-ip
    H->>C: create the runner (restricted ingress)
    C-->>H: instance (public and private IP)
    H->>R: SSH check on the private IP
    H-->>B: private IP in sct_runner_ip
    B->>R: hydra.sh --execute-on-runner (SSH, rsync, docker over SSH)
```

`find-runner-instance` takes the same option. `list_sct_runners` matches the
runner IP against the public and the private IPs, so the tag updates and the
runner cleanup find a runner by either IP.

### Azure

The Azure runner shares a per-test resource group, VNet and network security
group with the test nodes. The per-test VNet is always `10.0.0.0/16`, the same
range as the region VNet of the builder, so the two VNets cannot be peered and
the builder has no private path to the runner.

The builder keeps the public path, pinned to itself. When `hydra
create-runner-instance` runs on an Azure builder, it reads the public IP of
the builder from the Azure instance metadata. The per-test network security
group allows SSH from that `/32` and from the allowed sources, at a higher
priority than its open ports, and denies SSH from any other source. The rule
goes away with the resource group of the test. No region network changes.

### Allowed sources

One keystore entry, `builder_ssh_sources.json`, holds every public source
that may SSH to a builder or a runner. It maps a role to IPv4 CIDRs. The
repository is public, so the entry stays out of it.

```mermaid
flowchart LR
    K[builder_ssh_sources.json<br/>role to CIDRs] --> H[hydra configure-jenkins-builders<br/>hydra prepare-regions]
    H --> A[AWS SCT-builder-sg<br/>one rule per CIDR, role as description]
    H --> G[GCE qa-vpc-builder-allow-ssh<br/>source ranges]
    H --> O[OCI SCT-2-sl-builder<br/>one rule per CIDR]
    H --> Z[Azure SCT-builder-nsg]
    K --> R[hydra create-runner-instance<br/>Azure per-test NSG]
```

- A change to the entry applies at once to the running builders and runners.
  No instance restarts.
- A source is useful only when it is a fixed public egress range that
  ScyllaDB controls, and when the traffic of a person to the cloud public
  IPs leaves through it.
- The `developers` role holds these ranges. Candidates, for security to
  approve:
  - The egress addresses of the offices.
  - The dedicated egress IPs of the ScyllaDB Cloudflare Zero Trust account,
    if it has them. The default WARP egress is a pool that all Cloudflare
    users share, so it is not an allowed source.
  - One person's address for one debugging session, removed after it. The
    builders use this procedure now.

### People to the test nodes

`hydra ssh` and `hydra tunnel` do not change. They jump through the public IP
of the runner, which accepts the person when the person is in an allowed
source.

### Restored monitor

`prepare-regions` creates one more region group, `SCT-grafana-sg`: TCP 3000
from `0.0.0.0/0`, nothing else. The `hydra-show-monitor` job gives it to
`hydra attach-test-sg`, which then adds it in place of the per-test group. The
Grafana link stays public. Any other port of the restored monitor, such as
Prometheus, needs `hydra tunnel` from an allowed source. The job runs on AWS
only.

### Shared group clean-up

`hydra prepare-regions` keeps only the self-reference rule in `SCT-2-sg`, the
rule that `create_sct_security_group` creates. It removes the other ingress
rules and logs each one. This closes the rules from the SCT-1421 comment.

| Condition | Behavior |
|---|---|
| `builder_ssh_sources.json` is missing | `prepare-regions` and `create-runner-instance` fail at once, as for the builders |
| `SCT-builder-sg`, the GCE rules or `SCT-2-sl-builder` are missing in the region | `create-runner-instance` fails and names `hydra configure-jenkins-builders` |
| The private IP does not answer SSH | `create-runner-instance` fails, as for a public IP today |
| The Azure instance metadata gives no public IP | `create-runner-instance` fails before it creates the runner |
| A person is not in an allowed source | `hydra ssh` times out on the runner; the docs tell how to add a source |

## Contracts

### Configuration

No new SCT configuration parameter. The keystore entry gets a new role:

```json
// builder_ssh_sources.json, in both keystore backends
{
  "jenkins": ["<jenkins controller egress>/32"],
  "developers": ["<approved egress ranges>"]
}
```

### Inputs

```
hydra create-runner-instance ... --private-ip   # write the private IP to sct_runner_ip
hydra find-runner-instance ... --private-ip     # the same, for an existing runner
hydra attach-test-sg -t <test-id> --group-id <SCT-grafana-sg id>   # existing option
```

The default stays the public IP, for a run from a laptop.

### Outputs

```python
@dataclass
class SctRunnerInfo:
    ...
    public_ips: list[str]
    private_ips: list[str]  # new
```

`sct_runner_ip` holds the private IP when the caller gives `--private-ip`.

## Risks

| Risk | Response |
|---|---|
| A pipeline step outside `hydra.sh` uses the runner IP from a host outside the SCT network | Search the pipelines for `sct_runner_ip`; prove the main pipelines on staging per cloud |
| The live `SCT-2-sg` rules carry access that a team needs | Log each removed rule; run `prepare-regions` in one region first and keep the removed rules for rollback |
| Security approves no `developers` source | The role stays empty; people add a temporary source per session, or use the deferred tunnels |
| A split-tunnel client sends cloud traffic around the approved egress | The docs tell a person how to check the egress address before a session |
| Adding a person's source opens the builders too | Accepted: the builders and the runners have the same access policy |

## Deferred work

- A tunnel for the bastion hop of `hydra ssh` and `hydra tunnel` that needs
  no listed address: SSM Session Manager on AWS, IAP TCP forwarding on GCE,
  or a Cloudflare Tunnel connector in each SCT network for WARP clients. The
  design keeps the bastion lookup in `sct_ssh.py`, so only the proxy command
  changes.
- The same restriction on the test nodes and the monitor nodes.

## Decisions

- The runner uses the builder groups, rules and security list. They hold the
  same rule set, and `configure-jenkins-builders` already maintains them. (spec)
- One keystore entry for the builders and the runners. The same people need
  both. (spec)
- `--private-ip` is an option and the public IP stays the default. A run from
  a laptop does not change. (spec)
- The restored monitor keeps Grafana port 3000 public, and only that port.
  People open the Grafana link without a tunnel. (review)
- Azure keeps the public path, pinned to the creating builder. A private path
  needs a unique range per test VNet and a peering per test. (open)
- The `developers` role holds only ranges that security approves. (open)
