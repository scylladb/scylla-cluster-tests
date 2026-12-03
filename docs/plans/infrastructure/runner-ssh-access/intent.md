# Limit SSH to the SCT runners to known sources

**Jira:** SCT-1421

## Problem

SSH port 22 of each SCT runner is open to the whole internet, on AWS, GCE,
Azure and OCI. The runner is exposed to CVE-2026-98432, a remote root bug in
the Linux IPv4 TCP stack. SCT-1422 closed the same exposure on the Jenkins
builders. The runners are still open.

The runner is also the bastion. SCT tags each runner `bastion=true`, and
`hydra ssh` and `hydra tunnel` connect to the test nodes through it. There is
no other bastion host. When we close the runner, we also close the path that
people use to reach the test nodes.

The Jenkins builder connects to the runner on its public IP. On AWS, GCE and
OCI the builder and the runner are on the same private network, but the
pipelines do not use it.

On GCE the runner has no network tag. Every untagged `0.0.0.0/0` rule of the
SCT network applies to it: SSH, Grafana, CQL, gossip, Prometheus, HTTP,
Alternator and the Manager ports.

The live AWS security groups differ from the code. `SCT-2-sg` has rules that
`hydra prepare-regions` does not create. The runner carries `SCT-2-sg`, so
these rules apply to it.

## Who it affects

- Every Jenkins pipeline that creates an SCT runner, on all four clouds.
- `hydra investigate show-monitor` (the `hydra-show-monitor` job): it opens
  the per-test security group on the restored monitor runner.
- Each person who uses `hydra ssh`, `hydra tunnel` or
  `hydra --execute-on-runner` from a laptop.
- The QA infrastructure team, which owns `hydra prepare-regions` and the
  allowed-source list.
- IT, which owns the company Cloudflare Zero Trust account and the WARP
  client that the engineers use.

## Evidence

From SCT-1421:

> Builders reach SCT runners over the runner's public IP. The runner SSH port
> 22 is open to 0.0.0.0/0 on AWS, GCE, Azure and OCI. On GCE the runner has no
> network tag, so the untagged 0.0.0.0/0 firewall rules (3000, 7000/7001,
> 9042, 10000, 9090/9100, 80, 8080, manager ports) also apply to it. The
> shared bastions (`bastion=true`) used by `hydra ssh` and `hydra tunnel` are
> public SSH hosts too.

From the SCT-1421 comment of 2026-11-06, found during SCT-1422:

> Found while working on SCT-1422: the live SCT-2-sg differs from code
> (`create_sct_security_group` only adds the self-reference rule):
> - eu-west-1: TCP 22 and TCP 3000 open to 0.0.0.0/0.
> - eu-west-2, us-west-2, us-east-1: TCP 3000 open to 0.0.0.0/0.
> - Most regions also allow SSH or all traffic from single outside addresses.
>
> Runners and test nodes carry `SCT-2-sg`, so narrowing `SCT-ssh-sg` alone
> won't close SSH in eu-west-1. Builders no longer use `SCT-2-sg` after
> SCT-1422.

From the code:

- The AWS runner gets `SCT-2-sg` and `SCT-ssh-sg`. `SCT-ssh-sg` allows TCP 22
  from `0.0.0.0/0` and `::/0`.
- `create-runner-instance` and `find-runner-instance` write the public IP of
  the runner to `sct_runner_ip`. The pipelines and `hydra.sh` SSH to that
  address.
- The Azure runner shares a per-test resource group, VNet and network
  security group with the test nodes. The VNet is always `10.0.0.0/16`, the
  same range as the region VNet of the builder. The network security group
  opens the SCT ports to any source.
- `hydra-show-monitor` runs `hydra attach-test-sg`, which adds the per-test
  AWS security group to the restored monitor runner. That group opens all the
  SCT ports, SSH included, to `0.0.0.0/0`.
- `docs/jenkins-builders.md` (SCT-1422): "The security standard does not
  allow direct SSH from laptops."

Parent issue: SCT-1412 (CVE-2026-98432 on runners, builders and monitor
nodes).

## Definition of done

- SSH to a runner accepts only the SCT networks and the Jenkins sources that
  the builders accept. A connection from any other source fails.
- No `0.0.0.0/0` ingress rule applies to a runner on any cloud, except ICMP,
  and Grafana port 3000 on a restored monitor runner.
- The Jenkins pipelines create a runner, run the test and collect the logs
  on AWS, GCE, Azure and OCI, as before.
- A person in the QA group, on the company Cloudflare WARP client, reaches
  the runners and the test nodes with `hydra ssh` and `hydra tunnel`. No
  address of a person is in a firewall rule.
- A person outside the QA group, or not on WARP, cannot reach them.
- The Grafana of a restored monitor stays open to anyone with the link, on
  port 3000 only. Every other port of that runner needs WARP.
- `hydra prepare-regions` brings a region to this state, and removes the
  rules that it does not own from the shared groups.
- The docs tell a person how to set up WARP for the SCT networks.

## Out of scope

- The test nodes. A test with `ip_ssh_connections: public` still opens its
  nodes to the internet. This is a separate issue.
- The Jenkins builders. SCT-1422 closed them.
- The monitor nodes, apart from the restored monitor runner.
- The minicloud backend.
