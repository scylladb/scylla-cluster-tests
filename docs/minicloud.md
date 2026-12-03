# Running SCT against minicloud

[minicloud](https://github.com/scylladb/minicloud) is a local cloud emulator: one container that
serves the EC2 and GCE compute APIs and backs them with real QEMU/KVM virtual machines on the
host. SCT points its AWS/GCP SDKs at it and runs otherwise unchanged - same test-cases, same
provisioning code, same log collection - without allocating real cloud compute or paying for it.
Real credentials are still required for the passthrough services: S3 (keystore, job artifacts,
downloads), and on the GCE path GCS/Cloud Build for image export.

Use it for provisioning-path development, artifact smoke tests, and any test whose value is in
exercising SCT itself rather than real cloud hardware.

Most production test-cases do not fit on one host as they stand. For the procedure that turns
one into something that does - the guest-memory budget, the overlay pattern, which params each
test type actually reads - see the
[downscaling-for-minicloud](../skills/downscaling-for-minicloud/SKILL.md) skill.

## How activation works

`is_minicloud_active()` (`sdcm/utils/minicloud/`) switches SCT into minicloud mode when any of
these is set, in this order of specificity:

| knob | scope | notes |
|---|---|---|
| `AWS_ENDPOINT_URL` / `GCE_ENDPOINT_URL` pointing at localhost | env | direct SDK override |
| `SCT_MINICLOUD_ENDPOINT_URL` | env | **what the Jenkins pipelines and `scripts/` wrappers set** |
| `minicloud_endpoint_url` | SCT param | the only way a test-case yaml can switch it on |

Selecting a docker image activates **nothing**: `minicloud_docker_image` (explicit override)
and `stress_image.minicloud` (renovate-managed default from
`defaults/docker_images/minicloud/values_minicloud.yaml`) only choose which image runs.
Redirecting a run and picking an image are separate decisions. Empty values are ignored
everywhere: an exported-but-empty variable never blanks out a resolved default.

Once active, `tester.py` builds a `MinicloudManager` that preflights, starts the container and
prepares regions by itself. In CI the container is instead started up front by
`hydra start-minicloud` with `keep_alive`, because the pipeline's provision/collect/clean stages
are separate hydra invocations that all need to reach the same live endpoint.

## Configuration

`configurations/minicloud.yaml` is **mandatory** for every minicloud run - layer it after the
test-case yaml. It is the single delivery mechanism for the params the emulator requires:
KMS off by default (any backend may opt in, see below), `instance_provision: on_demand` by
default (spot may opt in, see below), `ip_ssh_connections: private` (guests live on the host's userspace switch),
shipped IO properties instead of iotune, AZ/region fallbacks off, and kernel-panic checker off.
Scylla runs in production mode: the shipped IO properties satisfy its IO check, and each shard
needs at least 1 GiB: (`minicloud_lightweight_memory` - ~1.7 GiB) / `minicloud_lightweight_vcpus`.
The preflight refuses a db guest below that.
`preflight_check()` fails fast with the exact
missing values when the overlay is not in the config list. Env exports cannot substitute for
it: `SCT_*` variables set after `SCTConfiguration` is built never reach params.

On a minicloud guest, iotune measures the host page cache instead of a disk, so results vary from
tens of MiB/s to several GiB/s between nodes, and Scylla throttles a slow node for the whole run.
SCT therefore adds `--no-io-setup` to `scylla_setup` on every minicloud guest (`force_run_iotune`
cannot do this: it only controls SCT own extra iotune call). The overlay ships
`configurations/minicloud/scylla.d/io.conf` and `io_properties.yaml` instead, through
`scylla_d_overrides_files`. `io_properties.yaml` holds one measured figure for the whole host,
because the guests share the host drive: at node setup SCT gives each db guest
`(1 - minicloud_io_properties_margin) / <db guests of the run>` of it, and treats any other
`io_properties.yaml` in the list the same way. Image-based runs get the same files. Nonroot
installs and extra data volumes still run iotune.

To ship your own `scylla.d` files, set `scylla_d_overrides_files` in a layer after
`configurations/minicloud.yaml` and include the two minicloud files: a later layer replaces the
whole list.

Params (defaults in `defaults/test_default.yaml`, reference in
[configuration_options](./configuration_options.md)):

- `stress_image.minicloud` - image reference; the default tag lives in
  `defaults/docker_images/minicloud/values_minicloud.yaml` so renovate bumps it.
- `minicloud_lightweight` (default `true`) - every guest gets a fixed number of vCPUs and amount
  of RAM for its role (db, loader or monitor), ignoring the instance type the test asked for. SCT still validates and reports the requested
  type, so keep it realistic in the yaml.
- `minicloud_lightweight_memory` (default `4GiB`) - RAM per db guest (zero-token, oracle and
  vector-store guests included). Scylla needs 1 GiB per shard on top of the ~1.7 GiB it reserves
  for the guest OS, so anything under ~1.7 GiB + 1 GiB × `minicloud_lightweight_vcpus` (~3 GiB at
  the default 1 vCPU) fails to boot with "memory per shard too low".
- `minicloud_lightweight_memory_loader` / `_monitor` (default `2GiB`) and
  `minicloud_lightweight_vcpus_loader` / `_monitor` (default `1`) - loader and monitor sizes.
  Empty means the db size (`minicloud_lightweight_memory` / `minicloud_lightweight_vcpus`).
  minicloud matches these sizes on the guest's `NodeType` tag, so they need a minicloud image
  with tag-matched lightweight ceilings. An older image rejects them at start with
  `unknown instance type 'NodeType'`; set the four options empty to run one. With `use_mgmt` on,
  the monitor gets the db size whatever its own options say: Scylla Manager keeps its data in a
  local Scylla on the monitor, and that Scylla does not start in 2GiB.
- `minicloud_scylla_overcommitted_cpu` (default `true`) - scylla-server runs with
  `--idle-poll-time-us 0 --poll-aio 0` on every db guest, see
  [Reactor polling on shared host CPUs](#reactor-polling-on-shared-host-cpus).
- `minicloud_io_properties_margin` (default `0.05`) - fraction of the `io_properties.yaml` figures
  kept for the loader, the monitor and the host; the rest is split between the db guests. Must be
  at least 0 and below 1, or the configuration fails to load.

S3 passthrough buckets (keystore, job artifacts, `downloads.scylladb.com`, test sstables) are configured via
`minicloud_s3_passthrough_buckets`; this is why minicloud runs still need the
`qa-aws-secret-*` credentials. Every knob is a documented `minicloud_*` config option with its
automatic `SCT_*` env form - the code reads no bare `MINICLOUD_*` environment variables.

minicloud signs its HTTPS endpoints with its own CA, so `node_setup()` installs that CA on
every node. Temporary until minicloud injects it itself.

minicloud serves all other buckets from its local S3 store, without checking credentials; the
minicloud image must include it. SCT starts minicloud with `--intercept-s3`, so the guest DNS
points S3 names at minicloud and nodes reach all buckets by their usual names, over HTTPS with
the minicloud CA. A real bucket that nodes read must be on `minicloud_s3_passthrough_buckets`,
or it answers `NoSuchBucket`.

Manager backups go to the local store with the usual AWS agent config. DB nodes launch with
`aws_instance_profile_name_db`, so IMDS gives the agent dummy credentials, and region setup
(`AwsRegion.configure()`) creates the default `manager-backup-tests-{region}` bucket in every
prepared region. Keep that bucket off `minicloud_s3_passthrough_buckets`, or the backups go to
the real bucket.

GCE runs on qcow2-backed disks with no NVMe passthrough - cap local SSDs in the run's config
(e.g. `gce_n_local_ssd_disk_db: 1`) when the test-case yaml asks for more.

### Memory arithmetic

The whole test must fit in the host's free RAM:

```
  db guests x minicloud_lightweight_memory
+ n_loaders x minicloud_lightweight_memory_loader
+ n_monitor_nodes x minicloud_lightweight_memory_monitor
+ 2 GiB + 1 GiB per guest host headroom
```

where db guests are `n_db_nodes` plus the zero-token, vector-store and (for the mixed db types)
oracle nodes, counted at their peak: `cluster_target_size` when the test grows the cluster, plus
`nemesis_add_node_cnt` for each nemesis thread whose selection can hold a `disruptive` nemesis
(every nemesis that adds nodes is disruptive). A run whose nemeses add no node sets
`nemesis_add_node_cnt: 0`. This count applies to fixed sizes too.

`preflight_check(params=...)` enforces exactly this before the container starts and prints the
arithmetic when it fails. Without the check, an oversized test dies mid-run as a cgroup OOM kill
(container exit 137) that takes every VM with it and surfaces as a wall of SSH timeouts far from
the cause. `n_db_nodes` is a multi-DC list (`[3, 3]`), and is summed.

The loader and monitor sizes reach minicloud as `NodeType=loader=<size>` and
`NodeType=monitor=<size>` entries, so they apply only to guests created with that tag. A loader or
monitor showing `memory_rule=plain` in the `lightweight ceilings applied` lines of `minicloud.log`
was created without its tag: it got the db size, and the preflight under-counted it.

On the Jenkins pipelines the gate runs again in `run-test`, after `provision-resources` has
launched the guests. By then `MemAvailable` no longer includes the memory those guests use, so
the gate adds the `minicloud` container memory in use (from `docker stats`) back to the
budget. Without this, the cluster was counted twice. Guests left over from an earlier
kept-alive run are counted too, but Jenkins removes the container at build start.

The arithmetic is deliberately conservative. `minicloud_skip_memory_check: true` (or
`SCT_MINICLOUD_SKIP_MEMORY_CHECK=true`) disables the
gate for development on a machine you know can handle the workload - at the price of the
exit-137 failure mode above if you were wrong.

#### Sizes derived from the host

`minicloud_lightweight_memory`, `minicloud_lightweight_vcpus`,
`minicloud_lightweight_vcpus_loader` and `minicloud_lightweight_memory_loader` accept `auto`. SCT
then sizes them from the host, with the guests counted at their peak as above. A number still sets
the size explicitly.

- db guest memory: the largest whole GiB, from `minicloud_auto_memory_max` (6GiB by default) down to
  the smallest size that gives each Scylla shard 1GiB (4GiB at 2 vCPUs), for which the guests, the
  gate headroom and a 2GiB margin fit the budget. The margin keeps 2GiB of the host free and lets the
  gate pass again after provisioning. If the smallest size does not fit, the start fails and prints
  the numbers. A job for big hosts can raise `minicloud_auto_memory_max`; the default keeps runs on
  different hosts comparable and leaves a laptop room for the desktop.
- db guest vCPUs: the most, from `minicloud_auto_vcpus_max` (2 by default) down to 2, for which the
  db guests, the monitor and the loader (2 vCPUs if it is `auto`) fit the host threads and the
  memory still gives each shard 1GiB. More vCPUs raise the memory floor (6GiB at 4 vCPUs).
- loader memory: after the db guests (sized with the loader at 2GiB), the largest of 4GiB, 3GiB
  and 2GiB that still fits the budget.
- loader vCPUs: 2 to 4, from the host threads left after the db guests and the monitor, and at
  most 1 per GiB of loader memory. A cassandra-stress JVM takes a 512MiB heap or more, and its
  native memory grows with the vCPUs: in the 6-node rolling upgrade, two of them ran out of a 2GiB
  loader at 3 and 4 vCPUs.

With `minicloud_container_cpus` set, the host threads are that number, rounded down.

With `minicloud_skip_memory_check: true`, `auto` does not measure the host memory: the db guests
get the per-shard floor and an `auto` loader 2GiB.

SCT sizes once, when minicloud starts (in `start-minicloud`, the test process, or
`provision-resources`). It writes the host figures and the sizes to `sizing.json` in
`minicloud_state_dir`. Later stages read the sizes from the running minicloud command line, so
they do not restart it. To size again, stop minicloud. The test process logs the sizes as an
`InfoEvent` and stores them in the Argus table "Minicloud host sizing".

Jobs that pass `unified_package` or a vector-store count as a job parameter use explicit sizes:
`start-minicloud` does not see those exports, so it would size for too few guests.

## Container lifecycle

- One container named `minicloud`, `--network host` (API on `localhost:5000`) but **not**
  `--pid host`: QEMU guests share the container's PID namespace, so `docker rm -f minicloud`
  kills every VM with it. Teardown must therefore run **after** log collection:
  `collect-logs` never restarts a dead container (that would destroy the exit code and logs it
  came to collect), and `clean-resources` fails closed when the emulator is unreachable rather
  than auto-starting a fresh, empty one that would make cleanup "succeed".
- AWS credentials are passed to the container as name-only `--env` flags (values never appear
  in argv or logs), and `docker inspect` snapshots are credential-redacted before they land in
  the collected logdir.
- Health probe is EC2 `DescribeVpcs` - an action minicloud implements and serves locally.
- An unexpected container death mid-test publishes an ERROR event with the exit code and a
  state snapshot, even in CI (`keep_alive` controls teardown, not death reporting) - any SSH
  failure after that event is a consequence, not the cause.
- EC2 resources are scoped per region, as on real AWS: a VPC created in one region is invisible
  from another, so `prepare_regions()` sets up every SCT-supported region up front (~2s each).
  `minicloud_regions` (comma-separated) narrows that when start-up time matters.
- To test the AZ or spot-to-on-demand fallback, `minicloud_exhausted_capacity` lists AWS
  scopes with no capacity, as `[spot:|on-demand:]<region or zone>`. SCT sends them to
  minicloud's `/minicloud/capacity` when it starts or reuses minicloud, and clears scopes an
  earlier run left on a reused emulator when none are set. RunInstances there fails with
  `InsufficientInstanceCapacity` and spot requests stay open with `capacity-not-available`.
  A test can change the list mid-run with `set_minicloud_exhausted_capacity()`. Needs an image
  with scylladb/minicloud#456. Name `eu-west-1` zones: `run-minicloud-test.sh` sends AWS runs
  there. For example:
  - spot to on-demand: `SCT_INSTANCE_PROVISION=spot SCT_MINICLOUD_EXHAUSTED_CAPACITY=spot:eu-west-1a`
    (with `instance_provision_fallback_on_demand: true`, as the ami test case has)
  - next AZ: `SCT_MINICLOUD_EXHAUSTED_CAPACITY=on-demand:eu-west-1a
    SCT_FALLBACK_TO_NEXT_AVAILABILITY_ZONE=true` (the overlay turns it off)

  Region fallback cannot be tested yet: its ranking calls `DescribeVpcPeeringConnections`,
  which minicloud rejects.
- Region-less API calls land in the container's own `--aws-region`. That is not cosmetic:
  RunInstances validates a not-yet-cached AMI against real AWS in *that* region, so a mismatch
  fails with `InvalidAMIID.NotFound`. Scylla AMIs live in `eu-west-1`, the default.
- Guest disks for AWS AMIs are built by reading the AMI's snapshot over the EBS direct API and
  cached under `~/.cache/minicloud/amis` (tens of GiB, tens of minutes to build - never delete
  it casually). **Dev AMIs (`master:latest`) do not work on the AWS path today**: their
  snapshots are not shared with the QA account, so `ListSnapshotBlocks` returns
  `SnapshotNotFound` and the VM never boots. Use a released version. The GCE path is
  unaffected - dev images cache fine there.

## What minicloud does not implement

- **KMS by default** - the overlay keeps KMS off on every backend. minicloud emulates AWS KMS,
  GCP Cloud KMS and Azure Key Vault, so a run may opt in with `SCT_ENTERPRISE_DISABLE_KMS=false`.
  No pipeline knows about KMS.
- **Spot interruptions** - the overlay keeps `instance_provision: on_demand`. A run may opt in
  with `SCT_INSTANCE_PROVISION=spot`: minicloud serves `RequestSpotInstances` and the calls around
  it, but a spot instance is an ordinary VM that is never reclaimed. Spot fleets with more than
  one instance (`RequestSpotFleet`) are not implemented.
- **Local SSDs / NVMe passthrough** - guests get qcow2-backed disks.
- Anything not in the emulated API surface fails closed with an explicit error rather than
  being silently ignored - by design, on both sides.

## Running locally

Host prerequisites: KVM (`/dev/kvm` writable by your user), docker, ~80 GiB free in `$HOME` for
the image cache, and AWS credentials for the passthrough buckets (GCP credentials additionally
for the GCE path's image export). The AWS **image** path needs more than bucket access: it
builds each guest disk over the EBS direct API, so the IAM identity also needs
`ebs:ListSnapshotBlocks` and `ebs:GetSnapshotBlock` (the minicloud README carries a ready-made
policy). Without them the first AWS run fails at image resolution, not at start-up.
With `minicloud_lock_guest_memory` on (the default) the container needs to lock memory: rootful
docker allows it out of the box, rootless docker needs an unlimited memlock hard limit for your
user (`/etc/security/limits.conf`), and the host needs RAM for every guest up front. Short on RAM,
turn it off - see [Guest memory locking](#guest-memory-locking).
One-time network setup (the `minicloud0` TUN device carrying
`10.127.0.1`) is created by the container's setup script under sudo, or pre-create it via a
boot-time unit and no sudo is needed at run time. A networking-setup failure aborts the start -
guests without `minicloud0` would pass API health checks and then be unreachable over SSH.
On firewalld hosts (for example, Fedora), `minicloud0` must be in the `trusted` zone.
Guest IMDS traffic is DNATed through the TUN device into the host INPUT chain, and the default
zone blocks it.  If that traffic is blocked, guests still boot, but never receive their SSH key,
so login fails with `AuthenticationError`.

`scripts/minicloud-firewalld-zone.sh` applies this at runtime and is re-run on every start,
because `firewall-cmd --reload` clears the setting. It runs on the host rather than inside the
hydra container: the TUN device can be created from the container (it is privileged and shares
the host's network namespace), but firewalld is a host daemon accessed over D-Bus and
`firewall-cmd` is not in the hydra image. `scripts/run-minicloud-test.sh` and the *Start
Minicloud* pipeline stage both call it; a direct (non-containerised) `sct.py start-minicloud`
does the same work in `sdcm/utils/minicloud/networking.py`.
If you configure networking with a boot-time unit, that unit must include:
`firewall-cmd --zone=trusted --change-interface=minicloud0`.

### Running on macOS

Docker on macOS cannot give a container access to Hypervisor.framework (HVF). On macOS, SCT
starts the native `minicloud` binary as a host process instead of the container. The process keeps
its PID in `~/.cache/minicloud/minicloud.pid` and writes its log to
`~/.cache/minicloud/minicloud-native.log`.

1. Install QEMU and minicloud with Homebrew:
   ```bash
   brew install qemu
   brew tap scylladb/minicloud https://github.com/scylladb/minicloud
   brew install --HEAD minicloud
   ```
   Do not start the `brew services` minicloud. SCT cannot check or stop a minicloud that it did not
   start, so the run stops when that service holds the port.
2. Install the `minicloud-tund` helper one time. It holds the `utun` device and the routes to the
   guests:
   ```bash
   sudo MINICLOUD_VPC_ROUTES=10.160.0.0/11,172.31.0.0/16 "$(brew --prefix)/bin/minicloud-setup.sh" \
     --tund "$(brew --prefix)/bin/minicloud-tund"
   ```
   The helper listens on `/var/run/minicloud-tund.sock`. Set `MINICLOUD_TUND_SOCKET` to use a
   different path.
3. Run the test in direct mode:
   ```bash
   SCT_SCYLLA_VERSION=2026.1 scripts/run-minicloud-test.sh -f provision -m direct
   ```

On macOS, `scripts/run-minicloud-test.sh` accepts only `-m direct`, because the native minicloud and
its `utun` device are on the host, outside the hydra container. minicloud uses port 5050 on macOS,
because AirPlay Receiver holds port 5000. The script also layers `configurations/minicloud/arm64.yaml`
and `configurations/minicloud/macos.yaml`. The first selects arm64 instance types and removes the
monitor node, and the second turns off guest memory locking. An arm64 host supports only the `aws`
backend. The memory preflight reads the free and inactive pages from `vm_stat`.

### Guest network ranges

The emulated guest networks deliberately do NOT share CIDRs with any real cloud network, and
every guest lands inside `10.160.0.0/11`:

- **AWS**: when minicloud is active, `AwsRegion` shifts the region index by 160, so eu-west-1's
  emulated VPC is `10.164.0.0/16` instead of the real `10.4.0.0/16` (all indexes land in
  `10.160.0.0/16 .. 10.175.0.0/16`).
- **GCE**: `prepare_gce_network()` pre-creates the emulated `qa-vpc` in custom mode with one
  explicit subnet per supported region (`10.176.0.0/16 .. 10.179.0.0/16`). Without it,
  minicloud emulates GCE auto-mode and hands out /20s from `10.128.0.0/9` - unroutable from
  the host and inside the real GCE VPC space a runner lives in.

SCT passes exactly the `10.160.0.0/11` range (plus the emulator's default-VPC `172.31.0.0/16`)
to `minicloud-setup.sh` via its `MINICLOUD_VPC_ROUTES` override (scylladb/minicloud#187)
instead of the script's historical blanket `10.0.0.0/8`. Both halves exist for the same
reason: the host running the guests may itself live inside a real cloud VPC - an sct-runner
always does - where an equal emulated CIDR sends guest traffic out `eth0` instead of the TUN,
and a `10/8` route black-holes the QA infra (Argus, argus-proxy). A host still carrying the
old blanket route is reconfigured on the next start; an image whose setup script predates the
override fails the start with an upgrade message rather than 20 minutes later as Argus
connect-timeouts. Constants: `MINICLOUD_REGION_INDEX_OFFSET`, `MINICLOUD_GCE_*`, `MINICLOUD_AZURE_*`,
`MINICLOUD_HOST_VPC_ROUTES` in `sdcm/utils/minicloud/addressing.py`.

```bash
# start the container and prepare regions (keep_alive - survives across hydra invocations)
./docker/env/hydra.sh start-minicloud -b aws -c test-cases/minicloud-provision-test.yaml -c configurations/minicloud.yaml

# then run any SCT command against it
export SCT_MINICLOUD_ENDPOINT_URL=http://localhost:5000
./docker/env/hydra.sh run-test artifacts_test --backend aws
```

`scripts/run-minicloud-test.sh` is the single local entry point - it starts the container via
`sct.py start-minicloud` and runs the chosen flavor (`-f ami|repo|provision|upgrade`) on the chosen
backend (`-b aws|gce|azure`), directly or through hydra (`-m direct|hydra`), layering
`configurations/minicloud.yaml` for you.

The `upgrade` flavor runs `upgrade_test.UpgradeTest.test_rolling_upgrade` - the same test the
`rollingUpgradePipeline` runs in CI - and needs a target to upgrade *to* on top of the base version:

```bash
SCT_SCYLLA_VERSION=2026.1 \
SCT_NEW_SCYLLA_REPO=https://downloads.scylladb.com/deb/debian/scylla-2026.2.list \
  scripts/run-minicloud-test.sh -f upgrade -b aws
```

`SCT_NEW_VERSION` works instead on the GCE backend; `sct_config` rejects it for AWS AMIs, and the
script fails on that up front rather than after provisioning a cluster. The production test-case is
6x `i4i.2xlarge` with 20M-row workloads, so the flavor layers
`configurations/minicloud/rolling-upgrade.yaml` on top of it: 3 db nodes (the floor for keeping
quorum with one node down at a time), 1 loader, 1 monitor - the monitor is load-bearing, because the
test queries Prometheus to confirm the write workload landed before it starts upgrading - and every
workload cut to what a 1-vCPU guest can serve. That is 3 db x `minicloud_lightweight_memory`
(4GiB) + 2GiB for the loader + 2GiB for the monitor = 16GiB plus host headroom, so raise the db
memory only if the host has room for 3x the increase.

It is an overlay rather than a separate test-case copy on purpose: `test_rolling_upgrade` reads a
dozen stress params, and a copy would silently miss any new one the real test-case grows. Passing
your own `SCT_TEST_CASE` drops the overlay, since shrinking someone else's yaml by name would be
wrong.

The `scale` flavor works the same way, running `grow_cluster_test.GrowClusterTest.test_grow_x_to_y`
over `test-cases/scale/scale-cluster.yaml` - the cluster-growth test proper, which starts at
`n_db_nodes` and adds nodes under load until it reaches `cluster_target_size`:

```bash
SCT_SCYLLA_VERSION=2026.2 scripts/run-minicloud-test.sh -f scale
```

**What survives the shrink is the shape of the test, not the scale.** Production is 15 db nodes
growing to 25 - 25 db x 4GiB plus 2 loaders and a monitor at 2GiB = 106GiB at the peak, which no
single host has. `configurations/minicloud/scale-cluster.yaml` cuts that to 3 -> 4 nodes and sizes the load
down to what a 1-vCPU guest can serve, keeping what the test exists for: the add-node path
(bootstrap, streaming, monitoring reconfigured per node) under load, with a nemesis once the target
size is reached. It tells you nothing about behaviour at scale, so do not read performance or
scalability conclusions off a local run. Grow further on a bigger host with `SCT_N_DB_NODES` /
`SCT_CLUSTER_TARGET_SIZE` - every added db node costs another `minicloud_lightweight_memory`.

One trap worth knowing if you tune that overlay: `test_grow_x_to_y` does **not** read the base
test-case's `stress_cmd` or `prepare_write_cmd`, and `run_fullscan` is only wired up in
`longevity_test`. `GrowClusterTest.get_stress_cmd()` builds its own cassandra-stress command from
`cassandra_stress_population_size`, `cassandra_stress_threads` and `test_duration`, so those three
are what actually size the load - the defaults are 1M rows at 1000 threads. `test_duration` doubles
as the stress duration, so it also decides how long a local run takes.

Note that the memory gate sizes a growing cluster by `cluster_target_size`, not `n_db_nodes`:
budgeting the initial cluster would pass and then let the run die at the exact moment it adds the
node nobody accounted for.
`scripts/run-minicloud-clean-resources.sh` is a local-dev convenience only - the pipelines use
the regular `clean-resources` path.

### The Azure backend

Prerequisites:

- KeyStore `azure.json` holds a service principal that can create resource groups and accept
  marketplace terms.
- With a pinned marketplace URN, the marketplace terms for that Scylla offer are accepted. If SCT
  cannot accept them, an admin does it once. A released `scylla_version` needs no terms.
- The host prerequisites in [Running locally](#running-locally).

Run:

```bash
SCT_SCYLLA_VERSION=2026.1 scripts/run-minicloud-test.sh -f ami -b azure
# or pin a marketplace URN
SCT_AZURE_IMAGE_DB=scylladb1631195365807:scylladb-enterprise-vm:scylla-enterprise-vm:2026.3.3 \
  scripts/run-minicloud-test.sh -f ami -b azure
```

`./docker/env/hydra.sh start-minicloud -b azure` only starts the container. The script and the
Azure jobs layer `configurations/minicloud.yaml` and then `configurations/minicloud/azure.yaml`
after the test-case.

Credentials:

- The real service principal is used only to check the token against Entra ID at start, to create
  the scratch resource group `sct-minicloud-scratch` in eastus, and to download images inside the
  container.
- It reaches the container through the 0600 file `<state_dir>/azure-credentials.env`
  (`--env-file`), never through SCT's environment or argv.
- SCT talks to the emulator with a dummy identity: `minicloud` as client id and secret, the
  all-zero UUID as tenant and subscription.
- `AZURE_ENDPOINT_URL=https://localhost:5443` redirects every ARM client. If
  `SCT_MINICLOUD_ENDPOINT_URL` is set but `AZURE_ENDPOINT_URL` is not, SCT refuses to build an ARM
  client, so nothing is provisioned on real Azure by mistake. Some callers use
  `AzureService.real_cloud()` on purpose: sct-runner management, and the read-only lookups of
  Scylla images and image tags. These lookups cover released images, branch images, and private
  gallery and managed-image ids.

TLS:

- The emulator serves HTTPS on port 5443 with a self-signed cert. Verification stays on.
- SCT writes `<state_dir>/sct-ca-bundle.pem` (system roots plus `<state_dir>/tls/cert.pem`) and
  exports it as `REQUESTS_CA_BUNDLE`. boto3 also uses it when `AWS_CA_BUNDLE` is not set, which is
  harmless.
- The bundle is not written to `tls/`, because under rootful docker that directory belongs to root.

Guest network: VNets start at `10.180.0.0/16` (`MINICLOUD_AZURE_REGION_INDEX_OFFSET`), inside
`10.160.0.0/11`, so no new host route is needed. Supported regions: eastus, eastus2, westus2,
northeurope.

Image:

- A released `scylla_version` (for example `2026.1`) resolves to its community gallery image on
  real Azure, as on a real-Azure run. minicloud downloads that image on first use.
- A marketplace URN, `publisher:offer:sku:version`, pinned in `azure_image_db` still works. Do not
  set `scylla_version` then: SCT takes it from the URN version. A `latest` version fails config
  validation.
- A branch version (`master:latest`) or a full version tag resolves to its private gallery image
  on real Azure. A private gallery image version id in `azure_image_db` also works. SCT reads
  the image tags on real Azure, and minicloud downloads the image.
- minicloud 0.18.0 keeps one cache file for each gallery image version name. Two gallery images
  with the same version, for example `master-x64` and `master-arm64` of one nightly build, share
  that file. A later minicloud release gives each image its own file.
- Loader and monitor use the Canonical images from `defaults/azure_config.yaml`.
- The guest boots in about 90 seconds. The first run is slower because it downloads the image
  through a scratch managed disk; later runs use the cache.

Provisioning: minicloud reports `provisioningState: Succeeded` at once, so SCT also waits for
`PowerState/running`. `PowerState/deallocated` means the launch failed; check `minicloud.log`.

Unsupported APIs:

| API | effect | handling |
|---|---|---|
| `Microsoft.ManagedIdentity` | the VM identity block is accepted and ignored; the metadata service hands a token to any VM | nothing to do |
| `purchasePlan` set for every URN | loader and monitor image download may be rejected | unverified |
| `virtualMachines/{vm}/restart`, `runCommand` | reboot nemeses fail (405) | QATOOLS-468; the provision test uses `not disruptive` |
| Resource Graph | sct-runner listing | served by real Azure: the runner code uses `AzureService.real_cloud()`, not the redirected singleton |
| `locations`, `vmSizes`, `resource_skus` | synthetic answer or multi-NIC validation only | not on the tested paths |

The two standalone Azure jobs and on master the Azure rolling upgrade (a `weekly-minicloud` twin
in `configurations/triggers/rolling-upgrade.yaml`), run on the lab KVM agent (`local_agent: true`).
The PR label `test-provision-minicloud-azure` runs the same artifacts test on an Azure sct-runner,
`Standard_D4s_v5` as sized in `configurations/minicloud/azure.yaml`: nested virtualization on
Azure comes with the size family. The runner code and the read-only image lookups reach real Azure
through `AzureService.real_cloud()`, and every other ARM call stays redirected. minicloud uses the
Azure credential only for the image download. SCT uses it only for the runner and the image lookups.

### Publish the run to Argus

`scripts/run-minicloud-test.sh` sets `SCT_ENABLE_ARGUS=false`, so the run sends nothing to Argus. To
show it in Argus, send its replay log with `argus run replay`. See [Upload a minicloud run to Argus](minicloud-argus-upload.md), which
also covers the native macOS setup.

## Troubleshooting

| symptom | cause |
|---|---|
| preflight fails with "missing its parameter overlay" | `configurations/minicloud.yaml` was not layered after the test-case yaml |
| container exit 137 mid-test, all VMs unreachable at once | cgroup OOM kill - the test was too big for the host. The preflight prints the required arithmetic; reduce node counts or the `minicloud_lightweight_memory*` sizes, or use a bigger host |
| start fails with `unknown instance type 'NodeType'` in the minicloud container log | the minicloud image predates tag-matched lightweight ceilings - use a newer image, or set `minicloud_lightweight_memory_loader/_monitor` and `minicloud_lightweight_vcpus_loader/_monitor` empty |
| container exit 143 | someone ran `docker stop minicloud` |
| `InvalidAMIID.NotFound` on launch | AMI not cached and the container's `--aws-region` differs from where the AMI lives - or the AMI id is wrong |
| `SnapshotNotFound` from `ListSnapshotBlocks` | dev AMI whose snapshot is not shared with the QA account - use a released version |
| `AccessDeniedException` from `ListSnapshotBlocks`, and SCT then waits for nodes that never boot | the IAM identity has no EBS direct API permission at all - a different cause from `SnapshotNotFound` above. Grant `ebs:ListSnapshotBlocks` and `ebs:GetSnapshotBlock`. Note SCT's own log shows nothing useful here: only `minicloud.log` carries `failed to resolve image` / `background VM launch failed` |
| "memory per shard too low" in a guest's Scylla log | `minicloud_lightweight_memory` below ~1.7 GiB + 1 GiB × `minicloud_lightweight_vcpus` |
| start aborts with "could not extract minicloud-setup.sh" or "minicloud-setup.sh failed" | host networking could not be configured - pre-create the `minicloud0` device or grant passwordless sudo |
| guests boot and get DHCP, but SSH fails with `AuthenticationError` until the timeout | the host firewall blocks the guests' IMDS requests, so no SSH key was injected - on firewalld hosts `scripts/minicloud-firewalld-zone.sh` moves `minicloud0` into the `trusted` zone at every start and fails the build when it cannot, so either the script never ran - check that the *Start Minicloud* stage called it, or run it by hand on the host - or the block comes from a non-firewalld firewall (ufw, plain nftables), which the script deliberately leaves alone |
| `clean-resources` refuses to run: "minicloud is not reachable" | the container died; collect its logs (`docker logs minicloud`) - cleanup against a fresh emulator would only pretend to succeed |

The container's own log is the emulator's view of the run: `docker logs minicloud`, and
`minicloud.log` in the test's logdir.

## Running in Jenkins

`minicloud: true` in a jenkinsfile is the whole opt-in; the regular pipelines
(`artifactsPipeline`, `longevityPipeline`, `rollingUpgradePipeline`) do the rest. There is no
dedicated minicloud pipeline - there used to be a fork, and it drifted.

### The sct-runner topology

Every minicloud job provisions a **nested-virtualization sct-runner** and runs there: the guests,
the emulator and the test process all live on that one instance, so the Jenkins builder only
drives hydra. Nested virtualization narrows the instance families - c8i/m8i/r8i on AWS,
N1/N2/C2/C3 on GCE (E2 has none) - so the runner is sized by `instance_type_runner`:
longevity/rolling-upgrade test-cases set it themselves, and the artifacts jobs layer
`configurations/minicloud/aws.yaml` or `configurations/minicloud/gce.yaml`, which also raise
`root_disk_size_runner` for the guest-image cache. Teardown is just the runner's termination -
'Clean SCT Runners' - which takes the container and every guest with it, so it runs after log
collection.

### The local-agent topology

`local_agent: true` in the jenkinsfile runs everything on a KVM-capable Jenkins agent instead
(label `minicloud-kvm-builders-v1`), with no sct-runner at all: the runner stages are skipped and
every stage takes the builder-local branch, selected as everywhere else by the absence of
`./sct_runner_ip`. The build gains *Minicloud Reclaim → Minicloud Preflight* ahead of
*Start Minicloud*, and *Stop Minicloud* last - after log collection, because `docker rm -f` kills
every guest with the container.

Two things only a long-lived agent needs, both by design:

- **Reclaim at build start, not at the end.** The previous failure's logs stay on the box for
  post-mortem, which is one of the few genuine advantages of a static agent. The AMI cache
  (`~/.cache/minicloud/amis`) is swept only lightly: an image leaves it after 14 days without
  use, or when the cache is over 50 GiB, least recently used first. An image is tens of minutes
  to rebuild, and the cache is the entire economic case for the agent.
- **Preflight in one pass.** A misconfigured agent reports every problem at once rather than one
  per build, and it runs before Argus registration and the hydra pull so a bad agent costs
  seconds instead of twenty minutes.

In both topologies the run Prometheus scrapes the host's node_exporter as `dc=sct-runner`, with the
host name in the `minicloud_host` label. The host name also goes to the Argus "Minicloud host sizing"
table. An sct-runner has node_exporter in its image. On a lab agent SCT starts the
`minicloud-node-exporter` container when nothing serves port 9100, and *Stop Minicloud* removes it.

`local_agent` is a **job parameter** as well as a jenkinsfile knob, so an existing minicloud job
can be moved to a lab agent for a single run without a new jenkinsfile: tick it and the KVM label
is resolved for you. It is read off `params` from build #2 onward - build #1 only loads parameters
and these pipelines abort it - falling back to the jenkinsfile default before that. `jenkins_label`
stays the manual override for pinning any build to an approved agent label on any backend,
independent of minicloud; see [sct-pipelines](./sct-pipelines.md).

### Agent prerequisites

A lab agent serving `minicloud-kvm-builders-v1` needs: the agent user in `kvm` and `docker`
groups (restart the agent process after `usermod`, reconnecting is not enough); `minicloud0`
pre-created by a boot-time unit (preferred - no sudo needed at run time) or passwordless sudo;
on firewalld hosts, `minicloud0` in the `trusted` zone (done on the agent by
`scripts/minicloud-firewalld-zone.sh` given passwordless sudo, or by the boot-time unit - see
[Running locally](#running-locally));
`USER`/`HOME` set and `$HOME` writable with >=80 GiB free; `numExecutors=1` + exclusive mode,
which is what serialises the host singletons (port 5000, the Azure TLS port 5443, the container
name, `minicloud0`);
egress to docker.io, ghcr.io, github.com, amazonaws.com, argus.scylladb.com,
downloads.scylladb.com, and for the Azure jobs also login.microsoftonline.com (Entra ID),
management.azure.com (ARM) and the blob host of the image export's SAS URL
(`*.blob.storage.azure.net`). The *Minicloud Preflight* stage verifies what a shell on the agent can
see - /dev/kvm writability, the docker daemon, `minicloud0` and its routes, the firewalld zone,
port 5000 ownership, `USER`/`HOME`, disk headroom - and reports every problem in one pass. It does
not check port 5443. `numExecutors=1`, exclusive
mode and the egress list stay manual agent configuration: nothing in the build can check them.

### The jobs

Under `jenkins-pipelines/oss/minicloud/`:

| job | covers |
|---|---|
| `minicloud-artifact-ami` | AWS AMI boot, preinstalled Scylla |
| `minicloud-artifact-gce-image` | GCE image boot, preinstalled Scylla |
| `minicloud-artifact-deb-aws` | `.deb` install onto stock Ubuntu, AWS backend |
| `minicloud-artifact-rpm-gce` | `.rpm` install onto stock Rocky, GCE backend |
| `minicloud-artifact-azure-image` | Azure image boot, preinstalled Scylla, pinned URN, lab agent |
| `minicloud-provision-test` | 3-node provision + write smoke + non-disruptive nemesis |
| `minicloud-provision-test-azure` | the same provision test on the Azure backend, pinned URN, lab agent |
| `longevity-minicloud-10gb-1h` | a regular longevity test-case end to end |

Under `jenkins-pipelines/oss/artifacts/minicloud/`:

| job | covers |
|---|---|
| `artifacts-<os>-minicloud` | lab copies of the daily `.rpm`/`.deb` artifacts jobs of master, on the lab hosts of label `minicloud-kvm-builders-pkg-artifacts`. scylla-pkg starts them with the cloud jobs (SCT-998) |

Job knobs: `minicloud_docker` selects the image for one run
(`-s minicloud_docker=ghcr.io/scylladb/minicloud:master-<sha>` via `staging_trigger.py`) - the
pipeline exports it as `SCT_MINICLOUD_DOCKER_IMAGE` for the whole build, because a stage that
cannot see the override restarts the container to the default image (and in longevity topology
that restart would kill the already-provisioned guests). Keep any new parameter name distinct
from the env var it feeds by more than case: Jenkins' `EnvVars` map is case-insensitive, so a
parameter named exactly like its variable swallows the export. A
per-run `extra_environment_variables` override always beats the jenkinsfile's defaults.

#### Sizing

The guest and container budget is the one thing a test-case yaml cannot settle, because the same
test wants a smaller budget on a lab machine than on a CI agent. Each knob is an ordinary SCT
config option with a default in `defaults/test_default.yaml`; the pipeline layer only overrides it.

| Job parameter | SCT config option | Empty means |
|---|---|---|
| `minicloud_lightweight_memory` | `minicloud_lightweight_memory` (`auto` derives it) | keep the yaml value (4GiB) |
| `minicloud_lightweight_vcpus` | `minicloud_lightweight_vcpus` (`auto` derives it) | keep the yaml value (1) |
| (`extra_environment_variables` only) | `minicloud_lightweight_memory_loader` | the db size (`minicloud_lightweight_memory`); unset keeps the yaml value (2GiB) |
| (`extra_environment_variables` only) | `minicloud_lightweight_memory_monitor` | the db size (`minicloud_lightweight_memory`); unset keeps the yaml value (2GiB) |
| (`extra_environment_variables` only) | `minicloud_lightweight_vcpus_loader` (`auto` derives it) | the db count (`minicloud_lightweight_vcpus`); unset keeps the yaml value (1) |
| (`extra_environment_variables` only) | `minicloud_auto_memory_max` | keep the yaml value (6GiB) |
| (`extra_environment_variables` only) | `minicloud_auto_vcpus_max` | keep the yaml value (2) |
| (`extra_environment_variables` only) | `minicloud_lightweight_vcpus_monitor` | the db count (`minicloud_lightweight_vcpus`); unset keeps the yaml value (1) |
| `minicloud_container_memory` | `minicloud_container_memory` | no docker cap on the container |
| — (jenkinsfile / `extra_environment_variables` only) | `minicloud_container_cpus` | no docker limit |
| — (jenkinsfile / `extra_environment_variables` only) | `minicloud_state_dir` | `~/.cache/minicloud` |
| — (jenkinsfile / `extra_environment_variables` only) | `minicloud_container_name` | `minicloud` |

`startMinicloud.exportSizing()` resolves each one as **`extra_environment_variables` > job
parameter > jenkinsfile `pipelineParams`**, and exports it build-wide. Build-wide matters for the
same reason the image does: `start-minicloud`, `provision-resources`, `run-test`, `collect-logs`
and `clean-resources` are separate hydra invocations that each rebuild `MinicloudConfig`, so an
invocation that cannot see `minicloud_container_name` or `minicloud_state_dir` looks for the
container under the default name or in the wrong directory - teardown then leaves the real
container running and collection finds no logs.

Empty stays unset at every level, so a string parameter nobody filled in does not override the
yaml with nothing. The three knobs without a job parameter are agent properties rather than
per-build choices; set them in the jenkinsfile, or per run via `extra_environment_variables`.

Setting `minicloud_container_memory` also moves the preflight guest-memory gate onto that cap
instead of the host's free memory - the cgroup OOM killer enforces the cap, so measuring the host
would pass a test the cap then kills. The guests' QEMU processes run inside the cap, so the gate
adds their 1 GiB per guest to it; the 2 GiB base headroom stays out, since dockerd and SCT run
outside the container.

The weekly-minicloud rolling-upgrade twins in `configurations/triggers/rolling-upgrade.yaml` set
the four size params to `auto`, so they need no per-host values (see "Sizes derived from the host").

#### Stress during the upgrade

`configurations/minicloud.yaml` sets `keep_stress_alive_during_upgrade: true` for every minicloud
upgrade run. Stress commands sized for a real cloud can end before the last node is upgraded, so
the upgrade tests rerun them in 5-minute passes until the test waits for them. This applies to
`write_stress_during_entire_test` and `stress_cmd_read_60m` in `test_rolling_upgrade`, and to each
command of `stress_during_entire_upgrade` in `test_generic_cluster_upgrade`. The first pass runs
the command as written, so later reads find every row it writes. Only cassandra-stress (`n=`
becomes `duration=5m`) and YCSB (`maxexecutiontime=300`) can be limited by time. Other commands
run once, and so does a cassandra-stress command with `n=` but no `-pop`: there `n=` also sets
the key range, which `duration=` would change.

### Sanity longevities

On master the daily sanity longevities run on minicloud on the lab hosts. scylla-pkg starts
the lab jobs after each nightly image, the same way as it starts the cloud jobs. The jobs
are under `jenkins-pipelines/oss/longevity/minicloud/`:

| job | copy of | host label | hosts |
|---|---|---|---|
| `longevity-100gb-4h-minicloud` | `longevity-100gb-4h` (AWS AMI) | `minicloud-kvm-builders-spider1` | mini-spider1 |
| `longevity-10gb-3h-gce-minicloud` | `longevity-10gb-3h-gce` (GCE image) | `minicloud-kvm-builders-sanity` | minipc3, minipc4 |
| `longevity-10gb-3h-azure-minicloud` | `longevity-10gb-3h-azure` (Azure image) | `minicloud-kvm-builders-sanity` | minipc3, minipc4 |

The cloud tests need about 12 guests and 60 GiB, which no lab host has. The overlays in
`configurations/minicloud/` shrink them and keep what the tests are for:

- Kept: 6 db nodes in 3 racks, RF=3, TLS, the random nemesis seed, hinted handoff, the stress
  tools (cql-stress for 100gb-4h, Java cassandra-stress for 10gb-3h).
- `sanity.yaml` (all three): a grow nemesis adds 1 node, not 3. An `OVERSIZED_ALLOCATION` event is
  a WARNING (scylladb#24214 on the 2 vCPU guests). The tablet migration and refresh timeouts are 4
  times longer, and the decommission timeout 5 times, because SCT computes them from a disk size
  and a stream throughput that the guests do not have. The major compaction timeout is 3 times
  longer, because the guests compact slower than SCT expects, and the cleanup timeout is 2 times
  longer, because it stays at the 120s minimum of SCT. The tablet balancer treats a rack as
  balanced within 5%, not 1%. This stops most of the moves of tablets back and forth, which held
  back the drain of a decommission.
- `sanity-100gb-4h.yaml`: about 25 GB of data instead of 100 GB, with the same row shape, and 2
  loaders. The prepare is capped at the measured disk rate of mini-spider1. The stress writes are
  capped lower, by drive wear: about 3 TB written to the SSD a night.
- `mini-spider1.yaml` (AWS, after `configurations/minicloud.yaml`): the disk figures of
  mini-spider1, in `scylla.d/mini-spider1/io_properties.yaml`. Its SSD is about 17 times faster than
  the minipc disk of the shared `io_properties.yaml`, which gives each db node only 15 MB/s of
  writes. With its own figures each db node gets about 150 MB/s, below the measured rate on purpose.
- `sanity-10gb-3h.yaml` (GCE and Azure): 1 loader and a write rate cap at about half of the
  measured disk budget of minipc3/minipc4, so that tablet streaming and repair have room.
- Each job sets its own `nemesis_selector` in its per-test or per-backend overlay. Every selector
  excludes `AddRemoveDcNemesis`, because the preflight memory check does not count the data center
  that it adds. A new job overlay that sets a selector must exclude it too. The selectors also
  exclude the nemeses that need what minicloud does not provide yet. Remove such an exclusion when
  minicloud gets that function:
  - AWS (`sanity-100gb-4h.yaml`): `RestartThenRepairNodeMonkey` (EC2 stop/start) and `MgmtRestore`
    (the permanent snapshot buckets).
  - GCE (`sanity-gce.yaml`): the hard-reboot nemeses, `RestartThenRepairNodeMonkey` and the
    streaming-error nemeses (`instances.reset`), and the Manager backup and restore nemeses
    (SCT does not set up the backup bucket on minicloud).
  - Azure (`sanity-azure.yaml`): the Manager backup and restore nemeses (no Blob storage in
    minicloud: the agents would write to the real Azure storage account).

A lab run puts much less load on Scylla than a cloud run: 2 vCPUs per db node and a disk shared by
all guests. Bugs that show only under high load can show only in the cloud runs.

There is no wait limit: a build waits in the queue until its host is free.

Abort build #1 of each new lab job by hand. The job generation starts build #1 only to load the
parameters. On that build the agent label is not the job label yet, but the default minicloud
label `minicloud-kvm-builders-v1`, and no node serves it. So build #1 waits in the queue for ever,
and `disableConcurrentBuilds()` holds every later build of the job behind it. This also applies to
a staging copy of a lab job.

To go back to the cloud for one test, remove the lab job from the scylla-pkg
`scripts/jenkins-pipelines/triggers_file.yaml` and put `master` back on the cloud job entry.

### Guest memory locking

Guest RAM swapped out on the host freezes every guest at once, and Scylla reads that as a
cluster-wide network outage. `minicloud_lock_guest_memory` (`SCT_MINICLOUD_LOCK_GUEST_MEMORY`)
picks one of two consistent setups:

| | on (default, CI) | off (development machines short on RAM) |
|---|---|---|
| minicloud | `--lock-guest-memory`: guest RAM locked and preallocated | unchanged |
| container | `--ulimit memlock=-1:-1 --cap-add IPC_LOCK`, no swap (`--memory-swap` = `--memory`, the cap or the host's MemTotal) | unchanged |
| Scylla in the guest | keeps `--lock-memory=1` from `/etc/scylla.d/memory.conf` | `--lock-memory=1` dropped, so a guest only takes the host RAM it touches |

On, a host that cannot fit the guests fails at instance launch. Off, the guests can still be
swapped out, but they hold far less memory: with `--lock-memory` Seastar prefaults all of Scylla's
memory. Only `memory.conf` controls that lock. Switching modes
restarts a reused container. Off also pairs well with aggressive KSM scanning on the host
(`/sys/kernel/mm/ksm/pages_to_scan`, `sleep_millisecs`).

### Reactor polling on shared host CPUs

All guests share the host CPUs with QEMU, minicloud and SCT. A Seastar reactor polls for events
instead of sleeping, so a mostly idle db guest still shows 100% CPU, and six 2-vCPU db guests hold
twelve host threads. `minicloud_scylla_overcommitted_cpu` (default `true`) starts scylla-server on
every db guest with `--idle-poll-time-us 0 --poll-aio 0`, so the reactors give the CPU back while
they wait. Scylla documents this setting for hypervisors that overcommit the CPU. Unlike
`--overprovisioned`, it does not change thread affinity or memory settings.

To keep production polling, set `SCT_MINICLOUD_SCYLLA_OVERCOMMITTED_CPU=false`. If a test-case's
`append_scylla_args` already sets `--idle-poll-time-us`, `--poll-aio` or `--overprovisioned`, SCT
keeps those.

### Triggering from staging_trigger.py

`generate` and `trigger` work on these jobs like any other. One gotcha: the `artifacts` preset
injects `scylla_version: master:latest`, which **overrides the jenkinsfile** - and dev AMIs do
not work on the AWS path (snapshot sharing, see above). Pass a released version explicitly for
the preinstalled-image jobs:

```bash
python staging_trigger.py -f scylla-staging/<user> trigger -b <branch> \
    -s scylla_version=2026.4 oss/minicloud/minicloud-artifact-ami-test
```

The deb/rpm jobs are fine with `master:latest` - they install over the network from
`downloads.scylladb.com`.
