# Mini-Plan: EC2 Fleet Batches and AZ Spill-Over for spot_fleet

**Date:** 2026-11-24
**Estimated LOC:** ~400
**Related PR:** https://github.com/scylladb/scylla-cluster-tests/pull/15640

## Problem

`instance_provision: spot_fleet` sends each AZ's DB nodes as one all-or-nothing EC2 Fleet request
(`MinTargetCapacity` = count, `SingleAvailabilityZone`). AWS checks that minimum against each instance
type separately, not against their sum. Run #6 of the 40-60 scale job (test id
`161dcc2b-68fd-45ab-8e88-c11b85e10892`) shows it:
- AWS rejected `i7i.large` and `i4i.large` each with "Unable to fulfill request due to
  MinTargetCapacity constraints".
- It then launched all 40 nodes as `i3en.large`.
- Both growth requests (10 nodes each) also came back single-type, `i7i.large` and then `i4i.large`.

AWS's documentation doesn't say whether the minimum applies to the sum or to each type. Every
documented example that sets a minimum is single-type.

So the alternatives don't add up: an AZ's whole count needs one instance type with that much spare
spot capacity. That's fine for 40 nodes, but the 450-500 job puts 450 nodes in one AZ. When no single
type has the room, the request fails although the types together might.

## Approach

**Batches.** Split each request into batches of 10 nodes (`EC2_FLEET_BATCH_SIZE`).
- Each batch is its own all-or-nothing EC2 Fleet request with the full instance type list, as today,
  so AWS picks the type for each batch.
- Up to 5 batches are in flight at a time (`EC2_FLEET_MAX_PARALLEL_REQUESTS`).
- Because each batch can come from a different type, capacity adds up across types.
- The 1000-instance cap on one request no longer limits SCT.

**The AZ is exhausted when a batch fails for capacity.** That batch offered every type, so no type has
10 spare in the AZ. Only capacity errors count:
- Transient errors (`RequestLimitExceeded`, `InternalError`, `ServiceUnavailable`) are retried in place,
  as today.
- Any other error (configuration, permission) terminates everything the call launched and raises.
- Batches already in flight when the AZ is exhausted keep whatever they launch.

**Spill-over to the next AZ, only for logical racks.** With `simulated_racks > 0` (all scale jobs), racks
are assigned by node index rather than by AZ. The unlaunched batches then go to the next AZ, in the
order of `AZResolver.get_fallback_candidates()`.
- With racks that are AZs (`simulated_racks: 0`), spill-over would put a rack's nodes in another AZ.
  There, an exhausted AZ ends the call as today: everything this call launched is terminated, and the
  existing whole-cluster AZ fallback runs.
- Only the DB cluster spills. Loaders and the monitor stay in the configured AZ.

**Flow:**
`count -> batches of 10 -> up to 5 in flight in AZ a -> a batch fails for capacity -> AZ a exhausted ->
remaining batches go to AZ b -> ... -> count reached` or `every AZ exhausted -> terminate everything this
call launched -> raise -> existing region fallback, if enabled`.

**Both provisioning paths batch and spill:**
- **Upfront path** (`provision-resources`): `DBCluster` provisions the spilled batches with instance
  parameters (subnet) built for the next AZ. The nodes' tags (`NodeIndex`, names) continue across
  AZs.
- **Mid-test path** (`add_nodes` during growth and nemesis): `AWSCluster` looks up the next AZ's SCT
  subnet in the region with `AwsRegion.sct_subnet()`, and uses the same security groups.
- **One launch template per AZ**, shared by that AZ's batches. Today each request creates and
  deletes its own. The subnet sits in the template's network interfaces, which pin the AZ.

**The test finds its nodes in every AZ.** With logical racks, `AWSCluster._get_instances()` returns
the pre-provisioned DB instances from every AZ the cluster landed in (the configured AZ first). Today
it reads only the first AZ. Nodes keep their racks, `NodeIndex % racks`, so the topology, RF=3
placement and the stress commands don't change.

**Reporting.** Outcome records are kept per AZ and per instance type actually launched. One record is
kept for each spilled AZ.

**Not changed:**
- The alternatives list.
- No fallback to on-demand for spot_fleet.
- Plain `spot` keeps its batches of 10 plain spot requests (`SPOT_CNT_LIMIT`), single type, no
  spill-over.

**Known costs:**
- A spilled cluster replicates, streams and serves stress across AZs. AWS charges for inter-AZ data,
  and latency rises a little. That's acceptable for the scale jobs, not for performance tests, which
  don't use spot_fleet.
- A cluster mixes types more often, now also within the initial provisioning.

**Needs Investigation:**
- Features tied to one AZ: capacity reservations, dedicated hosts, placement groups. The plan is to
  turn spill-over off when any of them is enabled. The scale jobs use none of them.
- Nemeses and checks that read `availability_zone` for DB nodes. Audit them, e.g. the network
  disruptions and the node-replacement paths that rebuild a node in the configured AZ.
- CreateFleet throttling with 5 requests in flight across several clusters at once. The existing
  bounded retry covers single requests, not sustained throttling.

## Files to Modify

- `sdcm/provision/aws/constants.py` -- `EC2_FLEET_BATCH_SIZE`, `EC2_FLEET_MAX_PARALLEL_REQUESTS`
- `sdcm/provision/aws/utils.py` -- `provision_ec2_fleet()` sends the batches in parallel within one AZ,
  and reports what it launched and whether the AZ was exhausted
- `sdcm/provision/aws/provisioner.py` -- `AWSInstanceProvisioner` keeps a spilled AZ's launched
  instances instead of rolling them back, and terminates all of them when every AZ is exhausted
- `sdcm/sct_provision/aws/cluster.py` -- `DBCluster.provision()` sends the remaining batches to the
  next AZ, with instance parameters and node tags for it
- `sdcm/sct_provision/aws/instance_parameters_builder.py` -- builds parameters for an AZ outside the
  configured list
- `sdcm/cluster_aws.py` -- `_create_spot_instances()` spills mid-test batches into the next AZ;
  `_get_instances()` reads every AZ with logical racks
- `sdcm/ec2_client.py` -- `create_spot_fleet()` takes the next AZ's subnet
- `unit_tests/unit/test_aws_ec2_fleet_provisioner.py`, `unit_tests/unit/test_aws_spot_provisioning.py`
  -- batching, parallelism, AZ exhaustion, transient retries, terminate-everything when exhausted
- `unit_tests/unit/test_legacy_spot_fleet.py` -- mid-test spill-over
- `unit_tests/unit/test_cluster_aws.py` -- `_get_instances()` across AZs with logical and with
  AZ-based racks
- `docs/plans/mini-plans/2026-08-03-ec2-fleet-multi-instance-type.md` -- point at this plan
- `docs/cross-cloud-sizing.md` -- correct the "one request may mix types" description

## Verification

- [ ] Unit tests pass: `uv run python -m pytest unit_tests/unit/test_aws_ec2_fleet_provisioner.py
      unit_tests/unit/test_aws_spot_provisioning.py unit_tests/unit/test_legacy_spot_fleet.py
      unit_tests/unit/test_cluster_aws.py -v`
- [ ] 45 nodes with batch 10 and 5 in flight: three batches succeed in `a`, the fourth 10 and the
      final 5 fail; both then succeed in `b`. The result is 30 nodes in `a` and 15 in `b` (asserted on
      the mocked `create_fleet` calls)
- [ ] Every AZ exhausted: every instance the call launched, in every AZ, is terminated, and the call
      raises
- [ ] With `simulated_racks: 0`, an exhausted AZ doesn't spill over
- [ ] A transient error in one batch is retried in the same AZ and doesn't count as exhaustion
- [ ] A live `scale-40-60` run provisions and grows; the logs show batches of 10, and the DB nodes are
      found in every AZ they landed in
- [ ] A live `scale-450-500` run gets 450 nodes in its first AZ, or spills to a second AZ instead of
      failing
- [ ] `uv run sct.py pre-commit` passes
