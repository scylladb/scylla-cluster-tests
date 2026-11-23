# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2022 ScyllaDB

import logging
import os
from typing import Any, List

from sdcm.provision import provisioner_factory
from sdcm.provision.common.fallback import is_region_fallback_enabled
from sdcm.provision.common.spot_outcome import record_spot_provision_outcome
from sdcm.provision.gce import region_fallback as gce_region_fallback
from sdcm.provision.gce.region_fallback import current_datacenters, is_capacity_error
from sdcm.provision.gce.zone_resolver import GceAZResolver
from sdcm.provision.helpers.cloud_init import wait_cloud_init_completes
from sdcm.provision.provisioner import (
    InstanceConfigurationError,
    InstanceDefinition,
    OperationPreemptedError,
    PricingModel,
    Provisioner,
    ProvisionError,
    ProvisionUnrecoverableError,
    VmInstance,
)
from sdcm.remote import RemoteCmdRunnerBase
from sdcm.sct_config import SCTConfiguration
from sdcm.sct_events.system import SpotTerminationEvent
from sdcm.sct_provision import region_definition_builder
from sdcm.test_config import TestConfig
from sdcm.utils.decorators import retrying
from sdcm.utils.parallel_object import ParallelObject

LOGGER = logging.getLogger(__name__)

MAX_PROVISION_WAIT_WORKERS = 50
PROVISION_WAIT_TIMEOUT = 30 * 60


@retrying(n=3, sleep_time=5, allowed_exceptions=(ProvisionError,))
def provision_with_retry(
    provisioner: Provisioner, definitions: List[InstanceDefinition], pricing_model: PricingModel
) -> List[VmInstance]:
    return provisioner.get_or_create_instances(definitions=definitions, pricing_model=pricing_model)


def _record_outcome(
    provisioner: Provisioner,
    definitions: List[InstanceDefinition],
    requested: str,
    realized: str | None,
) -> None:
    """Report the spot-vs-on-demand outcome for one region's worth of instances, one record per type.

    A region's batch is not homogeneous - it is the DB nodes, the loaders and the monitor together - so
    naming it after `definitions[0]` labels the whole thing with whichever type happens to come first.
    That is actively misleading on the failure path: a loader that could not be created gets reported as
    `instance_type=<db type> count=9`, and the obvious conclusion from that line ("the DB machine type
    cannot do spot") is wrong. Group by type so each line names something that was really requested.
    """
    counts: dict[str | None, int] = {}
    for definition in definitions:
        counts[definition.type] = counts.get(definition.type, 0) + 1
    for instance_type, count in (counts or {None: 0}).items():
        record_spot_provision_outcome(
            requested=requested,
            realized=realized,
            region=provisioner.region,
            availability_zone=provisioner.availability_zone,
            instance_type=instance_type,
            count=count,
        )


def _was_reclaimed(provisioner: Provisioner, name: str) -> bool:
    """`provisioner.was_reclaimed`, answering False when the cloud API fails, so its error never hides the real one."""
    try:
        return provisioner.was_reclaimed(name)
    except Exception:  # noqa: BLE001
        LOGGER.warning("Could not check whether %s was reclaimed", name, exc_info=True)
        return False


def provision_instances_with_fallback(
    provisioner: Provisioner,
    definitions: List[InstanceDefinition],
    pricing_model: PricingModel,
    fallback_on_demand: bool,
) -> List[VmInstance]:
    # What the test asked for, before any fallback gets a chance to change it. The downgrade below is silent
    # by nature - provisioning succeeds either way - so this is the only point where the difference is
    # knowable, and without recording it the spot-vs-on-demand spend split stays unmeasured on every backend
    # that provisions through here (GCE, Azure, OCI).
    requested = pricing_model.value
    realized = requested
    try:
        preempted = False
        try:
            provision_with_retry(provisioner, definitions=definitions, pricing_model=pricing_model)
        except OperationPreemptedError:
            if not (pricing_model.is_spot() and fallback_on_demand):
                raise
            preempted = True
        # Outside the `except`: a failed on-demand retry must not chain the preemption into its traceback,
        # or `spot-retry-decision` reads the failure as a spot reclaim (SCT-707).
        if preempted:
            LOGGER.warning("Spot instances were preempted during provisioning, falling back to on-demand")
            # Rebinding matters beyond this retry: the `get_or_create_instances` call below is handed
            # this same variable, and it defaults to spot, so leaving it unchanged would re-create any
            # uncached definition at exactly the pricing that just failed.
            pricing_model = PricingModel.ON_DEMAND
            realized = pricing_model.value
            provision_with_retry(provisioner, definitions=definitions, pricing_model=pricing_model)
    except Exception:
        # Report before re-raising: this path raises rather than returning empty, so recording afterwards
        # would mean the total-failure case - the one worth alerting on - is the one never recorded.
        _record_outcome(provisioner, definitions, requested, realized=None)
        raise
    _record_outcome(provisioner, definitions, requested, realized=realized)

    # The pricing model has to be handed over explicitly: `get_or_create_instances` defaults to spot,
    # so a definition that is not in the provisioner cache yet would be re-created at spot pricing -
    # exactly the pricing that just failed.
    provisioned_instances = provisioner.get_or_create_instances(definitions=definitions, pricing_model=pricing_model)

    def wait_instance_ready(definition_and_vm: tuple[InstanceDefinition, VmInstance]) -> None:
        definition, v_m = definition_and_vm
        if definition.use_public_ip:
            hostname = v_m.public_ip_address if v_m.public_ip_address else v_m.private_ip_address
        else:
            hostname = v_m.private_ip_address
        ssh_login_info = {
            "hostname": hostname,
            "user": v_m.user_name,
            "key_file": f"~/.ssh/{v_m.ssh_key_name}",
        }
        remoter = RemoteCmdRunnerBase.create_remoter(**ssh_login_info)
        try:
            wait_cloud_init_completes(remoter=remoter, instance=v_m)
        except Exception:
            _save_console(provisioner, v_m.name)
            # No node exists yet to watch for reclaims, so ask the cloud, or SCT-707 retries nothing.
            if pricing_model.is_spot() and _was_reclaimed(provisioner, v_m.name):
                SpotTerminationEvent(
                    node=v_m.name, message="Spot VM reclaimed while waiting for cloud-init"
                ).publish_or_dump(default_logger=LOGGER)
            raise
        # todo: wait for scylla-machine-image service to complete if instance is scylla-db?

    # Wait for cloud-init on all the nodes at once, at most MAX_PROVISION_WAIT_WORKERS at a time.
    # wait_cloud_init_completes bounds each of its attempts, so PROVISION_WAIT_TIMEOUT is only a
    # backstop. A failure on any node fails provisioning once the waits have ended.
    instance_pairs = list(zip(definitions, provisioned_instances))
    if instance_pairs:
        ParallelObject(
            objects=instance_pairs,
            timeout=PROVISION_WAIT_TIMEOUT,
            num_workers=min(len(instance_pairs), MAX_PROVISION_WAIT_WORKERS),
        ).run(wait_instance_ready, ignore_exceptions=False)
    return provisioned_instances


def _save_console(provisioner: Provisioner, name: str) -> None:
    """Save the console of an instance whose SSH never came up, for the log collector (SCT-1471).

    No node object exists yet, so neither its console checker nor its init failure saves it. The
    collector finds `<name>/console_output.log` anywhere under the test logdir.
    """
    try:
        if checker := provisioner.console_checker(name, os.path.join(TestConfig.logdir(), name)):
            checker.stop()  # stop() of a checker never started fetches and saves the console once
    except Exception:  # noqa: BLE001
        LOGGER.warning("Failed to save the console of %s", name, exc_info=True)


def provision_sct_resources(params: SCTConfiguration, test_config: TestConfig, **provisioner_config: Any) -> None:
    """Provision instances per SCT config, with optional backend region fallback and placement handoff.

    Backends that support whole-cluster region fallback (currently GCE) get a pre-provision zone/AZ
    resolve, drive provisioning through the shared region-fallback loop for a single-region config,
    and persist the resolved placement so a later Run Test step picks up any relocated region or zone. Other
    backends (AWS uses its own layout; Azure/OCI have no fallback yet) provision once, unchanged - the
    shared shape is ready for them to opt in.
    """

    def provision_once() -> None:
        _provision_sct_resources_once(params=params, test_config=test_config, **provisioner_config)

    if params.get("cluster_backend") == "gce":
        _provision_gce_resources(params, test_config, provision_once)
    else:
        provision_once()


def _provision_sct_resources_once(params: SCTConfiguration, test_config: TestConfig, **provisioner_config: Any) -> None:
    """Provision every region's instances once in the currently configured region/AZ."""
    builder = region_definition_builder.get_builder(params=params, test_config=test_config)
    definitions_per_region = builder.build_all_region_definitions()
    pricing_model = PricingModel(params.get("instance_provision"))
    provision_fallback_on_demand = params.get("instance_provision_fallback_on_demand")
    for request in definitions_per_region:
        # Merge backend-specific configuration with provided provisioner config
        backend_config = dict(provisioner_config)
        if request.provisioner_config:
            backend_config.update(request.provisioner_config)

        provisioner = provisioner_factory.create_provisioner(
            backend=request.backend,
            test_id=request.test_id,
            region=request.region,
            availability_zone=request.availability_zone,
            **backend_config,
        )
        provision_instances_with_fallback(
            provisioner=provisioner,
            definitions=request.definitions,
            pricing_model=pricing_model,
            fallback_on_demand=provision_fallback_on_demand,
        )


def _is_capacity_exhaustion(exc: BaseException) -> bool:
    """True when provisioning gave up for lack of capacity rather than for a configuration problem.

    Two shapes reach here. The capacity error itself, when region fallback is disabled or re-raised;
    and the ``ProvisionUnrecoverableError`` the region-fallback loop raises once every candidate region
    is exhausted - that one names its cause only inside the message, so the type is all there is to go
    on. ``InstanceConfigurationError`` shares that base class but means the request itself is invalid,
    and no amount of capacity will fix it.
    """
    if isinstance(exc, InstanceConfigurationError):
        return False
    return is_capacity_error(exc) or isinstance(exc, ProvisionUnrecoverableError)


def _provision_with_on_demand_last_resort(
    *, params: SCTConfiguration, test_id: str, network_name: str, provision: Any
) -> None:
    """Run `provision`; if spot capacity ran out everywhere, ask for the same cluster on-demand, once.

    `provision_instances_with_fallback` downgrades only on `OperationPreemptedError`, which is a
    *running* instance being reclaimed. A spot request that never got capacity raises
    `ZoneResourcesExhaustedError` instead and so never reached that downgrade - a GCE run failed
    outright where the equivalent AWS run would have paid for on-demand and carried on.

    It deliberately runs outermost, after zone and region fallback are both exhausted: downgrading any
    earlier would pay on-demand prices for a cluster that some other zone or region still had spot
    capacity for, which is the opposite of what the spot work is for.
    """
    try:
        provision()
        return
    except Exception as exc:  # noqa: BLE001
        # Compared as a string rather than through PricingModel: an unrecognised value would raise from
        # inside this handler and replace the real provisioning failure with a ValueError about an enum.
        if params.get("instance_provision") == PricingModel.ON_DEMAND.value:
            raise
        if not params.get("instance_provision_fallback_on_demand") or not _is_capacity_exhaustion(exc):
            raise
        LOGGER.warning("No spot capacity in any eligible zone or region (%s); retrying the cluster on-demand", exc)

    # The retry reuses every instance name verbatim, so whatever the failed attempt left behind has to go
    # first - and `restore_region()` has already put the configured placement back, so this sweeps the
    # region the retry is about to use.
    for region in dict.fromkeys(current_datacenters(params)):
        gce_region_fallback.cleanup_region(test_id, region, network_name=network_name)
    params["instance_provision"] = PricingModel.ON_DEMAND.value
    provision()


def _provision_gce_resources(params: SCTConfiguration, test_config: TestConfig, provision_once: Any) -> None:
    """GCE provisioning: upfront zone filter, optional zone/region fallback, placement handoff.

    Capacity exhaustion escalates in two steps, each independently gated by its own config flag:
    ``fallback_to_next_availability_zone`` retries the remaining zones of the configured region, and
    only once those are gone does ``fallback_to_next_region`` relocate - the whole cluster for a
    single-region config, or just the exhausted DC for a multi-region one.

    Any final placement that differs from the configured one - a relocated region, but also a
    zone-only change from AZ fallback or from the resolver picking a zone when none is configured -
    is persisted to the resolved-placement handoff. Unlike AWS, which finds instances region-wide by
    ``test_id`` tag, GCE instance discovery is zone-scoped, so the later Run Test step (a separate
    hydra command) must be pointed at the exact zone or it provisions a duplicate cluster.
    """
    # Both baselines must be captured before the resolver runs: with no availability_zone configured
    # it picks a random valid zone, and that pick has to be detected as a change so the Run Test step
    # reuses it instead of rolling its own.
    original_region = " ".join(params.gce_datacenters) if params.gce_datacenters else None
    original_az = params.get("availability_zone")
    GceAZResolver(params).resolve()
    test_id = str(test_config.test_id())
    network_name = params.get("gce_network")

    # Zone fallback wraps the single provisioning attempt, so it is exhausted before the region loop
    # below ever sees a capacity error. The legacy cluster path has its own per-node zone retry in
    # sdcm.cluster_gce; this is the modern path's equivalent.
    provision_attempt = gce_region_fallback.provision_with_az_fallback(
        params=params,
        test_id=test_id,
        network_name=network_name,
        provision_once=provision_once,
    )

    def provision_everywhere() -> None:
        if is_region_fallback_enabled(params):
            gce_region_fallback.provision_with_fallback(
                params=params,
                test_id=test_id,
                network_name=network_name,
                provision_once=provision_attempt,
                error_factory=ProvisionUnrecoverableError,
            )
        else:
            provision_attempt()

    _provision_with_on_demand_last_resort(
        params=params, test_id=test_id, network_name=network_name, provision=provision_everywhere
    )

    region_name = " ".join(params.gce_datacenters) if params.gce_datacenters else None
    availability_zone = params.get("availability_zone")
    if region_name and (region_name != original_region or availability_zone != original_az):
        test_config.write_resolved_placement(
            params.get("reuse_cluster") or str(test_config.test_id()),
            region_name=region_name,
            availability_zone=availability_zone,
        )
