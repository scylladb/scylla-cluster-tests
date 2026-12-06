#!/bin/bash
# One entry point for every local minicloud test flow.
#
# Usage:
#   scripts/run-minicloud-test.sh [-b aws|gce|azure] [-f ami|repo|provision|upgrade|scale] [-m direct|hydra]
#
#   -b  backend to emulate: aws, gce or azure       (default: aws)
#   -f  flavor: ami       - image-based artifacts test (AMI / GCE image / Azure image)
#               repo      - deb/rpm repo-install artifacts test
#               provision - provisioning smoke test (longevity + nemesis)
#               upgrade   - rolling upgrade, 3 nodes, shrunk workloads
#               scale     - cluster grow test, 3 -> 4 nodes, shrunk workloads
#                                                   (default: ami)
#   -m  direct: run sct.py from this checkout; hydra: run inside the hydra container
#                                                   (default: direct)
#   -s  slot number (1..N): run beside other slots on the same host, fully separated. The slot
#       gets its own minicloud container (minicloud-<slot>) in its own network namespace, its own
#       API port (5000+<slot>), and runs the test through hydra inside that namespace. Its
#       container, and every guest in it, is removed when the script exits. Linux only, and
#       needs a minicloud image that sets up its network in the namespace.
#
# Required env (per flavor):
#   SCT_SCYLLA_VERSION      - e.g. 2026.2  (or SCT_AMI_ID_DB_SCYLLA / SCT_GCE_IMAGE_DB / SCT_AZURE_IMAGE_DB for ami)
#   GCS_KEY_FILE / GOOGLE_APPLICATION_CREDENTIALS - GCE backend only (image export)
#   SCT_AZURE_IMAGE_DB      - Azure backend, every flavor, unless SCT_SCYLLA_VERSION is a released version
#                             (e.g. 2026.1, resolved to its community gallery image on real Azure):
#                             a marketplace URN publisher:offer:sku:version,
#                             e.g. scylladb1631195365807:scylladb-enterprise-vm:scylla-enterprise-vm:2026.3.3
#                             (a 'latest' version is rejected: the Scylla version is read from the URN)
#
#   upgrade flavor also needs the target to upgrade *to*, one of:
#     SCT_NEW_SCYLLA_REPO   - repo URL of the target build (works on every backend)
#     SCT_NEW_VERSION       - target version; GCE only, unsupported for AWS AMIs
#   with SCT_SCYLLA_VERSION (or SCT_AMI_ID_DB_SCYLLA / SCT_GCE_IMAGE_DB / SCT_AZURE_IMAGE_DB) as the base to
#   start from. e.g.
#     SCT_SCYLLA_VERSION=2026.1 SCT_NEW_SCYLLA_REPO=<url> scripts/run-minicloud-test.sh -f upgrade
#
# Optional env:
#   SCT_TEST_CASE           - override the flavor's default test-case yaml
#   SCT_MINICLOUD_*         - any documented minicloud_* config option, e.g.
#                             SCT_MINICLOUD_LIGHTWEIGHT_MEMORY / _VCPUS to resize the db guests,
#                             SCT_MINICLOUD_LIGHTWEIGHT_MEMORY_LOADER / _MONITOR (and the _VCPUS_
#                             ones) for the loader and monitor
#   SCT_N_DB_NODES / SCT_CLUSTER_TARGET_SIZE - scale flavor: grow further on a bigger host.
#                             Every added db node costs another minicloud_lightweight_memory.
#
# The container is started via `sct.py start-minicloud` (keep_alive), which owns
# preflight, host networking, region preparation and health checks.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

BACKEND="aws"
FLAVOR="ami"
MODE="direct"
SLOT=""
while getopts "b:f:m:s:h" opt; do
    case "$opt" in
        b) BACKEND="$OPTARG" ;;
        f) FLAVOR="$OPTARG" ;;
        m) MODE="$OPTARG" ;;
        s) SLOT="$OPTARG" ;;
        h) awk '/^#/ {print; next} {exit}' "$0"; exit 0 ;;
        *) exit 5 ;;
    esac
done

# EXTRA_CONFIGS are layered between the test-case and configurations/minicloud.yaml, so a
# flavor can shrink a production test-case instead of duplicating it.
EXTRA_CONFIGS=()
case "$FLAVOR" in
    ami)
        TEST="artifacts_test.ArtifactsTest.test_scylla_service"
        case "$BACKEND" in
            gce)   DEFAULT_CASE="test-cases/artifacts/gce-image.yaml" ;;
            azure) DEFAULT_CASE="test-cases/artifacts/azure-image.yaml" ;;
            *)     DEFAULT_CASE="test-cases/artifacts/ami.yaml" ;;
        esac
        ;;
    repo)
        TEST="artifacts_test.ArtifactsTest.test_scylla_service"
        DEFAULT_CASE="test-cases/artifacts/ubuntu2604.yaml"
        ;;
    provision)
        TEST="longevity_test.LongevityTest.test_custom_time"
        # The minicloud-specific case, not test-cases/PR-provision-test.yaml: the generic one
        # keeps the gce_config.yaml default of 4 local SSDs, which the emulated GCE path
        # (qcow2-backed disks, no NVMe passthrough) cannot serve.
        DEFAULT_CASE="test-cases/minicloud-provision-test.yaml"
        ;;
    upgrade)
        # Same test the rollingUpgradePipeline runs in CI, so a local pass means something.
        TEST="upgrade_test.UpgradeTest.test_rolling_upgrade"
        DEFAULT_CASE="test-cases/upgrades/rolling-upgrade.yaml"
        # 6 nodes x i4i.2xlarge and 20M-row workloads do not fit on one host - the overlay cuts
        # the cluster to 3 nodes and the workloads to what a 1-vCPU guest can serve.
        EXTRA_CONFIGS=(configurations/minicloud/rolling-upgrade.yaml)
        ;;
    scale)
        # The cluster-growth test proper: starts at n_db_nodes and adds nodes under load until it
        # reaches cluster_target_size. Same test and test-case as
        # jenkins-pipelines/oss/raft/scale-40-60-cluster-test.jenkinsfile.
        TEST="grow_cluster_test.GrowClusterTest.test_grow_x_to_y"
        DEFAULT_CASE="test-cases/scale/scale-cluster.yaml"
        # Production is 15 db nodes growing to 25 - 106GiB of guests at the peak. The overlay cuts
        # that to 3 -> 4 nodes and sizes the load down to what a 1-vCPU guest can serve.
        EXTRA_CONFIGS=(configurations/minicloud/scale-cluster.yaml)
        ;;
    *) echo "ERROR: unknown flavor '$FLAVOR' (ami|repo|provision|upgrade|scale)" >&2; exit 5 ;;
esac
TEST_CASE="${SCT_TEST_CASE:-$DEFAULT_CASE}"
# A --config given by the caller replaces the overlay's base, so do not shrink someone else's yaml.
[[ -n "${SCT_TEST_CASE:-}" ]] && EXTRA_CONFIGS=()
# The backend overlay carries values the backend cannot run without, so it survives a custom test-case.
BACKEND_CONFIGS=()
[[ "$BACKEND" == "azure" ]] && BACKEND_CONFIGS=(configurations/minicloud/azure.yaml)
# SCT_TEST_CASE is this script's option, not an SCT config option: sct.py rejects unknown SCT_* env vars.
unset SCT_TEST_CASE

if [[ "$FLAVOR" != "provision" && -z "${SCT_SCYLLA_VERSION:-}" &&
      -z "${SCT_AMI_ID_DB_SCYLLA:-}" && -z "${SCT_GCE_IMAGE_DB:-}" && -z "${SCT_AZURE_IMAGE_DB:-}" ]]; then
    echo "ERROR: set SCT_SCYLLA_VERSION=x.y.z (or SCT_AMI_ID_DB_SCYLLA / SCT_GCE_IMAGE_DB / SCT_AZURE_IMAGE_DB)" >&2
    exit 5
fi

# a released Scylla version resolves to its community gallery image on real Azure; anything else needs a URN
if [[ "$BACKEND" == "azure" && -z "${SCT_AZURE_IMAGE_DB:-}" && -z "${SCT_SCYLLA_VERSION:-}" ]]; then
    echo "ERROR: the azure backend needs a released SCT_SCYLLA_VERSION (e.g. 2026.1) or SCT_AZURE_IMAGE_DB=<publisher:offer:sku:version>" >&2
    exit 5
fi

if [[ "$FLAVOR" == "upgrade" ]]; then
    # Without a target the test provisions the whole cluster and only then discovers it has
    # nothing to upgrade to.
    if [[ -z "${SCT_NEW_SCYLLA_REPO:-}" && -z "${SCT_NEW_VERSION:-}" ]]; then
        echo "ERROR: the upgrade flavor needs a target: set SCT_NEW_SCYLLA_REPO=<repo url>" >&2
        echo "       (or SCT_NEW_VERSION=x.y.z on the gce backend), with SCT_SCYLLA_VERSION" >&2
        echo "       as the base version to start from" >&2
        exit 5
    fi
    # sct_config rejects new_version for AWS AMIs - catch it here rather than after provisioning.
    if [[ -n "${SCT_NEW_VERSION:-}" && "$BACKEND" == "aws" ]]; then
        echo "ERROR: SCT_NEW_VERSION is not supported for AWS AMIs - use SCT_NEW_SCYLLA_REPO" >&2
        exit 5
    fi
fi

# The same default port as MINICLOUD_PORT in sdcm/utils/minicloud/endpoint.py.
[[ "$(uname -s)" == "Darwin" ]] && DEFAULT_PORT=5050 || DEFAULT_PORT=5000
if [[ -n "$SLOT" ]]; then
    if [[ ! "$SLOT" =~ ^[1-9][0-9]?$ ]]; then
        echo "ERROR: -s takes a slot number from 1 to 99, got '$SLOT'" >&2
        exit 5
    fi
    if [[ "$(uname -s)" == "Darwin" ]]; then
        echo "ERROR: -s needs Linux network namespaces" >&2
        exit 5
    fi
    # The guests are reachable only from inside the slot's namespace, so the test runs there.
    MODE="hydra"
    # The port keeps the slots apart in the shared state dir too: minicloud names its pid file,
    # log and S3 store after it.
    DEFAULT_PORT=$((5000 + SLOT))
    export SCT_MINICLOUD_CONTAINER_NAME="minicloud-$SLOT"
    export SCT_MINICLOUD_OWN_NETNS=true
fi
export SCT_MINICLOUD_ENDPOINT_URL="${SCT_MINICLOUD_ENDPOINT_URL:-http://localhost:$DEFAULT_PORT}"
# AMIs live in eu-west-1 (minicloud validates uncached AMIs against its own region)
[[ "$BACKEND" == "aws" ]] && export SCT_REGION_NAME="${SCT_REGION_NAME:-eu-west-1}"
[[ "$BACKEND" == "azure" ]] && export SCT_AZURE_REGION_NAME="${SCT_AZURE_REGION_NAME:-eastus}"
# local-dev conveniences — CI sets its own
export SCT_USE_MGMT="${SCT_USE_MGMT:-false}"
export SCT_ENABLE_ARGUS="${SCT_ENABLE_ARGUS:-false}"

if [[ ("$(uname -m)" == "arm64" || "$(uname -m)" == "aarch64") && "$BACKEND" != "aws" ]]; then
    # The gce and azure guest images are x86-64, and minicloud runs with --cross-arch=fail.
    echo "ERROR: an arm64 host supports only -b aws" >&2
    exit 5
fi

if [[ "$(uname -s)" == "Darwin" && "$MODE" == "hydra" ]]; then
    # The native minicloud and its utun device live on the host, outside the hydra container.
    echo "ERROR: macOS supports only -m direct" >&2
    exit 5
fi

if [[ "$MODE" == "hydra" ]]; then
    RUNNER=(./docker/env/hydra.sh)
else
    RUNNER=(uv run sct.py)
fi

# minicloud.yaml goes after the test-case so its values win, then the backend overlay.
# start-minicloud gets the same list, so the memory preflight sizes the test that actually runs.
# The ${a[@]+...} form keeps an empty array legal under set -u in bash 3.2, the macOS /bin/bash.
CONFIGS=("$TEST_CASE" ${EXTRA_CONFIGS[@]+"${EXTRA_CONFIGS[@]}"} configurations/minicloud.yaml ${BACKEND_CONFIGS[@]+"${BACKEND_CONFIGS[@]}"})
# An arm64 host runs arm64 guests - see configurations/minicloud/arm64.yaml.
if [[ "$(uname -m)" == "arm64" || "$(uname -m)" == "aarch64" ]]; then
    CONFIGS+=(configurations/minicloud/arm64.yaml)
fi
# macOS runs the native minicloud binary - see configurations/minicloud/macos.yaml.
if [[ "$(uname -s)" == "Darwin" ]]; then
    CONFIGS+=(configurations/minicloud/macos.yaml)
fi
CONFIG_ARGS=()
for config in "${CONFIGS[@]}"; do
    CONFIG_ARGS+=(-c "$config")
done

echo "=== minicloud $FLAVOR test | backend=$BACKEND mode=$MODE ==="
echo "=== configs: ${CONFIGS[*]} ==="

if [[ -n "$SLOT" ]]; then
    # The slot's container is the whole cluster: removing it takes every guest with it.
    # Keeps the run's exit status: a trap's own last command would otherwise replace it.
    trap 'rc=$?; docker rm -f "$SCT_MINICLOUD_CONTAINER_NAME" >/dev/null 2>&1; exit $rc' EXIT
fi

"${RUNNER[@]}" start-minicloud -b "$BACKEND" "${CONFIG_ARGS[@]}"

if [[ -n "$SLOT" ]]; then
    # minicloud0 lives inside the slot's namespace, out of the host firewall's reach.
    HYDRA_NETWORK="container:$SCT_MINICLOUD_CONTAINER_NAME" \
        "${RUNNER[@]}" run-test "$TEST" --backend "$BACKEND" "${CONFIG_ARGS[@]}"
else
    # minicloud0 exists now.
    # In hydra mode, apply the firewalld zone from the host; direct mode already handled it.
    scripts/minicloud-firewalld-zone.sh

    "${RUNNER[@]}" run-test "$TEST" --backend "$BACKEND" "${CONFIG_ARGS[@]}"
fi
