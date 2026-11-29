#!groovy

// Tear the minicloud container down at the end of a build, and keep its log.
//
// LOCAL-AGENT TOPOLOGY ONLY, by design: in runner topology the container lives on the
// sct-runner and dies with it when 'Clean SCT Runners' terminates the instance - its logs are
// collected earlier by the regular collect-logs stage, which executes on the runner. This
// helper inspects the local docker daemon and is a deliberate no-op there (guarded on
// ./sct_runner_ip below), so callers can keep it unconditional in their `finally`.
//
// ORDERING IS LOAD-BEARING: this must be the *last* teardown step, after log collection. The
// container runs with --network host but not --pid host, so QEMU shares its PID namespace and
// `docker rm -f` kills every guest with it - collect_minicloud_logs() needs them alive.
//
// Honours the post_behavior_* keep modes, because on minicloud the container IS the cluster:
// `docker rm -f` takes every guest with it, so removing it while 'Clean resources' has just
// reported the nodes preserved would make keep/keep-on-failure silently untrue. Same rule as
// cleanSctRunners (all three post_behavior_* set to keep), plus keep-on-failure on a build that
// did not succeed - the case those modes exist for.
//
// Always safe to call: it is a no-op when there is no container, so callers can put it in a
// `finally` without guarding.
//
// `logsSubdir` keeps parallel branches of one build apart: they archive into the same build, so
// without it the last one to finish overwrites the others' minicloud-logs/ (SCT-1145). Callers
// with a single branch leave it empty and keep the flat layout.
def call(Map params = [:], Object build = null, String logsSubdir = '') {
    def logsDir = logsSubdir ? "minicloud-logs/${logsSubdir}" : 'minicloud-logs'
    def keepAlways = ['db_nodes', 'loader_nodes', 'monitor_nodes'].every {
        params."post_behavior_${it}" == 'keep'
    }
    def buildFailed = build != null && build.currentResult != 'SUCCESS'
    def keepOnFailure = buildFailed && ['db_nodes', 'loader_nodes', 'monitor_nodes'].any {
        params."post_behavior_${it}" == 'keep-on-failure'
    }
    def keepGuests = keepAlways || keepOnFailure

    sh """#!/bin/bash
# Teardown must never fail a build that has already produced its result.
set +e
set -x

# Runner topology: the container is on the runner, not on this builder - nothing to do here.
if [[ -n "\$(cat sct_runner_ip 2>/dev/null)" ]] ; then
    echo "runner topology: the minicloud container lives on the sct-runner and is torn down with it"
    exit 0
fi

if ! docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx minicloud ; then
    echo "no minicloud container to stop"
    # a start that failed before the minicloud container ran can still leave the exporter (SCT-1719)
    docker rm -f minicloud-node-exporter 2>/dev/null || true
    exit 0
fi

# Capture the log before removing the container - this is the only place the emulator's own view of
# the run survives, and it is what tells you whether guests failed to boot or the API rejected a
# call. Bounded: a long run can produce a lot.
# The workspace outlives the build on a static agent: start from an empty dir, or whatever an
# earlier build left in it is archived again as if it belonged to this one. Only this caller's
# own slice - a sibling branch may be writing its subdir right now - and only that slice is
# archived below, so a stale sibling subdir left by an older build never ships either.
rm -rf ./${logsDir}
mkdir -p ./${logsDir}
docker logs --tail 5000 minicloud > ./${logsDir}/minicloud-container.log 2>&1
echo "--- last 50 lines of the minicloud container log ---"
tail -50 ./${logsDir}/minicloud-container.log

# Every guest's serial console, straight off the builder's state dir. minicloud runs each VM
# with `-serial file:<state_dir>/instances/<id>/serial.log` and keeps that file after the
# instance is gone, so this is the only view inside a node SCT never managed to SSH into -
# where every per-node archive comes back empty and the container log only shows the API side.
# The state dir is read off the container's own bind mount, so a non-default
# minicloud_state_dir is picked up without this needing to know about it.
# The dir is shared with earlier builds on this agent - an aborted one leaves its guests behind for
# days - so only serial logs written since this container was created belong to this run. Created,
# not StartedAt, so a restart of the same container does not drop the guests launched before it.
# If the time cannot be read, fall back to collecting everything rather than nothing.
MINICLOUD_MOUNT_TEMPLATE='{{range .Mounts}}{{if eq .Destination "/root/.cache/minicloud"}}{{.Source}}{{end}}{{end}}'
MINICLOUD_STATE_DIR="\$(docker inspect minicloud --format "\${MINICLOUD_MOUNT_TEMPLATE}" 2>/dev/null)"
RUN_START_MARKER="\$(mktemp)"
trap 'rm -f "\${RUN_START_MARKER}"' EXIT
MINICLOUD_CREATED="\$(docker inspect minicloud --format '{{.Created}}' 2>/dev/null)"
touch -d "\${MINICLOUD_CREATED:-@0}" "\${RUN_START_MARKER}" 2>/dev/null || touch -d @0 "\${RUN_START_MARKER}"
if [[ -d "\${MINICLOUD_STATE_DIR}/instances" ]] ; then
    for serial in "\${MINICLOUD_STATE_DIR}"/instances/*/serial.log ; do
        [[ -f "\$serial" ]] || continue
        [[ "\$serial" -nt "\${RUN_START_MARKER}" ]] || continue
        instance_id="\$(basename "\$(dirname "\$serial")")"
        cp "\$serial" "./${logsDir}/minicloud-serial-\${instance_id}.log"
    done
    echo "collected \$(ls -1 ./${logsDir}/minicloud-serial-*.log 2>/dev/null | wc -l) guest serial log(s) from this run"
else
    echo "no minicloud instances dir found (state dir: \${MINICLOUD_STATE_DIR:-unknown}) - no guest serial logs"
fi

if [[ "${keepGuests}" == "true" ]] ; then
    # The container is the cluster here: removing it would destroy the very nodes the
    # post_behavior_* settings asked to keep. Left running, and left for the next build's
    # minicloudReclaim to collect - so "keep" on a shared agent means "until the next build".
    echo "post_behavior_* asks to keep the nodes: leaving the minicloud container and its guests running"
    echo "inspect with: docker logs minicloud ; ssh into the guests from this agent"
    exit 0
fi

# Kills the emulator and every guest inside it.
docker rm -f minicloud
# started next to minicloud on lab agents to serve the host metrics (SCT-1719)
docker rm -f minicloud-node-exporter 2>/dev/null || true

# Leave ~/.cache/minicloud/amis alone: it is the expensive, reusable part. See minicloudReclaim.
exit 0
"""
    archiveArtifacts artifacts: "${logsDir}/**", allowEmptyArchive: true
}
