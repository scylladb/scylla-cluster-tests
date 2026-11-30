#!groovy

// Tear the minicloud container down at the end of a build, and keep its log.
//
// The work is `sct.py minicloud down`'s, in sdcm/utils/minicloud/host.py, run with the agent's
// python3: save the container log and this run's guest serial logs, then `docker rm -f`.
//
// LOCAL-AGENT TOPOLOGY ONLY, by design: in runner topology the container lives on the
// sct-runner and dies with it when 'Clean SCT Runners' terminates the instance - its logs are
// collected earlier by the regular collect-logs stage, which executes on the runner. This
// helper is a deliberate no-op there (guarded on ./sct_runner_ip below), so callers can keep it
// unconditional in their `finally`.
//
// ORDERING IS LOAD-BEARING: this must be the *last* teardown step, after log collection. The
// container runs with --network host but not --pid host, so QEMU shares its PID namespace and
// `docker rm -f` kills every guest with it - collect_minicloud_logs() needs them alive.
//
// Honours the post_behavior_* keep modes, because on minicloud the container IS the cluster:
// `docker rm -f` takes every guest with it, so removing it while 'Clean resources' has just
// reported the nodes preserved would make keep/keep-on-failure silently untrue. Same rule as
// cleanSctRunners (all three post_behavior_* set to keep), plus keep-on-failure on a build that
// did not succeed - the case those modes exist for. A kept container is left for the next
// build's minicloudReclaim, so "keep" on a shared agent means "until the next build".
//
// `logsSubdir` keeps parallel branches of one build apart: they archive into the same build, so
// without it the last one to finish overwrites the others' minicloud-logs/ (SCT-1145).
def call(Map params = [:], Object build = null, String logsSubdir = '') {
    def logsDir = logsSubdir ? "minicloud-logs/${logsSubdir}" : 'minicloud-logs'
    def keepAlways = ['db_nodes', 'loader_nodes', 'monitor_nodes'].every {
        params."post_behavior_${it}" == 'keep'
    }
    def buildFailed = build != null && build.currentResult != 'SUCCESS'
    def keepOnFailure = buildFailed && ['db_nodes', 'loader_nodes', 'monitor_nodes'].any {
        params."post_behavior_${it}" == 'keep-on-failure'
    }
    def keepFlag = (keepAlways || keepOnFailure) ? '--keep' : ''

    sh """#!/bin/bash
# Teardown must never fail a build that has already produced its result.
set +e
set -x

if [[ -n "\$(cat sct_runner_ip 2>/dev/null)" ]] ; then
    echo "runner topology: the minicloud container lives on the sct-runner and is torn down with it"
    exit 0
fi

python3 -m sdcm.utils.minicloud.host down --logs-dir ./${logsDir} ${keepFlag}
tail -50 ./${logsDir}/minicloud-container.log 2>/dev/null
exit 0
"""
    archiveArtifacts artifacts: "${logsDir}/**", allowEmptyArchive: true
}
