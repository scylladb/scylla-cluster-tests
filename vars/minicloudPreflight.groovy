#!groovy

// Validate that this Jenkins agent can actually host minicloud, before anything expensive runs.
//
// The checks are `sct.py minicloud preflight`'s, in sdcm/utils/minicloud/host.py: /dev/kvm
// writability for the agent process, the docker daemon, the memlock limit, minicloud0 and its
// routes, the firewalld zone, port 5000 ownership, USER/HOME and disk headroom. Every problem is
// reported in one pass, so a misconfigured agent costs one build to diagnose.
//
// They run with the agent's own python3, NOT in hydra: they are about the agent process - its
// groups, its rlimits, its environment - and a hydra container gets fresh groups and its own USER.
// host.py is stdlib only and Python 3.9 compatible for that reason.
//
// Exact RAM sizing is not here: it needs the resolved test config, so `minicloud up` checks it
// (MinicloudManager.preflight_check()).
def call(Map args = [:]) {
    def minHomeGib = args.get('minHomeGib', 80)
    def minWorkspaceGib = args.get('minWorkspaceGib', 20)

    def rc = sh(returnStatus: true, script: """#!/bin/bash
if ! command -v python3 >/dev/null 2>&1 ; then
    echo "python3 is not on PATH - this agent needs it to run sdcm/utils/minicloud/host.py"
    exit 1
fi
python3 -m sdcm.utils.minicloud.host preflight --min-home-gib ${minHomeGib} --min-workspace-gib ${minWorkspaceGib}
""")

    if (rc != 0) {
        error("This agent cannot host minicloud - see the preflight report above, and docs/minicloud.md for the agent prerequisites.")
    }
    println("minicloud preflight passed on ${env.NODE_NAME}")
    return true
}
