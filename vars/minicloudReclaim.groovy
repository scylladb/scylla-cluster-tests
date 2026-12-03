#!groovy

// Reclaim disk on a long-lived Jenkins agent running minicloud builds.
//
// The minicloud part is `sct.py minicloud reclaim`'s, in sdcm/utils/minicloud/host.py, run with
// the agent's python3. It deletes the root-owned state through a throwaway container of a local
// minicloud image and reports what it could not remove (SCT-1116).
//
// Called TWICE per build, deliberately:
//
//   minicloudReclaim()             at build start - sweeps what earlier builds left (the workspace
//                                  part through workspaceReclaim(), which also clears a stale
//                                  ./sct_runner_ip before any stage can act on it)
//   minicloudReclaim(atEnd: true)  at build end - this build's own guest state and container, so
//                                  the agent is left clean for whoever runs next. A shared agent
//                                  also serves scylla builds and dtest, and those jobs know
//                                  nothing about minicloud, so they will never clean up after it.
//
// The end-of-build pass keeps the log tree: collect-logs has already uploaded it, and leaving it
// on the box for a few days is the one real advantage a static agent has for post-mortem.
//
// Never touched: docker images (the host is shared with scylla builds and dtest) and minicloud0.
def call(Map args = [:]) {
    // Log trees and guest state age out after keepDays. The image cache is aged by LAST USE
    // (atime) after keepImageDays, then capped at maxImageCacheGiB, least recently used first.
    def keepDays = args.get('keepDays', 3)
    def keepImageDays = args.get('keepImageDays', 14)
    def maxImageCacheGiB = args.get('maxImageCacheGiB', 10)
    def atEnd = args.get('atEnd', false)

    if (!atEnd) {
        // The log trees, ./latest, coredump archives and a stale ./sct_runner_ip
        workspaceReclaim(keepDays: keepDays)
    }

    sh """#!/bin/bash
# Reclaiming is best-effort: a build must never fail because an old file could not be removed.
set +e
set -x

python3 -m sdcm.utils.minicloud.host reclaim ${atEnd ? '--at-end' : ''} \
    --keep-days ${keepDays} --keep-image-days ${keepImageDays} --max-image-cache-gib ${maxImageCacheGiB}
${atEnd ? 'rm -fv ./sct_runner_ip' : ''}

echo "--- free space after reclaim ---"
df -h "\${HOME}" . 2>/dev/null
exit 0
"""
}
