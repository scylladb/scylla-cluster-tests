#!groovy

import org.jenkinsci.plugins.workflow.steps.FlowInterruptedException

// Run `body` under a timeout of `minutes`. A failure marks the stage FAILURE and sets the build to `buildResult`.
// A fired timeout counts as a failure: left alone, its interruption sets the build ABORTED whatever
// `buildResult` says. A real abort still aborts the build, and returns true: catchError swallows the
// interruption, so the caller decides what to skip after it.
boolean call(String buildResult, int minutes, Closure body) {
    def aborted = false
    catchError(buildResult: buildResult, stageResult: 'FAILURE') {
        def startedMs = currentBuild.duration
        try {
            timeout(time: minutes, unit: 'MINUTES') {
                body()
            }
        } catch (FlowInterruptedException interruption) {
            if (currentBuild.duration - startedMs < minutes * 60000) {
                aborted = true
                throw interruption
            }
            error("Timed out after ${minutes} minutes")
        }
    }
    return aborted
}
