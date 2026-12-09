#!groovy

import org.jenkinsci.plugins.workflow.support.steps.build.RunWrapper

// Send the result email without changing the build result: the test decides it. A failure, or a fired timeout,
// marks only the current stage. A real abort still ends the build ABORTED. Returns true when the email was sent.
boolean call(Map params, RunWrapper currentBuild) {
    def sent = false
    runWithSpotRetry.cleanupStep('SUCCESS', 10) {
        runSendEmail(params, currentBuild)
        sent = true
    }
    return sent
}
