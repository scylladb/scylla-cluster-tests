#!groovy

// The latest GA scylla release, the same as sdcm.utils.common.get_latest_scylla_release(): `latest` in
// the downloads bucket's latest.yaml, which scylla-pkg promote-release updates on every GA promotion.
String call() {
    String url = 'https://s3.amazonaws.com/downloads.scylladb.com/downloads/scylla/latest.yaml'
    def content = readYaml(text: sh(script: "curl -sSf --retry 3 --max-time 30 '${url}'", returnStdout: true))
    String latest = content instanceof Map ? content.latest : null
    if (!latest?.matches(/\d+\.\d+\.\d+/)) {
        error("${url} has no GA version in 'latest': ${latest}")
    }
    return latest
}
