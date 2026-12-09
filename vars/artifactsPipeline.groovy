#! groovy

def call(Map pipelineParams) {
    def builder = getJenkinsLabels(params.backend, params.region, params.gce_datacenter, params.azure_region_name, params.oci_region_name)

    pipeline {
        agent none

        environment {
            AWS_ACCESS_KEY_ID     = credentials('qa-aws-secret-key-id')
            AWS_SECRET_ACCESS_KEY = credentials('qa-aws-secret-access-key')
            SCT_GCE_PROJECT = "${params.gce_project}"
            SCT_BILLING_PROJECT = "${params.billing_project}"
        }
        parameters {
            separator(name: 'CLOUD_PROVIDER', sectionHeader: 'Cloud Provider Configuration')
            string(defaultValue: "${pipelineParams.get('backend', 'gce')}",
                   description: 'aws|gce|azure|oci|docker',
                   name: 'backend')
            string(defaultValue: "${pipelineParams.get('availability_zone', '')}",
               description: 'Availability zone',
               name: 'availability_zone')
            string(defaultValue: '',
                   description: 'a Scylla repo to run against (for .rpm/.deb tests, should be blank otherwise)',
                   name: 'scylla_repo')
            string(defaultValue: "${pipelineParams.get('unified_package', '')}",
                   description: 'Url to the unified package of scylla version to install scylla',
                   name: 'unified_package')
            booleanParam(defaultValue: "${pipelineParams.get('nonroot_offline_install', false)}",
                   description: 'Install Scylla without required root priviledge',
                   name: 'nonroot_offline_install')
            separator(name: 'MANAGER_CONFIG', sectionHeader: 'Manager Configuration')
            string(defaultValue: "${pipelineParams.get('scylla_mgmt_address', '')}",
                   description: 'a Scylla Manager repo to run against (for .rpm/.deb tests, should be blank otherwise)',
                   name: 'scylla_mgmt_address')
            string(defaultValue: "${pipelineParams.get('scylla_mgmt_agent_address', '')}",
                   description: 'manager agent repo',
                   name: 'scylla_mgmt_agent_address')
            string(defaultValue: "${pipelineParams.get('manager_version', '')}",
                   description: 'master_latest|3.2|3.1',
                   name: 'manager_version')
            separator(name: 'SCYLLA_DB', sectionHeader: 'ScyllaDB Configuration Selection')
            string(defaultValue: '',
                   description: 'a Scylla AMI to run against (for AMI test, should be blank otherwise)',
                   name: 'scylla_ami_id')
            string(defaultValue: '',
                   description: 'a GCE Image to run against',
                   name: 'gce_image_db')
            string(defaultValue: '',
                   description: 'a Azure Image to run against',
                   name: 'azure_image_db')
            string(defaultValue: '',
                   description: 'an Oracle Image to run against',
                   name: 'oci_image_db')
            string(defaultValue: "${pipelineParams.get('region', '')}",
                   description: 'AWS region with Scylla AMI (for AMI test, ignored otherwise)',
                   name: 'region')
            string(defaultValue: "${pipelineParams.get('gce_datacenter', 'us-east1')}",
                   description: 'GCE datacenter',
                   name: 'gce_datacenter')
            string(defaultValue: "${pipelineParams.get('azure_region_name', 'eastus')}",
                   description: 'Azure location',
                   name: 'azure_region_name')
            string(defaultValue: "${pipelineParams.get('oci_region_name', 'us-phoenix-1')}",
                   description: 'OCI (Oracle) location',
                   name: 'oci_region_name')
            string(defaultValue: '',
                   description: "a Scylla docker image to run against (for docker backend.) Should be `scylladb/scylla' for official images",
                   name: 'scylla_docker_image')
            string(defaultValue: '',
                   description: 'a Scylla version to run against (mostly for docker backend)',
                   name: 'scylla_version')
            string(defaultValue: "${pipelineParams.get('test_config', 'test-cases/artifacts/centos9.yaml')}",
                   description: 'a config file for the artifacts test',
                   name: 'test_config')
            separator(name: 'PROVISIONING', sectionHeader: 'Provisioning Configuration')
            string(defaultValue: "${pipelineParams.get('instance_type', '')}",
                   description: 'a cloud instance type (leave blank for test case defaults)',
                   name: 'instance_type')
            string(defaultValue: "${pipelineParams.get('post_behavior_db_nodes', 'destroy')}",
                   description: 'keep|keep-on-failure|destroy',
                   name: 'post_behavior_db_nodes')
            string(defaultValue: "${pipelineParams.get('ip_ssh_connections', 'private')}",
                   description: 'private|public|ipv6',
                   name: 'ip_ssh_connections')
            string(defaultValue: "${pipelineParams.get('provision_type', 'spot')}",
                   description: 'on_demand|spot|spot_fleet',
                   name: 'provision_type')
            separator(name: 'MISC_CONFIG', sectionHeader: 'Miscellaneous Configuration')
            string(defaultValue: "${pipelineParams.get('gce_project', '')}",
               description: 'Gce project to use',
               name: 'gce_project')
            separator(name: 'EMAIL_REPORT', sectionHeader: 'Email Report Configuration')
            string(defaultValue: "${pipelineParams.get('email_recipients', 'qa@scylladb.com')}",
                   description: 'email recipients of email report',
                   name: 'email_recipients')
            string(defaultValue: '',
                   description: 'Actual user requesting job start, for automated job builds (e.g. through Argus)',
                   name: 'requested_by_user')
            string(defaultValue: "${pipelineParams.get('billing_project', '')}",
                   description: 'Billing project for the test run',
                   name: 'billing_project')
            separator(name: 'SCYLLA_DOCTOR', sectionHeader: 'Scylla Doctor Configuration')
            string(defaultValue: "${pipelineParams.get('scylla_doctor_full_tarball_url', '')}",
                   description: 'Direct URL to a full edition Scylla Doctor tarball in S3. When set, bypasses the standard version-based S3 lookup.',
                   name: 'scylla_doctor_full_tarball_url')
            booleanParam(defaultValue: "${pipelineParams.get('run_scylla_doctor_only', false)}",
                   description: 'When true, runs only Scylla Doctor validation and skips the full artifact test flow.',
                   name: 'run_scylla_doctor_only')
            choice(choices: ["${pipelineParams.get('scylla_doctor_edition', 'basic')}", 'basic', 'full'],
                   description: "Scylla Doctor edition: 'basic' (collectors only) or 'full' (collectors + analyzers).",
                   name: 'scylla_doctor_edition')
            separator(name: 'EXTRA_ENVIRONMENTAL_VARIABLES', sectionHeader: 'Extra environment variables Configuration')
            text(defaultValue: "${pipelineParams.get('extra_environment_variables', '')}",
                    description: (
                        'Extra environment variables to be set in the test environment, uses the java Properties File Format.\n' +
                        'Example:\n' +
                        '\tSCT_STRESS_IMAGE.cassandra-stress=scylladb/cassandra-stress:3.13.0\n' +
                        '\tSCT_USE_MGMT=false'
                        ),
                    name: 'extra_environment_variables')
        }
        options {
            timestamps()
            buildDiscarder(logRotator(numToKeepStr: "${pipelineParams.get('builds_to_keep', '20')}",))
        }
        stages {
            stage("Preparation") {
                // NOTE: this stage is a workaround for the following Jenkins bug:
                // https://issues.jenkins-ci.org/browse/JENKINS-41929
                when { expression { env.BUILD_NUMBER == '1' } }
                steps {
                    script {
                        if (currentBuild.getBuildCauses('hudson.model.Cause$UserIdCause') != null) {
                            currentBuild.description = ('Aborted build#1 not having parameters loaded. \n'
                              + 'Build#2 is ready to run')
                            currentBuild.result = 'ABORTED'

                            error('Abort build#1 which only loads params')
                        }
                    }
                }
            }
            stage('Run SCT stages') {
                steps {
                    script {
                        def tasks = [:]
                        params.instance_type.split(' ').each {
                            def instance_type = it
                            tasks["${instance_type}"] = {
                                node(builder.label) {
                                    withEnv(["AWS_ACCESS_KEY_ID=${env.AWS_ACCESS_KEY_ID}",
                                             "AWS_SECRET_ACCESS_KEY=${env.AWS_SECRET_ACCESS_KEY}",
                                             "SCT_TEST_ID=${UUID.randomUUID().toString()}",]) {

                                        def test_config = groovy.json.JsonOutput.toJson(params.test_config)
                                        stage("Checkout (${instance_type})") {
                                            script {
                                                loadEnvFromString(params.extra_environment_variables)
                                                tagBuilder()
                                            }
                                            dir('scylla-cluster-tests') {
                                                timeout(time: 10, unit: 'MINUTES') {
                                                    checkout scm
                                                }
                                            }
                                            dockerLogin(params)
                                        }
<<<<<<< HEAD
                                        // Before anything is provisioned, so an abort here costs nothing. Never fails the build:
                                        // a cost estimate is advisory, and each parallel branch provisions its own cluster,
                                        // so the job's real cost is this figure times the number of branches.
                                        stage("Estimate Test Cost (${instance_type})") {
                                            catchError(stageResult: 'SUCCESS') {
                                                timeout(time: 5, unit: 'MINUTES') {
||||||| parent of e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                        // Everything from here on is wrapped so the runner - and with it the
                                        // emulator and every guest - is always terminated. There is no post{}
                                        // available inside a parallel branch, so try/finally is the only place
                                        // teardown can live.
                                        try {
                                        if (minicloudEnabled && localAgent) {
                                            stage("Minicloud Reclaim (${instance_type})") {
                                                dir('scylla-cluster-tests') {
                                                    timeout(time: 10, unit: 'MINUTES') {
                                                        minicloudReclaim()
                                                    }
                                                }
                                            }
                                            // Fail here, before Argus registration and the hydra pull, rather than
                                            // 20 minutes in. Not wrapped in catchError: an agent that cannot host
                                            // minicloud must stop the build, not proceed to talk to the real cloud.
                                            stage("Minicloud Preflight (${instance_type})") {
                                                dir('scylla-cluster-tests') {
                                                    timeout(time: 5, unit: 'MINUTES') {
                                                        minicloudPreflight()
                                                    }
                                                }
                                            }
                                        }
                                        if (useRunner) {
                                            // Before Start Minicloud: startMinicloud reads ./sct_runner_ip, which
                                            // create-runner-instance writes, so the container comes up on the
                                            // runner rather than on this builder. The extra 30 minutes cover the
                                            // collect-logs and cleanup stages that outlive the test timeout.
                                            // Before the runner exists, so an abort here costs nothing. Never fails the build:
                                            // a cost estimate is advisory, and each parallel branch provisions its own cluster,
                                            // so the job's real cost is this figure times the number of branches.
                                            stage("Estimate Test Cost (${instance_type})") {
                                                catchError(stageResult: 'SUCCESS') {
                                                    timeout(time: 5, unit: 'MINUTES') {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                estimateTestCost(params, builder.region, instance_type)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            stage("Create SCT Runner (${instance_type})") {
                                                wrap([$class: 'BuildUser']) {
                                                    dir('scylla-cluster-tests') {
                                                        timeout(time: 10, unit: 'MINUTES') {
                                                            createSctRunner(params, pipelineParams.timeout.time + 30, builder.region)
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        if (minicloudEnabled) {
                                            stage("Start Minicloud (${instance_type})") {
                                                dir('scylla-cluster-tests') {
                                                    timeout(time: 15, unit: 'MINUTES') {
                                                        startMinicloud(params, localAgent)
                                                    }
                                                }
                                            }
                                        }
                                        // Re-run the test in this build if a spot reclaim takes it down (spot_termination_retry).
                                        def finalTestId = runWithSpotRetry(params, instance_type) { provisionType ->
                                            def testError = null
                                            def retryable = false
                                            def timedOut = false
                                            stage('Create Argus Test Run') {
                                                catchError(stageResult: 'FAILURE') {
                                                    script {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                timeout(time: 5, unit: 'MINUTES') {
                                                                    createArgusTestRun(params)
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            stage("Run SCT Test (${instance_type})") {
                                                // Elapsed time tells a fired timeout from an abort: the exception's causes are not
                                                // readable from the sandbox (FlowInterruptedException.getCauses is not whitelisted).
                                                def testStartedMs = currentBuild.duration
                                                // Timeout for the test itself
                                                timeout(time: pipelineParams.timeout.time, unit: 'MINUTES') {
                                                    def cloud_provider = getCloudProviderFromBackend(params.backend)
                                                    try {
                                                        sctScript("""
                                                            rm -fv ./latest

                                                            # In runner topology ./sct_runner_ip was just written by
                                                            # create-runner-instance and is what selects --execute-on-runner
                                                            # below - only a builder-local run may sweep a stale one.
                                                            if [[ "${useRunner}" != "true" ]] ; then
                                                                rm -fv ./sct_runner_ip
                                                            fi

                                                            if [[ -n "${params.requested_by_user ? params.requested_by_user : ''}" ]] ; then
                                                                export BUILD_USER_REQUESTED_BY=${params.requested_by_user}
                                                            fi
                                                            export SCT_COLLECT_LOGS=false
                                                            export SCT_CONFIG_FILES=${test_config}
                                                            if [[ -n "${params.region ? params.region : ''}" ]] ; then
                                                                export SCT_REGION_NAME='${params.region}'
                                                            fi
                                                            if [[ -n "${params.gce_datacenter ? params.gce_datacenter : ''}" ]] ; then
                                                                export SCT_GCE_DATACENTER='${params.gce_datacenter}'
                                                            fi
                                                            if [[ -n "${params.azure_region_name ? params.azure_region_name : ''}" ]] ; then
                                                                export SCT_AZURE_REGION_NAME=${params.azure_region_name}
                                                            fi
                                                            if [[ -n "${params.oci_region_name ? params.oci_region_name : ''}" ]] ; then
                                                                export SCT_OCI_REGION_NAME=${params.oci_region_name}
                                                            fi
                                                            if [[ ! -z "${params.scylla_ami_id}" ]]; then
                                                                export SCT_AMI_ID_DB_SCYLLA="${params.scylla_ami_id}"
                                                            elif [[ ! -z "${params.gce_image_db}" ]]; then
                                                                export SCT_GCE_IMAGE_DB="${params.gce_image_db}"
                                                            elif [[ ! -z "${params.azure_image_db}" ]]; then
                                                                export SCT_AZURE_IMAGE_DB="${params.azure_image_db}"
                                                            elif [[ ! -z "${params.oci_image_db}" ]]; then
                                                                export SCT_OCI_IMAGE_DB="${params.oci_image_db}"
                                                            elif [[ ! -z "${params.scylla_version}" ]]; then
                                                                export SCT_SCYLLA_VERSION="${params.scylla_version}"
                                                            elif [[ ! -z "${params.scylla_repo}" ]]; then
                                                                export SCT_SCYLLA_REPO="${params.scylla_repo}"
                                                            elif [[ ! -z "${params.unified_package}" ]]; then
                                                                export SCT_UNIFIED_PACKAGE="${params.unified_package}"
                                                                export SCT_NONROOT_OFFLINE_INSTALL=${params.nonroot_offline_install}
                                                                export SCT_USE_MGMT=false
                                                            else
                                                                echo "need to choose one of SCT_AZURE_IMAGE_DB | SCT_GCE_IMAGE_DB | SCT_AMI_ID_DB_SCYLLA | SCT_SCYLLA_VERSION | SCT_SCYLLA_REPO | SCT_UNIFIED_PACKAGE"
                                                                exit 1
                                                            fi

                                                            if [[ ! -z "${params.scylla_mgmt_address}" && -z "${params.unified_package}" ]]; then
                                                                export SCT_USE_MGMT=true
                                                                export SCT_SCYLLA_REPO_M="${params.scylla_repo}"
                                                                export SCT_SCYLLA_MGMT_ADDRESS="${params.scylla_mgmt_address}"
                                                            fi

                                                            if [[ ! -z "${params.manager_version}" && -z "${params.unified_package}" ]]; then
                                                                export SCT_USE_MGMT=true
                                                                export SCT_SCYLLA_REPO_M="${params.scylla_repo}"
                                                                export SCT_MANAGER_VERSION="${params.manager_version}"
                                                            fi

                                                            if [[ ! -z "${params.scylla_mgmt_agent_address}" ]] ; then
                                                                export SCT_SCYLLA_MGMT_AGENT_ADDRESS="${params.scylla_mgmt_agent_address}"
                                                            fi

                                                            if [[ ! -z "${params.scylla_docker_image}" ]]; then
                                                                export SCT_DOCKER_IMAGE="${params.scylla_docker_image}"
                                                                if [[ -z "${params.scylla_version}" ]]; then
                                                                    echo "need to provide SCT_SCYLLA_VERSION for Docker backend"
                                                                    exit 1
                                                                fi
                                                            fi

                                                            if [[ ! -z "${instance_type}" ]]; then
                                                                case "${params.backend}" in
                                                                    "aws")
                                                                        export SCT_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                    "gce")
                                                                        export SCT_GCE_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                    "azure")
                                                                        export SCT_AZURE_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                    "oci")
                                                                        export SCT_OCI_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                esac
                                                            fi

                                                            if [[ -n "${params.post_behavior_db_nodes ? params.post_behavior_db_nodes : ''}" ]] ; then
                                                                export SCT_POST_BEHAVIOR_DB_NODES="${params.post_behavior_db_nodes}"
                                                            fi
                                                            if [[ -n "${params.ip_ssh_connections ? params.ip_ssh_connections : ''}" ]] ; then
                                                                export SCT_IP_SSH_CONNECTIONS="${params.ip_ssh_connections}"
                                                            fi
                                                            if [[ -n "${provisionType ?: ''}" ]] ; then
                                                                export SCT_INSTANCE_PROVISION="${provisionType}"
                                                            fi
                                                            if [[ -n "${params.availability_zone ? params.availability_zone : ''}" ]] ; then
                                                                export SCT_AVAILABILITY_ZONE="${params.availability_zone}"
                                                            fi

                                                            if [[ ! -z "${params.scylla_doctor_full_tarball_url}" ]]; then
                                                                export SCT_SCYLLA_DOCTOR_FULL_TARBALL_URL="${params.scylla_doctor_full_tarball_url}"
                                                            fi
                                                            if [[ "${params.run_scylla_doctor_only}" == "true" ]]; then
                                                                export SCT_RUN_SCYLLA_DOCTOR_ONLY=true
                                                            fi
                                                            if [[ ! -z "${params.scylla_doctor_edition}" ]]; then
                                                                export SCT_SCYLLA_DOCTOR_EDITION="${params.scylla_doctor_edition}"
                                                            fi

                                                            echo "start test ......."
                                                            RUNNER_IP=\$(cat sct_runner_ip||echo "")
                                                            if [[ -n "\${RUNNER_IP}" ]] ; then
                                                                ./docker/env/hydra.sh --execute-on-runner \${RUNNER_IP} run-test artifacts_test --backend ${params.backend}
                                                            else
                                                                ./docker/env/hydra.sh run-test artifacts_test --backend ${params.backend} --logdir "`pwd`"
                                                            fi
                                                            echo "end test ....."
                                                        """, false)
                                                    } catch (failure) {
                                                        testError = failure
                                                        // A fired timeout can be retried: a reclaimed GCE node can leave the test retrying SSH
                                                        // until the timeout fires. A real abort never is. The error itself stays as it was, so
                                                        // a timeout that is not retried still ends the build ABORTED, as before.
                                                        timedOut = currentBuild.duration - testStartedMs >= pipelineParams.timeout.time * 60000
                                                        retryable = timedOut || !runWithSpotRetry.isAbort(failure)
                                                        if (!retryable) {
                                                            // Never retried, so record it now: 'Finish Argus Test Run' reads currentResult.
                                                            catchError(buildResult: 'ABORTED', stageResult: 'ABORTED') { throw failure }
                                                        } else {
                                                            // Mark only this stage: the build result waits for runWithSpotRetry to decide. A plain
                                                            // error() rather than a rethrow, so a timeout's interruption cannot set the build result.
                                                            catchError(buildResult: 'SUCCESS', stageResult: 'FAILURE') { error("Run SCT Test failed: ${failure}") }
                                                        }
                                                    }
                                                }
                                            }
                                            // After a failed test (a reclaimed node is usually gone), a failing cleanup stage only marks itself:
                                            // the test error decides the build result, and a retry that passes must leave the build green.
                                            def cleanupBuildResult = testError == null ? 'FAILURE' : 'SUCCESS'
                                            // An abort caught by a cleanup step lets the rest of the cleanup run, but ends the retries.
                                            def abortedInCleanup = false
                                            stage("Collect log data (${instance_type})") {
                                                abortedInCleanup |= runWithSpotRetry.cleanupStep(cleanupBuildResult, 30) {
=======
                                        // Everything from here on is wrapped so the runner - and with it the
                                        // emulator and every guest - is always terminated. There is no post{}
                                        // available inside a parallel branch, so try/finally is the only place
                                        // teardown can live.
                                        try {
                                        if (minicloudEnabled && localAgent) {
                                            stage("Minicloud Reclaim (${instance_type})") {
                                                dir('scylla-cluster-tests') {
                                                    timeout(time: 10, unit: 'MINUTES') {
                                                        minicloudReclaim()
                                                    }
                                                }
                                            }
                                            // Fail here, before Argus registration and the hydra pull, rather than
                                            // 20 minutes in. Not wrapped in catchError: an agent that cannot host
                                            // minicloud must stop the build, not proceed to talk to the real cloud.
                                            stage("Minicloud Preflight (${instance_type})") {
                                                dir('scylla-cluster-tests') {
                                                    timeout(time: 5, unit: 'MINUTES') {
                                                        minicloudPreflight()
                                                    }
                                                }
                                            }
                                        }
                                        if (useRunner) {
                                            // Before Start Minicloud: startMinicloud reads ./sct_runner_ip, which
                                            // create-runner-instance writes, so the container comes up on the
                                            // runner rather than on this builder. The extra 30 minutes cover the
                                            // collect-logs and cleanup stages that outlive the test timeout.
                                            // Before the runner exists, so an abort here costs nothing. Never fails the build:
                                            // a cost estimate is advisory, and each parallel branch provisions its own cluster,
                                            // so the job's real cost is this figure times the number of branches.
                                            stage("Estimate Test Cost (${instance_type})") {
                                                catchError(stageResult: 'SUCCESS') {
                                                    timeout(time: 5, unit: 'MINUTES') {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                estimateTestCost(params, builder.region, instance_type)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            stage("Create SCT Runner (${instance_type})") {
                                                wrap([$class: 'BuildUser']) {
                                                    dir('scylla-cluster-tests') {
                                                        timeout(time: 10, unit: 'MINUTES') {
                                                            createSctRunner(params, pipelineParams.timeout.time + 30, builder.region)
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        if (minicloudEnabled) {
                                            stage("Start Minicloud (${instance_type})") {
                                                dir('scylla-cluster-tests') {
                                                    timeout(time: 15, unit: 'MINUTES') {
                                                        startMinicloud(params, localAgent)
                                                    }
                                                }
                                            }
                                        }
                                        // Re-run the test in this build if a spot reclaim takes it down (spot_termination_retry).
                                        def finalTestId = runWithSpotRetry(params, instance_type) { provisionType ->
                                            def testError = null
                                            def retryable = false
                                            def timedOut = false
                                            stage('Create Argus Test Run') {
                                                catchError(stageResult: 'FAILURE') {
                                                    script {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                timeout(time: 5, unit: 'MINUTES') {
                                                                    createArgusTestRun(params)
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            stage("Run SCT Test (${instance_type})") {
                                                // Elapsed time tells a fired timeout from an abort: the exception's causes are not
                                                // readable from the sandbox (FlowInterruptedException.getCauses is not whitelisted).
                                                def testStartedMs = currentBuild.duration
                                                // Timeout for the test itself
                                                timeout(time: pipelineParams.timeout.time, unit: 'MINUTES') {
                                                    def cloud_provider = getCloudProviderFromBackend(params.backend)
                                                    try {
                                                        sctScript("""
                                                            rm -fv ./latest

                                                            # In runner topology ./sct_runner_ip was just written by
                                                            # create-runner-instance and is what selects --execute-on-runner
                                                            # below - only a builder-local run may sweep a stale one.
                                                            if [[ "${useRunner}" != "true" ]] ; then
                                                                rm -fv ./sct_runner_ip
                                                            fi

                                                            if [[ -n "${params.requested_by_user ? params.requested_by_user : ''}" ]] ; then
                                                                export BUILD_USER_REQUESTED_BY=${params.requested_by_user}
                                                            fi
                                                            export SCT_COLLECT_LOGS=false
                                                            export SCT_CONFIG_FILES=${test_config}
                                                            if [[ -n "${params.region ? params.region : ''}" ]] ; then
                                                                export SCT_REGION_NAME='${params.region}'
                                                            fi
                                                            if [[ -n "${params.gce_datacenter ? params.gce_datacenter : ''}" ]] ; then
                                                                export SCT_GCE_DATACENTER='${params.gce_datacenter}'
                                                            fi
                                                            if [[ -n "${params.azure_region_name ? params.azure_region_name : ''}" ]] ; then
                                                                export SCT_AZURE_REGION_NAME=${params.azure_region_name}
                                                            fi
                                                            if [[ -n "${params.oci_region_name ? params.oci_region_name : ''}" ]] ; then
                                                                export SCT_OCI_REGION_NAME=${params.oci_region_name}
                                                            fi
                                                            if [[ ! -z "${params.scylla_ami_id}" ]]; then
                                                                export SCT_AMI_ID_DB_SCYLLA="${params.scylla_ami_id}"
                                                            elif [[ ! -z "${params.gce_image_db}" ]]; then
                                                                export SCT_GCE_IMAGE_DB="${params.gce_image_db}"
                                                            elif [[ ! -z "${params.azure_image_db}" ]]; then
                                                                export SCT_AZURE_IMAGE_DB="${params.azure_image_db}"
                                                            elif [[ ! -z "${params.oci_image_db}" ]]; then
                                                                export SCT_OCI_IMAGE_DB="${params.oci_image_db}"
                                                            elif [[ ! -z "${params.scylla_version}" ]]; then
                                                                export SCT_SCYLLA_VERSION="${params.scylla_version}"
                                                            elif [[ ! -z "${params.scylla_repo}" ]]; then
                                                                export SCT_SCYLLA_REPO="${params.scylla_repo}"
                                                            elif [[ ! -z "${params.unified_package}" ]]; then
                                                                export SCT_UNIFIED_PACKAGE="${params.unified_package}"
                                                                export SCT_NONROOT_OFFLINE_INSTALL=${params.nonroot_offline_install}
                                                                export SCT_USE_MGMT=false
                                                            else
                                                                echo "need to choose one of SCT_AZURE_IMAGE_DB | SCT_GCE_IMAGE_DB | SCT_AMI_ID_DB_SCYLLA | SCT_SCYLLA_VERSION | SCT_SCYLLA_REPO | SCT_UNIFIED_PACKAGE"
                                                                exit 1
                                                            fi

                                                            if [[ ! -z "${params.scylla_mgmt_address}" && -z "${params.unified_package}" ]]; then
                                                                export SCT_USE_MGMT=true
                                                                export SCT_SCYLLA_REPO_M="${params.scylla_repo}"
                                                                export SCT_SCYLLA_MGMT_ADDRESS="${params.scylla_mgmt_address}"
                                                            fi

                                                            if [[ ! -z "${params.manager_version}" && -z "${params.unified_package}" ]]; then
                                                                export SCT_USE_MGMT=true
                                                                export SCT_SCYLLA_REPO_M="${params.scylla_repo}"
                                                                export SCT_MANAGER_VERSION="${params.manager_version}"
                                                            fi

                                                            if [[ ! -z "${params.scylla_mgmt_agent_address}" ]] ; then
                                                                export SCT_SCYLLA_MGMT_AGENT_ADDRESS="${params.scylla_mgmt_agent_address}"
                                                            fi

                                                            if [[ ! -z "${params.scylla_docker_image}" ]]; then
                                                                export SCT_DOCKER_IMAGE="${params.scylla_docker_image}"
                                                                if [[ -z "${params.scylla_version}" ]]; then
                                                                    echo "need to provide SCT_SCYLLA_VERSION for Docker backend"
                                                                    exit 1
                                                                fi
                                                            fi

                                                            if [[ ! -z "${instance_type}" ]]; then
                                                                case "${params.backend}" in
                                                                    "aws")
                                                                        export SCT_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                    "gce")
                                                                        export SCT_GCE_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                    "azure")
                                                                        export SCT_AZURE_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                    "oci")
                                                                        export SCT_OCI_INSTANCE_TYPE_DB="${instance_type}"
                                                                        ;;
                                                                esac
                                                            fi

                                                            if [[ -n "${params.post_behavior_db_nodes ? params.post_behavior_db_nodes : ''}" ]] ; then
                                                                export SCT_POST_BEHAVIOR_DB_NODES="${params.post_behavior_db_nodes}"
                                                            fi
                                                            if [[ -n "${params.ip_ssh_connections ? params.ip_ssh_connections : ''}" ]] ; then
                                                                export SCT_IP_SSH_CONNECTIONS="${params.ip_ssh_connections}"
                                                            fi
                                                            if [[ -n "${provisionType ?: ''}" ]] ; then
                                                                export SCT_INSTANCE_PROVISION="${provisionType}"
                                                            fi
                                                            if [[ -n "${params.availability_zone ? params.availability_zone : ''}" ]] ; then
                                                                export SCT_AVAILABILITY_ZONE="${params.availability_zone}"
                                                            fi

                                                            if [[ ! -z "${params.scylla_doctor_full_tarball_url}" ]]; then
                                                                export SCT_SCYLLA_DOCTOR_FULL_TARBALL_URL="${params.scylla_doctor_full_tarball_url}"
                                                            fi
                                                            if [[ "${params.run_scylla_doctor_only}" == "true" ]]; then
                                                                export SCT_RUN_SCYLLA_DOCTOR_ONLY=true
                                                            fi
                                                            if [[ ! -z "${params.scylla_doctor_edition}" ]]; then
                                                                export SCT_SCYLLA_DOCTOR_EDITION="${params.scylla_doctor_edition}"
                                                            fi

                                                            echo "start test ......."
                                                            RUNNER_IP=\$(cat sct_runner_ip||echo "")
                                                            if [[ -n "\${RUNNER_IP}" ]] ; then
                                                                ./docker/env/hydra.sh --execute-on-runner \${RUNNER_IP} run-test artifacts_test --backend ${params.backend}
                                                            else
                                                                ./docker/env/hydra.sh run-test artifacts_test --backend ${params.backend} --logdir "`pwd`"
                                                            fi
                                                            echo "end test ....."
                                                        """, false)
                                                    } catch (failure) {
                                                        testError = failure
                                                        // A fired timeout can be retried: a reclaimed GCE node can leave the test retrying SSH
                                                        // until the timeout fires. A real abort never is. The error itself stays as it was, so
                                                        // a timeout that is not retried still ends the build ABORTED, as before.
                                                        timedOut = currentBuild.duration - testStartedMs >= pipelineParams.timeout.time * 60000
                                                        retryable = timedOut || !runWithSpotRetry.isAbort(failure)
                                                        if (!retryable) {
                                                            // Never retried, so record it now: 'Finish Argus Test Run' reads currentResult.
                                                            catchError(buildResult: 'ABORTED', stageResult: 'ABORTED') { throw failure }
                                                        } else {
                                                            // Mark only this stage: the build result waits for runWithSpotRetry to decide. A plain
                                                            // error() rather than a rethrow, so a timeout's interruption cannot set the build result.
                                                            catchError(buildResult: 'SUCCESS', stageResult: 'FAILURE') { error("Run SCT Test failed: ${failure}") }
                                                        }
                                                    }
                                                }
                                            }
                                            // After a failed test (a reclaimed node is usually gone), a failing cleanup stage only marks itself:
                                            // the test error decides the build result, and a retry that passes must leave the build green.
                                            def cleanupBuildResult = testError == null ? 'FAILURE' : 'SUCCESS'
                                            // An abort caught by a cleanup step lets the rest of the cleanup run, but ends the retries.
                                            def abortedInCleanup = false
                                            stage("Collect log data (${instance_type})") {
                                                abortedInCleanup |= nonFatalStep(cleanupBuildResult, 30) {
>>>>>>> e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                                    wrap([$class: 'BuildUser']) {
                                                        dir('scylla-cluster-tests') {
                                                            estimateTestCost(params, builder.region, instance_type)
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        stage('Create Argus Test Run') {
                                            catchError(stageResult: 'FAILURE') {
                                                script {
                                                    wrap([$class: 'BuildUser']) {
                                                        dir('scylla-cluster-tests') {
                                                            timeout(time: 5, unit: 'MINUTES') {
                                                                createArgusTestRun(params)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        stage("Run SCT Test (${instance_type})") {
                                            // Timeout for the test itself
                                            timeout(time: pipelineParams.timeout.time, unit: 'MINUTES') {
                                                def cloud_provider = getCloudProviderFromBackend(params.backend)
                                                sctScript """
                                                    rm -fv ./latest

                                                    # clean the old sct_runner_ip file
                                                    rm -fv ./sct_runner_ip

                                                    if [[ -n "${params.requested_by_user ? params.requested_by_user : ''}" ]] ; then
                                                        export BUILD_USER_REQUESTED_BY=${params.requested_by_user}
                                                    fi
                                                    export SCT_COLLECT_LOGS=false
                                                    export SCT_CONFIG_FILES=${test_config}
                                                    if [[ -n "${params.region ? params.region : ''}" ]] ; then
                                                        export SCT_REGION_NAME='${params.region}'
                                                    fi
                                                    if [[ -n "${params.gce_datacenter ? params.gce_datacenter : ''}" ]] ; then
                                                        export SCT_GCE_DATACENTER='${params.gce_datacenter}'
                                                    fi
                                                    if [[ -n "${params.azure_region_name ? params.azure_region_name : ''}" ]] ; then
                                                        export SCT_AZURE_REGION_NAME=${params.azure_region_name}
                                                    fi
                                                    if [[ -n "${params.oci_region_name ? params.oci_region_name : ''}" ]] ; then
                                                        export SCT_OCI_REGION_NAME=${params.oci_region_name}
                                                    fi
                                                    if [[ ! -z "${params.scylla_ami_id}" ]]; then
                                                        export SCT_AMI_ID_DB_SCYLLA="${params.scylla_ami_id}"
                                                    elif [[ ! -z "${params.gce_image_db}" ]]; then
                                                        export SCT_GCE_IMAGE_DB="${params.gce_image_db}"
                                                    elif [[ ! -z "${params.azure_image_db}" ]]; then
                                                        export SCT_AZURE_IMAGE_DB="${params.azure_image_db}"
                                                    elif [[ ! -z "${params.oci_image_db}" ]]; then
                                                        export SCT_OCI_IMAGE_DB="${params.oci_image_db}"
                                                    elif [[ ! -z "${params.scylla_version}" ]]; then
                                                        export SCT_SCYLLA_VERSION="${params.scylla_version}"
                                                    elif [[ ! -z "${params.scylla_repo}" ]]; then
                                                        export SCT_SCYLLA_REPO="${params.scylla_repo}"
                                                    elif [[ ! -z "${params.unified_package}" ]]; then
                                                        export SCT_UNIFIED_PACKAGE="${params.unified_package}"
                                                        export SCT_NONROOT_OFFLINE_INSTALL=${params.nonroot_offline_install}
                                                        export SCT_USE_MGMT=false
                                                    else
                                                        echo "need to choose one of SCT_AZURE_IMAGE_DB | SCT_GCE_IMAGE_DB | SCT_AMI_ID_DB_SCYLLA | SCT_SCYLLA_VERSION | SCT_SCYLLA_REPO | SCT_UNIFIED_PACKAGE"
                                                        exit 1
                                                    fi

                                                    if [[ ! -z "${params.scylla_mgmt_address}" && -z "${params.unified_package}" ]]; then
                                                        export SCT_USE_MGMT=true
                                                        export SCT_SCYLLA_REPO_M="${params.scylla_repo}"
                                                        export SCT_SCYLLA_MGMT_ADDRESS="${params.scylla_mgmt_address}"
                                                    fi

                                                    if [[ ! -z "${params.manager_version}" && -z "${params.unified_package}" ]]; then
                                                        export SCT_USE_MGMT=true
                                                        export SCT_SCYLLA_REPO_M="${params.scylla_repo}"
                                                        export SCT_MANAGER_VERSION="${params.manager_version}"
                                                    fi

                                                    if [[ ! -z "${params.scylla_mgmt_agent_address}" ]] ; then
                                                        export SCT_SCYLLA_MGMT_AGENT_ADDRESS="${params.scylla_mgmt_agent_address}"
                                                    fi

                                                    if [[ ! -z "${params.scylla_docker_image}" ]]; then
                                                        export SCT_DOCKER_IMAGE="${params.scylla_docker_image}"
                                                        if [[ -z "${params.scylla_version}" ]]; then
                                                            echo "need to provide SCT_SCYLLA_VERSION for Docker backend"
                                                            exit 1
                                                        fi
                                                    fi

                                                    if [[ ! -z "${instance_type}" ]]; then
                                                        case "${params.backend}" in
                                                            "aws")
                                                                export SCT_INSTANCE_TYPE_DB="${instance_type}"
                                                                ;;
                                                            "gce")
                                                                export SCT_GCE_INSTANCE_TYPE_DB="${instance_type}"
                                                                ;;
                                                            "azure")
                                                                export SCT_AZURE_INSTANCE_TYPE_DB="${instance_type}"
                                                                ;;
                                                            "oci")
                                                                export SCT_OCI_INSTANCE_TYPE_DB="${instance_type}"
                                                                ;;
                                                        esac
                                                    fi

                                                    if [[ -n "${params.post_behavior_db_nodes ? params.post_behavior_db_nodes : ''}" ]] ; then
                                                        export SCT_POST_BEHAVIOR_DB_NODES="${params.post_behavior_db_nodes}"
                                                    fi
                                                    if [[ -n "${params.ip_ssh_connections ? params.ip_ssh_connections : ''}" ]] ; then
                                                        export SCT_IP_SSH_CONNECTIONS="${params.ip_ssh_connections}"
                                                    fi
                                                    if [[ -n "${params.provision_type ? params.provision_type : ''}" ]] ; then
                                                        export SCT_INSTANCE_PROVISION="${params.provision_type}"
                                                    fi
                                                    if [[ -n "${params.availability_zone ? params.availability_zone : ''}" ]] ; then
                                                        export SCT_AVAILABILITY_ZONE="${params.availability_zone}"
                                                    fi

                                                    if [[ ! -z "${params.scylla_doctor_full_tarball_url}" ]]; then
                                                        export SCT_SCYLLA_DOCTOR_FULL_TARBALL_URL="${params.scylla_doctor_full_tarball_url}"
                                                    fi
                                                    if [[ "${params.run_scylla_doctor_only}" == "true" ]]; then
                                                        export SCT_RUN_SCYLLA_DOCTOR_ONLY=true
                                                    fi
                                                    if [[ ! -z "${params.scylla_doctor_edition}" ]]; then
                                                        export SCT_SCYLLA_DOCTOR_EDITION="${params.scylla_doctor_edition}"
                                                    fi

                                                    echo "start test ......."
                                                    ./docker/env/hydra.sh run-test artifacts_test --backend ${params.backend} --logdir "`pwd`"
                                                    echo "end test ....."
                                                """
                                            }
                                        }
                                        stage("Collect log data (${instance_type})") {
                                            catchError(stageResult: 'FAILURE') {
                                                wrap([$class: 'BuildUser']) {
                                                    dir('scylla-cluster-tests') {
                                                        timeout(time: 30, unit: 'MINUTES') {
                                                            runCollectLogs(params, builder.region)
                                                        }
                                                    }
                                                }
                                            }
<<<<<<< HEAD
                                        }
                                        stage("Clean resources (${instance_type})") {
                                            catchError(stageResult: 'FAILURE') {
                                                wrap([$class: 'BuildUser']) {
                                                    dir('scylla-cluster-tests') {
                                                        timeout(time: 10, unit: 'MINUTES') {
||||||| parent of e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                            stage("Clean resources (${instance_type})") {
                                                abortedInCleanup |= runWithSpotRetry.cleanupStep(cleanupBuildResult, 10) {
                                                    wrap([$class: 'BuildUser']) {
                                                        dir('scylla-cluster-tests') {
=======
                                            stage("Clean resources (${instance_type})") {
                                                abortedInCleanup |= nonFatalStep(cleanupBuildResult, 10) {
                                                    wrap([$class: 'BuildUser']) {
                                                        dir('scylla-cluster-tests') {
>>>>>>> e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                                            runCleanupResource(params, builder.region)
                                                        }
                                                    }
                                                }
                                            }
<<<<<<< HEAD
                                        }
                                        stage('Finish Argus Test Run') {
                                            catchError(stageResult: 'FAILURE') {
                                                script {
                                                    wrap([$class: 'BuildUser']) {
                                                        dir('scylla-cluster-tests') {
                                                            timeout(time: 5, unit: 'MINUTES') {
                                                                finishArgusTestRun(params, currentBuild)
||||||| parent of e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                            stage('Finish Argus Test Run') {
                                                abortedInCleanup |= runWithSpotRetry.cleanupStep(cleanupBuildResult, 5) {
                                                    script {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                // The build result is not set yet while the attempt may be retried, so a
                                                                // timeout passes its own status: Argus marks a timed-out run ABORTED.
                                                                finishArgusTestRun(params, currentBuild, timedOut ? 'ABORTED' : null)
=======
                                            stage('Finish Argus Test Run') {
                                                abortedInCleanup |= nonFatalStep(cleanupBuildResult, 5) {
                                                    script {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                // The build result is not set yet while the attempt may be retried, so a
                                                                // timeout passes its own status: Argus marks a timed-out run ABORTED.
                                                                finishArgusTestRun(params, currentBuild, timedOut ? 'ABORTED' : null)
>>>>>>> e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        stage("Send email with result ${instance_type}") {
<<<<<<< HEAD
<<<<<<< HEAD
                                            def email_recipients = groovy.json.JsonOutput.toJson(params.email_recipients)
                                            catchError(stageResult: 'FAILURE') {
||||||| parent of 6bd367646 (fix(artifacts): keep a failed email report from failing the build)
                                            catchError(stageResult: 'FAILURE') {
=======
                                            // A failed report marks only this stage: the test result decides the build.
                                            catchError(buildResult: 'SUCCESS', stageResult: 'FAILURE') {
>>>>>>> 6bd367646 (fix(artifacts): keep a failed email report from failing the build)
||||||| parent of dd883e344 (fix(jenkins): keep a failed or hung email report from failing any build)
                                            // A failed report marks only this stage: the test result decides the build.
                                            catchError(buildResult: 'SUCCESS', stageResult: 'FAILURE') {
=======
                                            // A failed or timed-out report marks only this stage: the test result decides the build.
<<<<<<< HEAD
                                            runWithSpotRetry.cleanupStep('SUCCESS', 10) {
>>>>>>> dd883e344 (fix(jenkins): keep a failed or hung email report from failing any build)
||||||| parent of e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                            runWithSpotRetry.cleanupStep('SUCCESS', 10) {
=======
                                            nonFatalStep('SUCCESS', 10) {
>>>>>>> e188afcce (refactor(jenkins): move cleanupStep out of runWithSpotRetry as nonFatalStep)
                                                wrap([$class: 'BuildUser']) {
                                                    dir('scylla-cluster-tests') {
<<<<<<< HEAD
                                                        timeout(time: 10, unit: 'MINUTES') {
                                                            runSendEmail(params, currentBuild)
||||||| parent of dd883e344 (fix(jenkins): keep a failed or hung email report from failing any build)
                                                        timeout(time: 10, unit: 'MINUTES') {
                                                            // Report on the last attempt, which carries the result.
                                                            withEnv(["SCT_TEST_ID=${finalTestId}"]) {
                                                                runSendEmail(params, currentBuild)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        } finally {
                                            // The minicloud container and every guest live on the runner, so
                                            // terminating it is the whole teardown - and it must happen even on
                                            // abort or failure, which is what this finally is for. There is no
                                            // post{} inside a parallel branch. Safe this late: 'Collect log data'
                                            // above already ran, on the runner, while it was still alive.
                                            if (useRunner) {
                                                stage("Clean SCT Runners (${instance_type})") {
                                                    catchError(stageResult: 'FAILURE') {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                cleanSctRunners(params, currentBuild)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            // Last, deliberately: removing the container kills every guest with
                                            // it (QEMU shares its PID namespace), and 'Collect log data' above
                                            // needs them alive. A no-op in runner topology, where the container
                                            // died with the instance the stage above terminated.
                                            if (minicloudEnabled) {
                                                stage("Stop Minicloud (${instance_type})") {
                                                    catchError(stageResult: 'FAILURE') {
                                                        dir('scylla-cluster-tests') {
                                                            timeout(time: 10, unit: 'MINUTES') {
                                                                stopMinicloud(params, currentBuild)
                                                                // Leave the agent clean for the
                                                                // next job, minicloud-aware or not.
                                                                minicloudReclaim(atEnd: true)
                                                            }
=======
                                                        // Report on the last attempt, which carries the result.
                                                        withEnv(["SCT_TEST_ID=${finalTestId}"]) {
                                                            runSendEmail(params, currentBuild)
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        } finally {
                                            // The minicloud container and every guest live on the runner, so
                                            // terminating it is the whole teardown - and it must happen even on
                                            // abort or failure, which is what this finally is for. There is no
                                            // post{} inside a parallel branch. Safe this late: 'Collect log data'
                                            // above already ran, on the runner, while it was still alive.
                                            if (useRunner) {
                                                stage("Clean SCT Runners (${instance_type})") {
                                                    catchError(stageResult: 'FAILURE') {
                                                        wrap([$class: 'BuildUser']) {
                                                            dir('scylla-cluster-tests') {
                                                                cleanSctRunners(params, currentBuild)
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            // Last, deliberately: removing the container kills every guest with
                                            // it (QEMU shares its PID namespace), and 'Collect log data' above
                                            // needs them alive. A no-op in runner topology, where the container
                                            // died with the instance the stage above terminated.
                                            if (minicloudEnabled) {
                                                stage("Stop Minicloud (${instance_type})") {
                                                    catchError(stageResult: 'FAILURE') {
                                                        dir('scylla-cluster-tests') {
                                                            timeout(time: 10, unit: 'MINUTES') {
                                                                stopMinicloud(params, currentBuild)
                                                                // Leave the agent clean for the
                                                                // next job, minicloud-aware or not.
                                                                minicloudReclaim(atEnd: true)
                                                            }
>>>>>>> dd883e344 (fix(jenkins): keep a failed or hung email report from failing any build)
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        parallel tasks
                    }
                }
            }
        }
    }
}
