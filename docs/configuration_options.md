# scylla-cluster-tests configuration options

Every option can be set in a config file, or as an environment variable named
`SCT_<OPTION>` (upper-cased). Options are grouped by what they configure: cross-cutting
concerns first, then one page per backend, then one per test type.

#### Sections
* Some groups hold their options in a section, e.g. `agent`: in YAML they nest under
       the section key (`agent: {enabled: true}`), and they are listed by their dotted
       path (`agent.enabled`).
* A section field is set from the environment as `SCT_<SECTION>__<FIELD>`
       (`SCT_AGENT__ENABLED=true`); a whole section, or a field holding a list or a
       nested section, takes a YAML or JSON string (`SCT_AGENT='{enabled: true}'`).
* Each layer (defaults, config files, environment) merges into a section field by
       field, so a config file setting `agent: {enabled: true}` keeps every other default.

#### Appending with environment variables or with config files
* **strings:** can be appended with adding `++` at the beginning of the string:
       `export SCT_APPEND_SCYLLA_ARGS="++ --overprovisioned 1"`
* **list:** can be appended by adding `++` as the first item of the list
       `export SCT_SCYLLA_D_OVERRIDES_FILES='["++", "extra_file/scylla.d/io.conf"]'`

#### Nested (dict/list) options
* A single sub-key of a dict/list option can be set on its own, without
       quoting the whole value, using either dot-notation or double-underscore
       notation: `SCT_STRESS_IMAGE.ycsb=...` or `SCT_STRESS_IMAGE__ycsb=...`.
* `__` is the bash-exportable form (dots are invalid in bash variable names),
       so prefer it with plain `export`, e.g. `export SCT_STRESS_IMAGE__ycsb=...`.
* Sub-keys containing `-` (e.g. `cassandra-stress`) still require the dot form,
       set via `env 'SCT_STRESS_IMAGE.cassandra-stress=...' ...`, since `-` is not
       a valid bash identifier character either.
* **Case matters:** the `__` form lower-cases the sub-key (e.g.
       `SCT_INSTANCE_TYPE_DB__ARCH` becomes sub-key `arch`), while the `.` form
       preserves case verbatim (`SCT_INSTANCE_TYPE_DB.ARCH` stays `ARCH`). This
       matters for sub-keys consumed by case-sensitive lookups -- prefer
       uppercase sub-keys with `__` (they'll be lowered, matching the common
       convention) rather than the case-preserving dot form.

## Groups

551 options across 29 groups.

| Group | Options | What it covers |
|---|---:|---|
| [General and provisioning](configuration_options/general-and-provisioning.md) | 83 | Cluster topology, region/AZ placement, instance provisioning, credentials and test-level plumbing. Options here apply to every... |
| [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) | 44 | Which Scylla to install and how it is configured: repos, versions, distro, `scylla.yaml`/command-line options, experimental... |
| [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) | 12 | Which disruptions run, how often, and how targets are selected. |
| [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) | 74 | The load applied to the cluster: stress tool command lines, loader-side settings and stress duration. **Which option belongs... |
| [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) | 17 | The monitoring stack, event severities, Argus reporting and email reports. |
| [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) | 13 | How logs and diagnostics are collected, and what happens to the resources when the test ends. |
| [Scylla Doctor](configuration_options/scylla-doctor.md) | 6 | The scylla-doctor diagnostic tool. It is both a subject under test (the artifact tests run it and assert on its findings) and... |
| [Scylla Manager](configuration_options/scylla-manager.md) | 26 | Scylla Manager server and agent: versions, repos and backup/restore settings. |
| [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) | 10 | A second database cluster used for comparison or migration testing -- the 'oracle' cluster in Gemini runs, or a Cassandra... |
| [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) | 10 | Scylla's DynamoDB-compatible API: the endpoint, write isolation, load-balancing and the credentials the tests use against it. |
| [Vector Store](configuration_options/vector-store.md) | 12 | The Vector Store service under test alongside Scylla. |
| [Kafka / CDC connectors](configuration_options/kafka-cdc-connectors.md) | 2 | Kafka deployment and connector configuration for CDC testing. |
| [AWS backend](configuration_options/aws-backend.md) | 22 | AWS-specific provisioning: AMIs, EC2 instance and disk settings, placement groups, capacity reservations and dedicated hosts. |
| [GCE backend](configuration_options/gce-backend.md) | 24 | Google Compute Engine provisioning. |
| [Azure backend](configuration_options/azure-backend.md) | 13 | Microsoft Azure provisioning. |
| [OCI backend](configuration_options/oci-backend.md) | 10 | Oracle Cloud Infrastructure provisioning. |
| [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) | 43 | Scylla Operator deployments: EKS, GKE and local kind clusters. |
| [Docker backend](configuration_options/docker-backend.md) | 2 | Running the cluster as local Docker containers. |
| [Baremetal backend](configuration_options/baremetal-backend.md) | 8 | Running against pre-existing hosts that SCT does not provision. |
| [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) | 12 | Clusters provisioned through the Scylla Cloud API, including the legacy siren `cloud_*` options. |
| [Minicloud](configuration_options/minicloud.md) | 25 | Minicloud is an AWS-API-compatible environment rather than a cloud of its own: it runs with the `aws`, `gce` or `azure`... |
| [Longevity tests](configuration_options/longevity-tests.md) | 13 | Options specific to long-running longevity test scenarios. |
| [Performance regression tests](configuration_options/performance-regression-tests.md) | 19 | Throughput/latency measurement runs, including gradual-throughput steps and HDR histogram settings. |
| [Upgrade tests](configuration_options/upgrade-tests.md) | 20 | Rolling upgrade and rollback scenarios: target versions and the load applied across the upgrade. |
| [Grow cluster tests](configuration_options/grow-cluster-tests.md) | 2 | Scaling the cluster up and down during a test. |
| [Refresh (sstable loading) tests](configuration_options/refresh-sstable-loading-tests.md) | 3 | Loading pre-built SSTables into a running cluster via nodetool refresh. |
| [Jepsen tests](configuration_options/jepsen-tests.md) | 4 | Jepsen consistency test runs. |
| [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) | 13 | The EMR cluster that runs the Spark migrator job. |
| [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) | 9 | The migration job itself: source and target keyspaces/tables and validation. |

## All options, alphabetically

| Option | Environment variable | Group |
|---|---|---|
| [`adaptive_timeout_multipliers`](configuration_options/general-and-provisioning.md#adaptive_timeout_multipliers) | `SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`adaptive_timeout_store_metrics`](configuration_options/general-and-provisioning.md#adaptive_timeout_store_metrics) | `SCT_ADAPTIVE_TIMEOUT_STORE_METRICS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`add_cs_user_profiles_extra_tables`](configuration_options/stress-commands-and-load-generation.md#add_cs_user_profiles_extra_tables) | `SCT_ADD_CS_USER_PROFILES_EXTRA_TABLES` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`add_node_cnt`](configuration_options/general-and-provisioning.md#add_node_cnt) | `SCT_ADD_NODE_CNT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent`](configuration_options/general-and-provisioning.md#agent) | `SCT_AGENT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent.binary_url`](configuration_options/general-and-provisioning.md#agent.binary_url) | `SCT_AGENT__BINARY_URL` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent.enabled`](configuration_options/general-and-provisioning.md#agent.enabled) | `SCT_AGENT__ENABLED` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent.log_level`](configuration_options/general-and-provisioning.md#agent.log_level) | `SCT_AGENT__LOG_LEVEL` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent.max_concurrent_jobs`](configuration_options/general-and-provisioning.md#agent.max_concurrent_jobs) | `SCT_AGENT__MAX_CONCURRENT_JOBS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent.port`](configuration_options/general-and-provisioning.md#agent.port) | `SCT_AGENT__PORT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`agent.tls`](configuration_options/general-and-provisioning.md#agent.tls) | `SCT_AGENT__TLS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`alternator_access_key_id`](configuration_options/alternator-dynamodb-api.md#alternator_access_key_id) | `SCT_ALTERNATOR_ACCESS_KEY_ID` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_enforce_authorization`](configuration_options/alternator-dynamodb-api.md#alternator_enforce_authorization) | `SCT_ALTERNATOR_ENFORCE_AUTHORIZATION` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_loadbalancing`](configuration_options/alternator-dynamodb-api.md#alternator_loadbalancing) | `SCT_ALTERNATOR_LOADBALANCING` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_port`](configuration_options/alternator-dynamodb-api.md#alternator_port) | `SCT_ALTERNATOR_PORT` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_secret_access_key`](configuration_options/alternator-dynamodb-api.md#alternator_secret_access_key) | `SCT_ALTERNATOR_SECRET_ACCESS_KEY` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_stress_rate`](configuration_options/stress-commands-and-load-generation.md#alternator_stress_rate) | `SCT_ALTERNATOR_STRESS_RATE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`alternator_test_table`](configuration_options/alternator-dynamodb-api.md#alternator_test_table) | `SCT_ALTERNATOR_TEST_TABLE` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_trust_all_certificates`](configuration_options/alternator-dynamodb-api.md#alternator_trust_all_certificates) | `SCT_ALTERNATOR_TRUST_ALL_CERTIFICATES` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_use_dns_routing`](configuration_options/alternator-dynamodb-api.md#alternator_use_dns_routing) | `SCT_ALTERNATOR_USE_DNS_ROUTING` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`alternator_write_always_lwt_stress_rate`](configuration_options/stress-commands-and-load-generation.md#alternator_write_always_lwt_stress_rate) | `SCT_ALTERNATOR_WRITE_ALWAYS_LWT_STRESS_RATE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`alternator_write_isolation`](configuration_options/alternator-dynamodb-api.md#alternator_write_isolation) | `SCT_ALTERNATOR_WRITE_ISOLATION` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`ami_db_scylla_user`](configuration_options/aws-backend.md#ami_db_scylla_user) | `SCT_AMI_DB_SCYLLA_USER` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_db_cassandra`](configuration_options/aws-backend.md#ami_id_db_cassandra) | `SCT_AMI_ID_DB_CASSANDRA` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_db_oracle`](configuration_options/aws-backend.md#ami_id_db_oracle) | `SCT_AMI_ID_DB_ORACLE` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_db_scylla`](configuration_options/aws-backend.md#ami_id_db_scylla) | `SCT_AMI_ID_DB_SCYLLA` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_db_scylla_desc`](configuration_options/aws-backend.md#ami_id_db_scylla_desc) | `SCT_AMI_ID_DB_SCYLLA_DESC` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_loader`](configuration_options/aws-backend.md#ami_id_loader) | `SCT_AMI_ID_LOADER` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_monitor`](configuration_options/aws-backend.md#ami_id_monitor) | `SCT_AMI_ID_MONITOR` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_id_vector_store`](configuration_options/aws-backend.md#ami_id_vector_store) | `SCT_AMI_ID_VECTOR_STORE` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_loader_user`](configuration_options/aws-backend.md#ami_loader_user) | `SCT_AMI_LOADER_USER` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_monitor_user`](configuration_options/aws-backend.md#ami_monitor_user) | `SCT_AMI_MONITOR_USER` | [AWS backend](configuration_options/aws-backend.md) |
| [`ami_vector_store_user`](configuration_options/aws-backend.md#ami_vector_store_user) | `SCT_AMI_VECTOR_STORE_USER` | [AWS backend](configuration_options/aws-backend.md) |
| [`append_scylla_args`](configuration_options/scylla-installation-and-configuration.md#append_scylla_args) | `SCT_APPEND_SCYLLA_ARGS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`append_scylla_args_oracle`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#append_scylla_args_oracle) | `SCT_APPEND_SCYLLA_ARGS_ORACLE` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`append_scylla_node_exporter_args`](configuration_options/scylla-installation-and-configuration.md#append_scylla_node_exporter_args) | `SCT_APPEND_SCYLLA_NODE_EXPORTER_ARGS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`append_scylla_setup_args`](configuration_options/scylla-installation-and-configuration.md#append_scylla_setup_args) | `SCT_APPEND_SCYLLA_SETUP_ARGS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`append_scylla_yaml`](configuration_options/scylla-installation-and-configuration.md#append_scylla_yaml) | `SCT_APPEND_SCYLLA_YAML` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`argus_email_report_template`](configuration_options/monitoring-events-and-reporting.md#argus_email_report_template) | `SCT_ARGUS_EMAIL_REPORT_TEMPLATE` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`argus_use_ssh_tunnel`](configuration_options/monitoring-events-and-reporting.md#argus_use_ssh_tunnel) | `SCT_ARGUS_USE_SSH_TUNNEL` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`assert_linux_distro_features`](configuration_options/scylla-installation-and-configuration.md#assert_linux_distro_features) | `SCT_ASSERT_LINUX_DISTRO_FEATURES` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`authenticator`](configuration_options/scylla-installation-and-configuration.md#authenticator) | `SCT_AUTHENTICATOR` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`authenticator_password`](configuration_options/scylla-installation-and-configuration.md#authenticator_password) | `SCT_AUTHENTICATOR_PASSWORD` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`authenticator_user`](configuration_options/scylla-installation-and-configuration.md#authenticator_user) | `SCT_AUTHENTICATOR_USER` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`authorizer`](configuration_options/scylla-installation-and-configuration.md#authorizer) | `SCT_AUTHORIZER` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`availability_zone`](configuration_options/general-and-provisioning.md#availability_zone) | `SCT_AVAILABILITY_ZONE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`aws_dedicated_host_ids`](configuration_options/aws-backend.md#aws_dedicated_host_ids) | `SCT_AWS_DEDICATED_HOST_IDS` | [AWS backend](configuration_options/aws-backend.md) |
| [`aws_fallback_to_next_availability_zone`](configuration_options/aws-backend.md#aws_fallback_to_next_availability_zone) | `SCT_AWS_FALLBACK_TO_NEXT_AVAILABILITY_ZONE` | [AWS backend](configuration_options/aws-backend.md) |
| [`aws_instance_profile_name_db`](configuration_options/aws-backend.md#aws_instance_profile_name_db) | `SCT_AWS_INSTANCE_PROFILE_NAME_DB` | [AWS backend](configuration_options/aws-backend.md) |
| [`aws_instance_profile_name_loader`](configuration_options/aws-backend.md#aws_instance_profile_name_loader) | `SCT_AWS_INSTANCE_PROFILE_NAME_LOADER` | [AWS backend](configuration_options/aws-backend.md) |
| [`azure_image_db`](configuration_options/azure-backend.md#azure_image_db) | `SCT_AZURE_IMAGE_DB` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_image_db_oracle`](configuration_options/azure-backend.md#azure_image_db_oracle) | `SCT_AZURE_IMAGE_DB_ORACLE` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_image_loader`](configuration_options/azure-backend.md#azure_image_loader) | `SCT_AZURE_IMAGE_LOADER` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_image_monitor`](configuration_options/azure-backend.md#azure_image_monitor) | `SCT_AZURE_IMAGE_MONITOR` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_image_username`](configuration_options/azure-backend.md#azure_image_username) | `SCT_AZURE_IMAGE_USERNAME` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_instance_type_db`](configuration_options/azure-backend.md#azure_instance_type_db) | `SCT_AZURE_INSTANCE_TYPE_DB` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_instance_type_db_oracle`](configuration_options/azure-backend.md#azure_instance_type_db_oracle) | `SCT_AZURE_INSTANCE_TYPE_DB_ORACLE` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_instance_type_loader`](configuration_options/azure-backend.md#azure_instance_type_loader) | `SCT_AZURE_INSTANCE_TYPE_LOADER` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_instance_type_monitor`](configuration_options/azure-backend.md#azure_instance_type_monitor) | `SCT_AZURE_INSTANCE_TYPE_MONITOR` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_provision_stuck_vm_recreate_attempts`](configuration_options/azure-backend.md#azure_provision_stuck_vm_recreate_attempts) | `SCT_AZURE_PROVISION_STUCK_VM_RECREATE_ATTEMPTS` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_provision_stuck_vm_timeout`](configuration_options/azure-backend.md#azure_provision_stuck_vm_timeout) | `SCT_AZURE_PROVISION_STUCK_VM_TIMEOUT` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_provision_stuck_vm_total_timeout`](configuration_options/azure-backend.md#azure_provision_stuck_vm_total_timeout) | `SCT_AZURE_PROVISION_STUCK_VM_TOTAL_TIMEOUT` | [Azure backend](configuration_options/azure-backend.md) |
| [`azure_region_name`](configuration_options/azure-backend.md#azure_region_name) | `SCT_AZURE_REGION_NAME` | [Azure backend](configuration_options/azure-backend.md) |
| [`backtrace_decoding`](configuration_options/monitoring-events-and-reporting.md#backtrace_decoding) | `SCT_BACKTRACE_DECODING` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`backtrace_decoding_disable_regex`](configuration_options/monitoring-events-and-reporting.md#backtrace_decoding_disable_regex) | `SCT_BACKTRACE_DECODING_DISABLE_REGEX` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`backtrace_stall_decoding`](configuration_options/monitoring-events-and-reporting.md#backtrace_stall_decoding) | `SCT_BACKTRACE_STALL_DECODING` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`backup_bucket_backend`](configuration_options/scylla-manager.md#backup_bucket_backend) | `SCT_BACKUP_BUCKET_BACKEND` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`backup_bucket_location`](configuration_options/scylla-manager.md#backup_bucket_location) | `SCT_BACKUP_BUCKET_LOCATION` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`bare_loaders`](configuration_options/stress-commands-and-load-generation.md#bare_loaders) | `SCT_BARE_LOADERS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`batch_size`](configuration_options/stress-commands-and-load-generation.md#batch_size) | `SCT_BATCH_SIZE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`billing_project`](configuration_options/general-and-provisioning.md#billing_project) | `SCT_BILLING_PROJECT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`bisect_end_date`](configuration_options/general-and-provisioning.md#bisect_end_date) | `SCT_BISECT_END_DATE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`bisect_start_date`](configuration_options/general-and-provisioning.md#bisect_start_date) | `SCT_BISECT_START_DATE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`c_s_driver_version`](configuration_options/stress-commands-and-load-generation.md#c_s_driver_version) | `SCT_C_S_DRIVER_VERSION` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cassandra_broadcast_rpc_public`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#cassandra_broadcast_rpc_public) | `SCT_CASSANDRA_BROADCAST_RPC_PUBLIC` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`cassandra_num_tokens`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#cassandra_num_tokens) | `SCT_CASSANDRA_NUM_TOKENS` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`cassandra_oracle_version`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#cassandra_oracle_version) | `SCT_CASSANDRA_ORACLE_VERSION` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`cassandra_stress_population_size`](configuration_options/grow-cluster-tests.md#cassandra_stress_population_size) | `SCT_CASSANDRA_STRESS_POPULATION_SIZE` | [Grow cluster tests](configuration_options/grow-cluster-tests.md) |
| [`cassandra_stress_threads`](configuration_options/grow-cluster-tests.md#cassandra_stress_threads) | `SCT_CASSANDRA_STRESS_THREADS` | [Grow cluster tests](configuration_options/grow-cluster-tests.md) |
| [`cassandra_version`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#cassandra_version) | `SCT_CASSANDRA_VERSION` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`client_encrypt`](configuration_options/scylla-installation-and-configuration.md#client_encrypt) | `SCT_CLIENT_ENCRYPT` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`client_encrypt_mtls`](configuration_options/scylla-installation-and-configuration.md#client_encrypt_mtls) | `SCT_CLIENT_ENCRYPT_MTLS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`cloud_cluster_id`](configuration_options/scylla-cloud-xcloud-backend.md#cloud_cluster_id) | `SCT_CLOUD_CLUSTER_ID` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`cloud_credentials_path`](configuration_options/scylla-cloud-xcloud-backend.md#cloud_credentials_path) | `SCT_CLOUD_CREDENTIALS_PATH` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`cloud_prom_bearer_token`](configuration_options/scylla-cloud-xcloud-backend.md#cloud_prom_bearer_token) | `SCT_CLOUD_PROM_BEARER_TOKEN` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`cloud_prom_host`](configuration_options/scylla-cloud-xcloud-backend.md#cloud_prom_host) | `SCT_CLOUD_PROM_HOST` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`cloud_prom_path`](configuration_options/scylla-cloud-xcloud-backend.md#cloud_prom_path) | `SCT_CLOUD_PROM_PATH` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`cluster_backend`](configuration_options/general-and-provisioning.md#cluster_backend) | `SCT_CLUSTER_BACKEND` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`cluster_health_check`](configuration_options/general-and-provisioning.md#cluster_health_check) | `SCT_CLUSTER_HEALTH_CHECK` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`cluster_health_check_parallel_workers`](configuration_options/general-and-provisioning.md#cluster_health_check_parallel_workers) | `SCT_CLUSTER_HEALTH_CHECK_PARALLEL_WORKERS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`cluster_target_size`](configuration_options/longevity-tests.md#cluster_target_size) | `SCT_CLUSTER_TARGET_SIZE` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`collect_logs`](configuration_options/logs-diagnostics-and-teardown.md#collect_logs) | `SCT_COLLECT_LOGS` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`collect_nvme_diagnostics`](configuration_options/logs-diagnostics-and-teardown.md#collect_nvme_diagnostics) | `SCT_COLLECT_NVME_DIAGNOSTICS` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`compaction_strategy`](configuration_options/longevity-tests.md#compaction_strategy) | `SCT_COMPACTION_STRATEGY` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`config_files`](configuration_options/general-and-provisioning.md#config_files) | `SCT_CONFIG_FILES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`cs_debug`](configuration_options/stress-commands-and-load-generation.md#cs_debug) | `SCT_CS_DEBUG` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cs_docker_memory_limit_percent`](configuration_options/stress-commands-and-load-generation.md#cs_docker_memory_limit_percent) | `SCT_CS_DOCKER_MEMORY_LIMIT_PERCENT` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cs_duration`](configuration_options/stress-commands-and-load-generation.md#cs_duration) | `SCT_CS_DURATION` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cs_extra_jvm_opts`](configuration_options/stress-commands-and-load-generation.md#cs_extra_jvm_opts) | `SCT_CS_EXTRA_JVM_OPTS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cs_populating_distribution`](configuration_options/stress-commands-and-load-generation.md#cs_populating_distribution) | `SCT_CS_POPULATING_DISTRIBUTION` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cs_safepoint_logging`](configuration_options/stress-commands-and-load-generation.md#cs_safepoint_logging) | `SCT_CS_SAFEPOINT_LOGGING` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`cs_user_profiles`](configuration_options/stress-commands-and-load-generation.md#cs_user_profiles) | `SCT_CS_USER_PROFILES` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`data_validation`](configuration_options/longevity-tests.md#data_validation) | `SCT_DATA_VALIDATION` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`data_volume_disk_iops`](configuration_options/general-and-provisioning.md#data_volume_disk_iops) | `SCT_DATA_VOLUME_DISK_IOPS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`data_volume_disk_num`](configuration_options/general-and-provisioning.md#data_volume_disk_num) | `SCT_DATA_VOLUME_DISK_NUM` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`data_volume_disk_size`](configuration_options/general-and-provisioning.md#data_volume_disk_size) | `SCT_DATA_VOLUME_DISK_SIZE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`data_volume_disk_throughput`](configuration_options/general-and-provisioning.md#data_volume_disk_throughput) | `SCT_DATA_VOLUME_DISK_THROUGHPUT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`data_volume_disk_type`](configuration_options/general-and-provisioning.md#data_volume_disk_type) | `SCT_DATA_VOLUME_DISK_TYPE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`db_nodes_private_ip`](configuration_options/baremetal-backend.md#db_nodes_private_ip) | `SCT_DB_NODES_PRIVATE_IP` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`db_nodes_public_ip`](configuration_options/baremetal-backend.md#db_nodes_public_ip) | `SCT_DB_NODES_PUBLIC_IP` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`db_nodes_shards_selection`](configuration_options/general-and-provisioning.md#db_nodes_shards_selection) | `SCT_DB_NODES_SHARDS_SELECTION` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`db_type`](configuration_options/scylla-installation-and-configuration.md#db_type) | `SCT_DB_TYPE` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`disable_raft`](configuration_options/upgrade-tests.md#disable_raft) | `SCT_DISABLE_RAFT` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`docker_image`](configuration_options/docker-backend.md#docker_image) | `SCT_DOCKER_IMAGE` | [Docker backend](configuration_options/docker-backend.md) |
| [`docker_image_cassandra`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#docker_image_cassandra) | `SCT_DOCKER_IMAGE_CASSANDRA` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`docker_min_free_space_gb_loader`](configuration_options/general-and-provisioning.md#docker_min_free_space_gb_loader) | `SCT_DOCKER_MIN_FREE_SPACE_GB_LOADER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`docker_min_free_space_gb_monitor`](configuration_options/general-and-provisioning.md#docker_min_free_space_gb_monitor) | `SCT_DOCKER_MIN_FREE_SPACE_GB_MONITOR` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`docker_network`](configuration_options/docker-backend.md#docker_network) | `SCT_DOCKER_NETWORK` | [Docker backend](configuration_options/docker-backend.md) |
| [`download_from_s3`](configuration_options/monitoring-events-and-reporting.md#download_from_s3) | `SCT_DOWNLOAD_FROM_S3` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`dynamodb_primarykey_type`](configuration_options/alternator-dynamodb-api.md#dynamodb_primarykey_type) | `SCT_DYNAMODB_PRIMARYKEY_TYPE` | [Alternator (DynamoDB API)](configuration_options/alternator-dynamodb-api.md) |
| [`effective_compression_ratio`](configuration_options/stress-commands-and-load-generation.md#effective_compression_ratio) | `SCT_EFFECTIVE_COMPRESSION_RATIO` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`eks_admin_arn`](configuration_options/kubernetes-backends-eks-gke-kind.md#eks_admin_arn) | `SCT_EKS_ADMIN_ARN` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`eks_cluster_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#eks_cluster_version) | `SCT_EKS_CLUSTER_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`eks_nodegroup_role_arn`](configuration_options/kubernetes-backends-eks-gke-kind.md#eks_nodegroup_role_arn) | `SCT_EKS_NODEGROUP_ROLE_ARN` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`eks_role_arn`](configuration_options/kubernetes-backends-eks-gke-kind.md#eks_role_arn) | `SCT_EKS_ROLE_ARN` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`eks_service_ipv4_cidr`](configuration_options/kubernetes-backends-eks-gke-kind.md#eks_service_ipv4_cidr) | `SCT_EKS_SERVICE_IPV4_CIDR` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`eks_vpc_cni_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#eks_vpc_cni_version) | `SCT_EKS_VPC_CNI_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`email_recipients`](configuration_options/monitoring-events-and-reporting.md#email_recipients) | `SCT_EMAIL_RECIPIENTS` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`email_subject_postfix`](configuration_options/monitoring-events-and-reporting.md#email_subject_postfix) | `SCT_EMAIL_SUBJECT_POSTFIX` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`emr_applications`](configuration_options/amazon-emr-spark-migrator.md#emr_applications) | `SCT_EMR_APPLICATIONS` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_install_spark4_via_bootstrap`](configuration_options/amazon-emr-spark-migrator.md#emr_install_spark4_via_bootstrap) | `SCT_EMR_INSTALL_SPARK4_VIA_BOOTSTRAP` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_instance_count_core`](configuration_options/amazon-emr-spark-migrator.md#emr_instance_count_core) | `SCT_EMR_INSTANCE_COUNT_CORE` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_instance_count_task`](configuration_options/amazon-emr-spark-migrator.md#emr_instance_count_task) | `SCT_EMR_INSTANCE_COUNT_TASK` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_instance_type_core`](configuration_options/amazon-emr-spark-migrator.md#emr_instance_type_core) | `SCT_EMR_INSTANCE_TYPE_CORE` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_instance_type_master`](configuration_options/amazon-emr-spark-migrator.md#emr_instance_type_master) | `SCT_EMR_INSTANCE_TYPE_MASTER` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_instance_type_task`](configuration_options/amazon-emr-spark-migrator.md#emr_instance_type_task) | `SCT_EMR_INSTANCE_TYPE_TASK` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_keep_alive`](configuration_options/amazon-emr-spark-migrator.md#emr_keep_alive) | `SCT_EMR_KEEP_ALIVE` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_log_uri`](configuration_options/amazon-emr-spark-migrator.md#emr_log_uri) | `SCT_EMR_LOG_URI` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_release_label`](configuration_options/amazon-emr-spark-migrator.md#emr_release_label) | `SCT_EMR_RELEASE_LABEL` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_spark_migrator_jar_path`](configuration_options/amazon-emr-spark-migrator.md#emr_spark_migrator_jar_path) | `SCT_EMR_SPARK_MIGRATOR_JAR_PATH` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_spark_migrator_release`](configuration_options/amazon-emr-spark-migrator.md#emr_spark_migrator_release) | `SCT_EMR_SPARK_MIGRATOR_RELEASE` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`emr_spot_bid_percentage`](configuration_options/amazon-emr-spark-migrator.md#emr_spot_bid_percentage) | `SCT_EMR_SPOT_BID_PERCENTAGE` | [Amazon EMR (spark-migrator)](configuration_options/amazon-emr-spark-migrator.md) |
| [`enable_argus`](configuration_options/monitoring-events-and-reporting.md#enable_argus) | `SCT_ENABLE_ARGUS` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`enable_kernel_panic_checker`](configuration_options/monitoring-events-and-reporting.md#enable_kernel_panic_checker) | `SCT_ENABLE_KERNEL_PANIC_CHECKER` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`enable_kms_key_rotation`](configuration_options/scylla-installation-and-configuration.md#enable_kms_key_rotation) | `SCT_ENABLE_KMS_KEY_ROTATION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`enable_tablets_on_upgrade`](configuration_options/upgrade-tests.md#enable_tablets_on_upgrade) | `SCT_ENABLE_TABLETS_ON_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`enable_truncate_checks_on_node_upgrade`](configuration_options/upgrade-tests.md#enable_truncate_checks_on_node_upgrade) | `SCT_ENABLE_TRUNCATE_CHECKS_ON_NODE_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`enable_views_with_tablets_on_upgrade`](configuration_options/upgrade-tests.md#enable_views_with_tablets_on_upgrade) | `SCT_ENABLE_VIEWS_WITH_TABLETS_ON_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`endpoint_snitch`](configuration_options/scylla-installation-and-configuration.md#endpoint_snitch) | `SCT_ENDPOINT_SNITCH` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`enterprise_disable_kms`](configuration_options/scylla-installation-and-configuration.md#enterprise_disable_kms) | `SCT_ENTERPRISE_DISABLE_KMS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`execute_post_behavior`](configuration_options/logs-diagnostics-and-teardown.md#execute_post_behavior) | `SCT_EXECUTE_POST_BEHAVIOR` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`experimental_features`](configuration_options/scylla-installation-and-configuration.md#experimental_features) | `SCT_EXPERIMENTAL_FEATURES` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`extra_network_interface`](configuration_options/aws-backend.md#extra_network_interface) | `SCT_EXTRA_NETWORK_INTERFACE` | [AWS backend](configuration_options/aws-backend.md) |
| [`fallback_to_next_availability_zone`](configuration_options/general-and-provisioning.md#fallback_to_next_availability_zone) | `SCT_FALLBACK_TO_NEXT_AVAILABILITY_ZONE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`fallback_to_next_region`](configuration_options/general-and-provisioning.md#fallback_to_next_region) | `SCT_FALLBACK_TO_NEXT_REGION` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`force_run_iotune`](configuration_options/general-and-provisioning.md#force_run_iotune) | `SCT_FORCE_RUN_IOTUNE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`gce_datacenter`](configuration_options/gce-backend.md#gce_datacenter) | `SCT_GCE_DATACENTER` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_image_db`](configuration_options/gce-backend.md#gce_image_db) | `SCT_GCE_IMAGE_DB` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_image_db_oracle`](configuration_options/gce-backend.md#gce_image_db_oracle) | `SCT_GCE_IMAGE_DB_ORACLE` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_image_loader`](configuration_options/gce-backend.md#gce_image_loader) | `SCT_GCE_IMAGE_LOADER` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_image_monitor`](configuration_options/gce-backend.md#gce_image_monitor) | `SCT_GCE_IMAGE_MONITOR` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_image_username`](configuration_options/gce-backend.md#gce_image_username) | `SCT_GCE_IMAGE_USERNAME` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_instance_type_db`](configuration_options/gce-backend.md#gce_instance_type_db) | `SCT_GCE_INSTANCE_TYPE_DB` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_instance_type_db_oracle`](configuration_options/gce-backend.md#gce_instance_type_db_oracle) | `SCT_GCE_INSTANCE_TYPE_DB_ORACLE` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_instance_type_loader`](configuration_options/gce-backend.md#gce_instance_type_loader) | `SCT_GCE_INSTANCE_TYPE_LOADER` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_instance_type_monitor`](configuration_options/gce-backend.md#gce_instance_type_monitor) | `SCT_GCE_INSTANCE_TYPE_MONITOR` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_n_local_ssd_disk_db`](configuration_options/gce-backend.md#gce_n_local_ssd_disk_db) | `SCT_GCE_N_LOCAL_SSD_DISK_DB` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_n_local_ssd_disk_loader`](configuration_options/gce-backend.md#gce_n_local_ssd_disk_loader) | `SCT_GCE_N_LOCAL_SSD_DISK_LOADER` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_n_local_ssd_disk_monitor`](configuration_options/gce-backend.md#gce_n_local_ssd_disk_monitor) | `SCT_GCE_N_LOCAL_SSD_DISK_MONITOR` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_network`](configuration_options/gce-backend.md#gce_network) | `SCT_GCE_NETWORK` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_pd_ssd_disk_size_db`](configuration_options/gce-backend.md#gce_pd_ssd_disk_size_db) | `SCT_GCE_PD_SSD_DISK_SIZE_DB` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_pd_ssd_disk_size_loader`](configuration_options/gce-backend.md#gce_pd_ssd_disk_size_loader) | `SCT_GCE_PD_SSD_DISK_SIZE_LOADER` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_pd_ssd_disk_size_monitor`](configuration_options/gce-backend.md#gce_pd_ssd_disk_size_monitor) | `SCT_GCE_PD_SSD_DISK_SIZE_MONITOR` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_pd_standard_disk_size_db`](configuration_options/gce-backend.md#gce_pd_standard_disk_size_db) | `SCT_GCE_PD_STANDARD_DISK_SIZE_DB` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_project`](configuration_options/gce-backend.md#gce_project) | `SCT_GCE_PROJECT` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_root_disk_type_db`](configuration_options/gce-backend.md#gce_root_disk_type_db) | `SCT_GCE_ROOT_DISK_TYPE_DB` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_root_disk_type_loader`](configuration_options/gce-backend.md#gce_root_disk_type_loader) | `SCT_GCE_ROOT_DISK_TYPE_LOADER` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_root_disk_type_monitor`](configuration_options/gce-backend.md#gce_root_disk_type_monitor) | `SCT_GCE_ROOT_DISK_TYPE_MONITOR` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_setup_hybrid_raid`](configuration_options/gce-backend.md#gce_setup_hybrid_raid) | `SCT_GCE_SETUP_HYBRID_RAID` | [GCE backend](configuration_options/gce-backend.md) |
| [`gce_spot_obtainability_min`](configuration_options/gce-backend.md#gce_spot_obtainability_min) | `SCT_GCE_SPOT_OBTAINABILITY_MIN` | [GCE backend](configuration_options/gce-backend.md) |
| [`gemini_cmd`](configuration_options/stress-commands-and-load-generation.md#gemini_cmd) | `SCT_GEMINI_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`gemini_log_cql_statements`](configuration_options/stress-commands-and-load-generation.md#gemini_log_cql_statements) | `SCT_GEMINI_LOG_CQL_STATEMENTS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`gemini_schema_url`](configuration_options/stress-commands-and-load-generation.md#gemini_schema_url) | `SCT_GEMINI_SCHEMA_URL` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`gemini_seed`](configuration_options/stress-commands-and-load-generation.md#gemini_seed) | `SCT_GEMINI_SEED` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`gemini_table_options`](configuration_options/stress-commands-and-load-generation.md#gemini_table_options) | `SCT_GEMINI_TABLE_OPTIONS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`gke_cluster_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#gke_cluster_version) | `SCT_GKE_CLUSTER_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`gke_k8s_release_channel`](configuration_options/kubernetes-backends-eks-gke-kind.md#gke_k8s_release_channel) | `SCT_GKE_K8S_RELEASE_CHANNEL` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`grafana_screenshot_panels`](configuration_options/monitoring-events-and-reporting.md#grafana_screenshot_panels) | `SCT_GRAFANA_SCREENSHOT_PANELS` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`grow_cluster_during_stress`](configuration_options/longevity-tests.md#grow_cluster_during_stress) | `SCT_GROW_CLUSTER_DURING_STRESS` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`hinted_handoff`](configuration_options/scylla-installation-and-configuration.md#hinted_handoff) | `SCT_HINTED_HANDOFF` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`install_cassandra_exporter`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#install_cassandra_exporter) | `SCT_INSTALL_CASSANDRA_EXPORTER` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`install_mode`](configuration_options/scylla-installation-and-configuration.md#install_mode) | `SCT_INSTALL_MODE` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`instance_provision`](configuration_options/general-and-provisioning.md#instance_provision) | `SCT_INSTANCE_PROVISION` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_provision_fallback_on_demand`](configuration_options/general-and-provisioning.md#instance_provision_fallback_on_demand) | `SCT_INSTANCE_PROVISION_FALLBACK_ON_DEMAND` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_db`](configuration_options/general-and-provisioning.md#instance_type_db) | `SCT_INSTANCE_TYPE_DB` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_db_oracle`](configuration_options/general-and-provisioning.md#instance_type_db_oracle) | `SCT_INSTANCE_TYPE_DB_ORACLE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_db_target`](configuration_options/general-and-provisioning.md#instance_type_db_target) | `SCT_INSTANCE_TYPE_DB_TARGET` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_loader`](configuration_options/general-and-provisioning.md#instance_type_loader) | `SCT_INSTANCE_TYPE_LOADER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_monitor`](configuration_options/general-and-provisioning.md#instance_type_monitor) | `SCT_INSTANCE_TYPE_MONITOR` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_runner`](configuration_options/general-and-provisioning.md#instance_type_runner) | `SCT_INSTANCE_TYPE_RUNNER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`instance_type_vector_store`](configuration_options/general-and-provisioning.md#instance_type_vector_store) | `SCT_INSTANCE_TYPE_VECTOR_STORE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`internode_compression`](configuration_options/scylla-installation-and-configuration.md#internode_compression) | `SCT_INTERNODE_COMPRESSION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`internode_encryption`](configuration_options/scylla-installation-and-configuration.md#internode_encryption) | `SCT_INTERNODE_ENCRYPTION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`intra_node_comm_public`](configuration_options/general-and-provisioning.md#intra_node_comm_public) | `SCT_INTRA_NODE_COMM_PUBLIC` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`ip_ssh_connections`](configuration_options/general-and-provisioning.md#ip_ssh_connections) | `SCT_IP_SSH_CONNECTIONS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`jepsen_scylla_repo`](configuration_options/jepsen-tests.md#jepsen_scylla_repo) | `SCT_JEPSEN_SCYLLA_REPO` | [Jepsen tests](configuration_options/jepsen-tests.md) |
| [`jepsen_test_cmd`](configuration_options/jepsen-tests.md#jepsen_test_cmd) | `SCT_JEPSEN_TEST_CMD` | [Jepsen tests](configuration_options/jepsen-tests.md) |
| [`jepsen_test_count`](configuration_options/jepsen-tests.md#jepsen_test_count) | `SCT_JEPSEN_TEST_COUNT` | [Jepsen tests](configuration_options/jepsen-tests.md) |
| [`jepsen_test_run_policy`](configuration_options/jepsen-tests.md#jepsen_test_run_policy) | `SCT_JEPSEN_TEST_RUN_POLICY` | [Jepsen tests](configuration_options/jepsen-tests.md) |
| [`jmx_heap_memory`](configuration_options/scylla-installation-and-configuration.md#jmx_heap_memory) | `SCT_JMX_HEAP_MEMORY` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`k8s_cert_manager_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_cert_manager_version) | `SCT_K8S_CERT_MANAGER_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_db_node_service_type`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_db_node_service_type) | `SCT_K8S_DB_NODE_SERVICE_TYPE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_db_node_to_client_broadcast_ip_type`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_db_node_to_client_broadcast_ip_type) | `SCT_K8S_DB_NODE_TO_CLIENT_BROADCAST_IP_TYPE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_db_node_to_node_broadcast_ip_type`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_db_node_to_node_broadcast_ip_type) | `SCT_K8S_DB_NODE_TO_NODE_BROADCAST_IP_TYPE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_deploy_monitoring`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_deploy_monitoring) | `SCT_K8S_DEPLOY_MONITORING` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_enable_alternator`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_enable_alternator) | `SCT_K8S_ENABLE_ALTERNATOR` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_enable_performance_tuning`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_enable_performance_tuning) | `SCT_K8S_ENABLE_PERFORMANCE_TUNING` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_enable_sni`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_enable_sni) | `SCT_K8S_ENABLE_SNI` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_enable_tls`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_enable_tls) | `SCT_K8S_ENABLE_TLS` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_functional_test_dataset`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_functional_test_dataset) | `SCT_K8S_FUNCTIONAL_TEST_DATASET` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_instance_type_auxiliary`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_instance_type_auxiliary) | `SCT_K8S_INSTANCE_TYPE_AUXILIARY` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_instance_type_monitor`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_instance_type_monitor) | `SCT_K8S_INSTANCE_TYPE_MONITOR` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_loader_cluster_name`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_loader_cluster_name) | `SCT_K8S_LOADER_CLUSTER_NAME` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_loader_run_type`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_loader_run_type) | `SCT_K8S_LOADER_RUN_TYPE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_local_volume_provisioner_type`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_local_volume_provisioner_type) | `SCT_K8S_LOCAL_VOLUME_PROVISIONER_TYPE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_log_api_calls`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_log_api_calls) | `SCT_K8S_LOG_API_CALLS` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_minio_storage_size`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_minio_storage_size) | `SCT_K8S_MINIO_STORAGE_SIZE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_n_auxiliary_nodes`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_n_auxiliary_nodes) | `SCT_K8S_N_AUXILIARY_NODES` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_n_loader_pods_per_cluster`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_n_loader_pods_per_cluster) | `SCT_K8S_N_LOADER_PODS_PER_CLUSTER` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_n_monitor_nodes`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_n_monitor_nodes) | `SCT_K8S_N_MONITOR_NODES` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_n_scylla_pods_per_cluster`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_n_scylla_pods_per_cluster) | `SCT_K8S_N_SCYLLA_PODS_PER_CLUSTER` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_cluster_name`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_cluster_name) | `SCT_K8S_SCYLLA_CLUSTER_NAME` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_cpu_limit`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_cpu_limit) | `SCT_K8S_SCYLLA_CPU_LIMIT` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_disk_class`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_disk_class) | `SCT_K8S_SCYLLA_DISK_CLASS` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_disk_gi`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_disk_gi) | `SCT_K8S_SCYLLA_DISK_GI` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_memory_limit`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_memory_limit) | `SCT_K8S_SCYLLA_MEMORY_LIMIT` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_operator_chart_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_operator_chart_version) | `SCT_K8S_SCYLLA_OPERATOR_CHART_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_operator_docker_image`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_operator_docker_image) | `SCT_K8S_SCYLLA_OPERATOR_DOCKER_IMAGE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_operator_helm_repo`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_operator_helm_repo) | `SCT_K8S_SCYLLA_OPERATOR_HELM_REPO` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_operator_upgrade_chart_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_operator_upgrade_chart_version) | `SCT_K8S_SCYLLA_OPERATOR_UPGRADE_CHART_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_operator_upgrade_docker_image`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_operator_upgrade_docker_image) | `SCT_K8S_SCYLLA_OPERATOR_UPGRADE_DOCKER_IMAGE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_operator_upgrade_helm_repo`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_operator_upgrade_helm_repo) | `SCT_K8S_SCYLLA_OPERATOR_UPGRADE_HELM_REPO` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_scylla_utils_docker_image`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_scylla_utils_docker_image) | `SCT_K8S_SCYLLA_UTILS_DOCKER_IMAGE` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`k8s_use_chaos_mesh`](configuration_options/kubernetes-backends-eks-gke-kind.md#k8s_use_chaos_mesh) | `SCT_K8S_USE_CHAOS_MESH` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`kafka_backend`](configuration_options/kafka-cdc-connectors.md#kafka_backend) | `SCT_KAFKA_BACKEND` | [Kafka / CDC connectors](configuration_options/kafka-cdc-connectors.md) |
| [`kafka_connectors`](configuration_options/kafka-cdc-connectors.md#kafka_connectors) | `SCT_KAFKA_CONNECTORS` | [Kafka / CDC connectors](configuration_options/kafka-cdc-connectors.md) |
| [`keep_stress_alive_during_upgrade`](configuration_options/upgrade-tests.md#keep_stress_alive_during_upgrade) | `SCT_KEEP_STRESS_ALIVE_DURING_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`keyspace_num`](configuration_options/stress-commands-and-load-generation.md#keyspace_num) | `SCT_KEYSPACE_NUM` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`keystore_backend`](configuration_options/general-and-provisioning.md#keystore_backend) | `SCT_KEYSTORE_BACKEND` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`keystore_sm_prefix`](configuration_options/general-and-provisioning.md#keystore_sm_prefix) | `SCT_KEYSTORE_SM_PREFIX` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`keystore_sm_region`](configuration_options/general-and-provisioning.md#keystore_sm_region) | `SCT_KEYSTORE_SM_REGION` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`kms_key_rotation_interval`](configuration_options/scylla-installation-and-configuration.md#kms_key_rotation_interval) | `SCT_KMS_KEY_ROTATION_INTERVAL` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`lab_hosts`](configuration_options/baremetal-backend.md#lab_hosts) | `SCT_LAB_HOSTS` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`large_partition_stress_during_upgrade`](configuration_options/upgrade-tests.md#large_partition_stress_during_upgrade) | `SCT_LARGE_PARTITION_STRESS_DURING_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`latency_decorator_error_thresholds`](configuration_options/general-and-provisioning.md#latency_decorator_error_thresholds) | `SCT_LATENCY_DECORATOR_ERROR_THRESHOLDS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`latte_schema_parameters`](configuration_options/stress-commands-and-load-generation.md#latte_schema_parameters) | `SCT_LATTE_SCHEMA_PARAMETERS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`ldap_server_type`](configuration_options/scylla-installation-and-configuration.md#ldap_server_type) | `SCT_LDAP_SERVER_TYPE` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`loaders_private_ip`](configuration_options/baremetal-backend.md#loaders_private_ip) | `SCT_LOADERS_PRIVATE_IP` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`loaders_public_ip`](configuration_options/baremetal-backend.md#loaders_public_ip) | `SCT_LOADERS_PUBLIC_IP` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`logs_transport`](configuration_options/logs-diagnostics-and-teardown.md#logs_transport) | `SCT_LOGS_TRANSPORT` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`manager_backup_restore_method`](configuration_options/scylla-manager.md#manager_backup_restore_method) | `SCT_MANAGER_BACKUP_RESTORE_METHOD` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`manager_prometheus_port`](configuration_options/scylla-manager.md#manager_prometheus_port) | `SCT_MANAGER_PROMETHEUS_PORT` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`manager_scylla_backend_version`](configuration_options/scylla-manager.md#manager_scylla_backend_version) | `SCT_MANAGER_SCYLLA_BACKEND_VERSION` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`manager_version`](configuration_options/scylla-manager.md#manager_version) | `SCT_MANAGER_VERSION` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`max_deviation`](configuration_options/performance-regression-tests.md#max_deviation) | `SCT_MAX_DEVIATION` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`max_events_severities`](configuration_options/monitoring-events-and-reporting.md#max_events_severities) | `SCT_MAX_EVENTS_SEVERITIES` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`mgmt_agent_backup_config`](configuration_options/scylla-manager.md#mgmt_agent_backup_config) | `SCT_MGMT_AGENT_BACKUP_CONFIG` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_backup_keyspaces`](configuration_options/scylla-manager.md#mgmt_backup_keyspaces) | `SCT_MGMT_BACKUP_KEYSPACES` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_docker_image`](configuration_options/scylla-manager.md#mgmt_docker_image) | `SCT_MGMT_DOCKER_IMAGE` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_nodetool_refresh_flags`](configuration_options/scylla-manager.md#mgmt_nodetool_refresh_flags) | `SCT_MGMT_NODETOOL_REFRESH_FLAGS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_prepare_snapshot_size`](configuration_options/scylla-manager.md#mgmt_prepare_snapshot_size) | `SCT_MGMT_PREPARE_SNAPSHOT_SIZE` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_restore_extra_params`](configuration_options/scylla-manager.md#mgmt_restore_extra_params) | `SCT_MGMT_RESTORE_EXTRA_PARAMS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_reuse_backup_snapshot_name`](configuration_options/scylla-manager.md#mgmt_reuse_backup_snapshot_name) | `SCT_MGMT_REUSE_BACKUP_SNAPSHOT_NAME` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_skip_post_restore_stress_read`](configuration_options/scylla-manager.md#mgmt_skip_post_restore_stress_read) | `SCT_MGMT_SKIP_POST_RESTORE_STRESS_READ` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`mgmt_snapshots_preparer_params`](configuration_options/scylla-manager.md#mgmt_snapshots_preparer_params) | `SCT_MGMT_SNAPSHOTS_PREPARER_PARAMS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`migrator_run_validator`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_run_validator) | `SCT_MIGRATOR_RUN_VALIDATOR` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_source_hosts`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_source_hosts) | `SCT_MIGRATOR_SOURCE_HOSTS` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_source_keyspace`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_source_keyspace) | `SCT_MIGRATOR_SOURCE_KEYSPACE` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_source_table`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_source_table) | `SCT_MIGRATOR_SOURCE_TABLE` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_source_test_id`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_source_test_id) | `SCT_MIGRATOR_SOURCE_TEST_ID` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_step_timeout_minutes`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_step_timeout_minutes) | `SCT_MIGRATOR_STEP_TIMEOUT_MINUTES` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_target_keyspace`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_target_keyspace) | `SCT_MIGRATOR_TARGET_KEYSPACE` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`migrator_target_table`](configuration_options/spark-migrator-cassandra-to-scylla.md#migrator_target_table) | `SCT_MIGRATOR_TARGET_TABLE` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`mini_k8s_version`](configuration_options/kubernetes-backends-eks-gke-kind.md#mini_k8s_version) | `SCT_MINI_K8S_VERSION` | [Kubernetes backends (EKS/GKE/kind)](configuration_options/kubernetes-backends-eks-gke-kind.md) |
| [`minicloud_auto_memory_max`](configuration_options/minicloud.md#minicloud_auto_memory_max) | `SCT_MINICLOUD_AUTO_MEMORY_MAX` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_auto_vcpus_max`](configuration_options/minicloud.md#minicloud_auto_vcpus_max) | `SCT_MINICLOUD_AUTO_VCPUS_MAX` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_azure_scratch_resource_group`](configuration_options/minicloud.md#minicloud_azure_scratch_resource_group) | `SCT_MINICLOUD_AZURE_SCRATCH_RESOURCE_GROUP` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_container_cpus`](configuration_options/minicloud.md#minicloud_container_cpus) | `SCT_MINICLOUD_CONTAINER_CPUS` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_container_memory`](configuration_options/minicloud.md#minicloud_container_memory) | `SCT_MINICLOUD_CONTAINER_MEMORY` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_container_name`](configuration_options/minicloud.md#minicloud_container_name) | `SCT_MINICLOUD_CONTAINER_NAME` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_docker_image`](configuration_options/minicloud.md#minicloud_docker_image) | `SCT_MINICLOUD_DOCKER_IMAGE` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_endpoint_url`](configuration_options/minicloud.md#minicloud_endpoint_url) | `SCT_MINICLOUD_ENDPOINT_URL` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_gcs_bucket`](configuration_options/minicloud.md#minicloud_gcs_bucket) | `SCT_MINICLOUD_GCS_BUCKET` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_io_properties_margin`](configuration_options/minicloud.md#minicloud_io_properties_margin) | `SCT_MINICLOUD_IO_PROPERTIES_MARGIN` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_keep_alive`](configuration_options/minicloud.md#minicloud_keep_alive) | `SCT_MINICLOUD_KEEP_ALIVE` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight`](configuration_options/minicloud.md#minicloud_lightweight) | `SCT_MINICLOUD_LIGHTWEIGHT` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight_memory`](configuration_options/minicloud.md#minicloud_lightweight_memory) | `SCT_MINICLOUD_LIGHTWEIGHT_MEMORY` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight_memory_loader`](configuration_options/minicloud.md#minicloud_lightweight_memory_loader) | `SCT_MINICLOUD_LIGHTWEIGHT_MEMORY_LOADER` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight_memory_monitor`](configuration_options/minicloud.md#minicloud_lightweight_memory_monitor) | `SCT_MINICLOUD_LIGHTWEIGHT_MEMORY_MONITOR` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight_vcpus`](configuration_options/minicloud.md#minicloud_lightweight_vcpus) | `SCT_MINICLOUD_LIGHTWEIGHT_VCPUS` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight_vcpus_loader`](configuration_options/minicloud.md#minicloud_lightweight_vcpus_loader) | `SCT_MINICLOUD_LIGHTWEIGHT_VCPUS_LOADER` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lightweight_vcpus_monitor`](configuration_options/minicloud.md#minicloud_lightweight_vcpus_monitor) | `SCT_MINICLOUD_LIGHTWEIGHT_VCPUS_MONITOR` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_lock_guest_memory`](configuration_options/minicloud.md#minicloud_lock_guest_memory) | `SCT_MINICLOUD_LOCK_GUEST_MEMORY` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_regions`](configuration_options/minicloud.md#minicloud_regions) | `SCT_MINICLOUD_REGIONS` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_s3_passthrough_buckets`](configuration_options/minicloud.md#minicloud_s3_passthrough_buckets) | `SCT_MINICLOUD_S3_PASSTHROUGH_BUCKETS` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_scylla_overcommitted_cpu`](configuration_options/minicloud.md#minicloud_scylla_overcommitted_cpu) | `SCT_MINICLOUD_SCYLLA_OVERCOMMITTED_CPU` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_scylla_reserve_memory`](configuration_options/minicloud.md#minicloud_scylla_reserve_memory) | `SCT_MINICLOUD_SCYLLA_RESERVE_MEMORY` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_skip_memory_check`](configuration_options/minicloud.md#minicloud_skip_memory_check) | `SCT_MINICLOUD_SKIP_MEMORY_CHECK` | [Minicloud](configuration_options/minicloud.md) |
| [`minicloud_state_dir`](configuration_options/minicloud.md#minicloud_state_dir) | `SCT_MINICLOUD_STATE_DIR` | [Minicloud](configuration_options/minicloud.md) |
| [`monitor_branch`](configuration_options/monitoring-events-and-reporting.md#monitor_branch) | `SCT_MONITOR_BRANCH` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`monitor_nodes_private_ip`](configuration_options/baremetal-backend.md#monitor_nodes_private_ip) | `SCT_MONITOR_NODES_PRIVATE_IP` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`monitor_nodes_public_ip`](configuration_options/baremetal-backend.md#monitor_nodes_public_ip) | `SCT_MONITOR_NODES_PUBLIC_IP` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`n_db_nodes`](configuration_options/general-and-provisioning.md#n_db_nodes) | `SCT_N_DB_NODES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`n_db_zero_token_nodes`](configuration_options/general-and-provisioning.md#n_db_zero_token_nodes) | `SCT_N_DB_ZERO_TOKEN_NODES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`n_loaders`](configuration_options/general-and-provisioning.md#n_loaders) | `SCT_N_LOADERS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`n_monitor_nodes`](configuration_options/general-and-provisioning.md#n_monitor_nodes) | `SCT_N_MONITOR_NODES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`n_stress_process`](configuration_options/performance-regression-tests.md#n_stress_process) | `SCT_N_STRESS_PROCESS` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`n_test_oracle_db_nodes`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#n_test_oracle_db_nodes) | `SCT_N_TEST_ORACLE_DB_NODES` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`n_vector_store_nodes`](configuration_options/vector-store.md#n_vector_store_nodes) | `SCT_N_VECTOR_STORE_NODES` | [Vector Store](configuration_options/vector-store.md) |
| [`nemesis_add_node_cnt`](configuration_options/nemesis-chaos-testing.md#nemesis_add_node_cnt) | `SCT_NEMESIS_ADD_NODE_CNT` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_class_name`](configuration_options/nemesis-chaos-testing.md#nemesis_class_name) | `SCT_NEMESIS_CLASS_NAME` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_double_load_during_grow_shrink_duration`](configuration_options/nemesis-chaos-testing.md#nemesis_double_load_during_grow_shrink_duration) | `SCT_NEMESIS_DOUBLE_LOAD_DURING_GROW_SHRINK_DURATION` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_during_prepare`](configuration_options/nemesis-chaos-testing.md#nemesis_during_prepare) | `SCT_NEMESIS_DURING_PREPARE` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_filter_seeds`](configuration_options/nemesis-chaos-testing.md#nemesis_filter_seeds) | `SCT_NEMESIS_FILTER_SEEDS` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_grow_shrink_instance_type`](configuration_options/nemesis-chaos-testing.md#nemesis_grow_shrink_instance_type) | `SCT_NEMESIS_GROW_SHRINK_INSTANCE_TYPE` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_interval`](configuration_options/nemesis-chaos-testing.md#nemesis_interval) | `SCT_NEMESIS_INTERVAL` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_multiply_factor`](configuration_options/nemesis-chaos-testing.md#nemesis_multiply_factor) | `SCT_NEMESIS_MULTIPLY_FACTOR` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_seed`](configuration_options/nemesis-chaos-testing.md#nemesis_seed) | `SCT_NEMESIS_SEED` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_selector`](configuration_options/nemesis-chaos-testing.md#nemesis_selector) | `SCT_NEMESIS_SELECTOR` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`nemesis_sequence_sleep_between_ops`](configuration_options/nemesis-chaos-testing.md#nemesis_sequence_sleep_between_ops) | `SCT_NEMESIS_SEQUENCE_SLEEP_BETWEEN_OPS` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`new_scylla_repo`](configuration_options/upgrade-tests.md#new_scylla_repo) | `SCT_NEW_SCYLLA_REPO` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`new_version`](configuration_options/upgrade-tests.md#new_version) | `SCT_NEW_VERSION` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`nonroot_offline_install`](configuration_options/scylla-installation-and-configuration.md#nonroot_offline_install) | `SCT_NONROOT_OFFLINE_INSTALL` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`num_loaders_step`](configuration_options/performance-regression-tests.md#num_loaders_step) | `SCT_NUM_LOADERS_STEP` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`num_nodes_to_rollback`](configuration_options/upgrade-tests.md#num_nodes_to_rollback) | `SCT_NUM_NODES_TO_ROLLBACK` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`num_threads_step`](configuration_options/performance-regression-tests.md#num_threads_step) | `SCT_NUM_THREADS_STEP` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`nvme_self_test_type`](configuration_options/logs-diagnostics-and-teardown.md#nvme_self_test_type) | `SCT_NVME_SELF_TEST_TYPE` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`oci_image_db`](configuration_options/oci-backend.md#oci_image_db) | `SCT_OCI_IMAGE_DB` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_image_db_oracle`](configuration_options/oci-backend.md#oci_image_db_oracle) | `SCT_OCI_IMAGE_DB_ORACLE` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_image_loader`](configuration_options/oci-backend.md#oci_image_loader) | `SCT_OCI_IMAGE_LOADER` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_image_monitor`](configuration_options/oci-backend.md#oci_image_monitor) | `SCT_OCI_IMAGE_MONITOR` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_image_username`](configuration_options/oci-backend.md#oci_image_username) | `SCT_OCI_IMAGE_USERNAME` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_instance_type_db`](configuration_options/oci-backend.md#oci_instance_type_db) | `SCT_OCI_INSTANCE_TYPE_DB` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_instance_type_db_oracle`](configuration_options/oci-backend.md#oci_instance_type_db_oracle) | `SCT_OCI_INSTANCE_TYPE_DB_ORACLE` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_instance_type_loader`](configuration_options/oci-backend.md#oci_instance_type_loader) | `SCT_OCI_INSTANCE_TYPE_LOADER` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_instance_type_monitor`](configuration_options/oci-backend.md#oci_instance_type_monitor) | `SCT_OCI_INSTANCE_TYPE_MONITOR` | [OCI backend](configuration_options/oci-backend.md) |
| [`oci_region_name`](configuration_options/oci-backend.md#oci_region_name) | `SCT_OCI_REGION_NAME` | [OCI backend](configuration_options/oci-backend.md) |
| [`oracle_scylla_version`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#oracle_scylla_version) | `SCT_ORACLE_SCYLLA_VERSION` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`oracle_user_data_format_version`](configuration_options/auxiliary-db-cluster-oracle-cassandra.md#oracle_user_data_format_version) | `SCT_ORACLE_USER_DATA_FORMAT_VERSION` | [Auxiliary DB cluster (oracle / Cassandra)](configuration_options/auxiliary-db-cluster-oracle-cassandra.md) |
| [`parallel_node_operations`](configuration_options/general-and-provisioning.md#parallel_node_operations) | `SCT_PARALLEL_NODE_OPERATIONS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`peer_verification`](configuration_options/scylla-installation-and-configuration.md#peer_verification) | `SCT_PEER_VERIFICATION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`perf_gradual_step_duration`](configuration_options/performance-regression-tests.md#perf_gradual_step_duration) | `SCT_PERF_GRADUAL_STEP_DURATION` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`perf_gradual_threads`](configuration_options/performance-regression-tests.md#perf_gradual_threads) | `SCT_PERF_GRADUAL_THREADS` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`perf_gradual_throttle_steps`](configuration_options/performance-regression-tests.md#perf_gradual_throttle_steps) | `SCT_PERF_GRADUAL_THROTTLE_STEPS` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`perf_gradual_write_preload_data`](configuration_options/performance-regression-tests.md#perf_gradual_write_preload_data) | `SCT_PERF_GRADUAL_WRITE_PRELOAD_DATA` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`perf_simple_query_extra_command`](configuration_options/performance-regression-tests.md#perf_simple_query_extra_command) | `SCT_PERF_SIMPLE_QUERY_EXTRA_COMMAND` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`perf_stress_keyspace`](configuration_options/performance-regression-tests.md#perf_stress_keyspace) | `SCT_PERF_STRESS_KEYSPACE` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`perf_stress_table`](configuration_options/performance-regression-tests.md#perf_stress_table) | `SCT_PERF_STRESS_TABLE` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`post_behavior_db_nodes`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_db_nodes) | `SCT_POST_BEHAVIOR_DB_NODES` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_behavior_dedicated_host`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_dedicated_host) | `SCT_POST_BEHAVIOR_DEDICATED_HOST` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_behavior_emr_cluster`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_emr_cluster) | `SCT_POST_BEHAVIOR_EMR_CLUSTER` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_behavior_k8s_cluster`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_k8s_cluster) | `SCT_POST_BEHAVIOR_K8S_CLUSTER` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_behavior_loader_nodes`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_loader_nodes) | `SCT_POST_BEHAVIOR_LOADER_NODES` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_behavior_monitor_nodes`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_monitor_nodes) | `SCT_POST_BEHAVIOR_MONITOR_NODES` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_behavior_vector_store_nodes`](configuration_options/logs-diagnostics-and-teardown.md#post_behavior_vector_store_nodes) | `SCT_POST_BEHAVIOR_VECTOR_STORE_NODES` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`post_prepare_cql_cmds`](configuration_options/longevity-tests.md#post_prepare_cql_cmds) | `SCT_POST_PREPARE_CQL_CMDS` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`pre_create_keyspace`](configuration_options/longevity-tests.md#pre_create_keyspace) | `SCT_PRE_CREATE_KEYSPACE` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`pre_create_schema`](configuration_options/longevity-tests.md#pre_create_schema) | `SCT_PRE_CREATE_SCHEMA` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`pre_filter_unavailable_availability_zones`](configuration_options/general-and-provisioning.md#pre_filter_unavailable_availability_zones) | `SCT_PRE_FILTER_UNAVAILABLE_AVAILABILITY_ZONES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`pre_flight_capacity_probe`](configuration_options/general-and-provisioning.md#pre_flight_capacity_probe) | `SCT_PRE_FLIGHT_CAPACITY_PROBE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`prepare_cs_user_profiles`](configuration_options/stress-commands-and-load-generation.md#prepare_cs_user_profiles) | `SCT_PREPARE_CS_USER_PROFILES` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_saslauthd`](configuration_options/scylla-installation-and-configuration.md#prepare_saslauthd) | `SCT_PREPARE_SASLAUTHD` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`prepare_stress_cmd`](configuration_options/stress-commands-and-load-generation.md#prepare_stress_cmd) | `SCT_PREPARE_STRESS_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_stress_duration`](configuration_options/stress-commands-and-load-generation.md#prepare_stress_duration) | `SCT_PREPARE_STRESS_DURATION` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_verify_cmd`](configuration_options/stress-commands-and-load-generation.md#prepare_verify_cmd) | `SCT_PREPARE_VERIFY_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_wait_no_compactions_timeout`](configuration_options/stress-commands-and-load-generation.md#prepare_wait_no_compactions_timeout) | `SCT_PREPARE_WAIT_NO_COMPACTIONS_TIMEOUT` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_wait_no_compactions_trigger_major`](configuration_options/stress-commands-and-load-generation.md#prepare_wait_no_compactions_trigger_major) | `SCT_PREPARE_WAIT_NO_COMPACTIONS_TRIGGER_MAJOR` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_write_cmd`](configuration_options/stress-commands-and-load-generation.md#prepare_write_cmd) | `SCT_PREPARE_WRITE_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`prepare_write_stress`](configuration_options/stress-commands-and-load-generation.md#prepare_write_stress) | `SCT_PREPARE_WRITE_STRESS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`print_kernel_callstack`](configuration_options/monitoring-events-and-reporting.md#print_kernel_callstack) | `SCT_PRINT_KERNEL_CALLSTACK` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`rack_aware_loader`](configuration_options/stress-commands-and-load-generation.md#rack_aware_loader) | `SCT_RACK_AWARE_LOADER` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`raid_level`](configuration_options/general-and-provisioning.md#raid_level) | `SCT_RAID_LEVEL` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`region_aware_loader`](configuration_options/stress-commands-and-load-generation.md#region_aware_loader) | `SCT_REGION_AWARE_LOADER` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`region_name`](configuration_options/general-and-provisioning.md#region_name) | `SCT_REGION_NAME` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`reuse_cluster`](configuration_options/general-and-provisioning.md#reuse_cluster) | `SCT_REUSE_CLUSTER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`root_disk_size_db`](configuration_options/general-and-provisioning.md#root_disk_size_db) | `SCT_ROOT_DISK_SIZE_DB` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`root_disk_size_loader`](configuration_options/general-and-provisioning.md#root_disk_size_loader) | `SCT_ROOT_DISK_SIZE_LOADER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`root_disk_size_monitor`](configuration_options/general-and-provisioning.md#root_disk_size_monitor) | `SCT_ROOT_DISK_SIZE_MONITOR` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`root_disk_size_runner`](configuration_options/general-and-provisioning.md#root_disk_size_runner) | `SCT_ROOT_DISK_SIZE_RUNNER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`round_robin`](configuration_options/stress-commands-and-load-generation.md#round_robin) | `SCT_ROUND_ROBIN` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`run_commit_log_check_thread`](configuration_options/longevity-tests.md#run_commit_log_check_thread) | `SCT_RUN_COMMIT_LOG_CHECK_THREAD` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`run_db_node_benchmarks`](configuration_options/performance-regression-tests.md#run_db_node_benchmarks) | `SCT_RUN_DB_NODE_BENCHMARKS` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`run_fullscan`](configuration_options/longevity-tests.md#run_fullscan) | `SCT_RUN_FULLSCAN` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`run_gemini_in_rolling_upgrade`](configuration_options/upgrade-tests.md#run_gemini_in_rolling_upgrade) | `SCT_RUN_GEMINI_IN_ROLLING_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`run_scylla_doctor`](configuration_options/scylla-doctor.md#run_scylla_doctor) | `SCT_RUN_SCYLLA_DOCTOR` | [Scylla Doctor](configuration_options/scylla-doctor.md) |
| [`run_scylla_doctor_only`](configuration_options/scylla-doctor.md#run_scylla_doctor_only) | `SCT_RUN_SCYLLA_DOCTOR_ONLY` | [Scylla Doctor](configuration_options/scylla-doctor.md) |
| [`run_tombstone_gc_verification`](configuration_options/longevity-tests.md#run_tombstone_gc_verification) | `SCT_RUN_TOMBSTONE_GC_VERIFICATION` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`s3_baremetal_config`](configuration_options/baremetal-backend.md#s3_baremetal_config) | `SCT_S3_BAREMETAL_CONFIG` | [Baremetal backend](configuration_options/baremetal-backend.md) |
| [`sct_aws_account_id`](configuration_options/aws-backend.md#sct_aws_account_id) | `SCT_SCT_AWS_ACCOUNT_ID` | [AWS backend](configuration_options/aws-backend.md) |
| [`sct_ngrok_name`](configuration_options/monitoring-events-and-reporting.md#sct_ngrok_name) | `SCT_SCT_NGROK_NAME` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`sct_public_ip`](configuration_options/general-and-provisioning.md#sct_public_ip) | `SCT_SCT_PUBLIC_IP` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`scylla_apt_keys`](configuration_options/scylla-installation-and-configuration.md#scylla_apt_keys) | `SCT_SCYLLA_APT_KEYS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_d_overrides_files`](configuration_options/scylla-installation-and-configuration.md#scylla_d_overrides_files) | `SCT_SCYLLA_D_OVERRIDES_FILES` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_doctor_edition`](configuration_options/scylla-doctor.md#scylla_doctor_edition) | `SCT_SCYLLA_DOCTOR_EDITION` | [Scylla Doctor](configuration_options/scylla-doctor.md) |
| [`scylla_doctor_full_tarball_url`](configuration_options/scylla-doctor.md#scylla_doctor_full_tarball_url) | `SCT_SCYLLA_DOCTOR_FULL_TARBALL_URL` | [Scylla Doctor](configuration_options/scylla-doctor.md) |
| [`scylla_doctor_version`](configuration_options/scylla-doctor.md#scylla_doctor_version) | `SCT_SCYLLA_DOCTOR_VERSION` | [Scylla Doctor](configuration_options/scylla-doctor.md) |
| [`scylla_encryption_options`](configuration_options/scylla-installation-and-configuration.md#scylla_encryption_options) | `SCT_SCYLLA_ENCRYPTION_OPTIONS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_linux_distro`](configuration_options/scylla-installation-and-configuration.md#scylla_linux_distro) | `SCT_SCYLLA_LINUX_DISTRO` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_mgmt_address`](configuration_options/scylla-manager.md#scylla_mgmt_address) | `SCT_SCYLLA_MGMT_ADDRESS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`scylla_mgmt_agent_address`](configuration_options/scylla-manager.md#scylla_mgmt_agent_address) | `SCT_SCYLLA_MGMT_AGENT_ADDRESS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`scylla_mgmt_agent_version`](configuration_options/scylla-manager.md#scylla_mgmt_agent_version) | `SCT_SCYLLA_MGMT_AGENT_VERSION` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`scylla_mgmt_pkg`](configuration_options/scylla-manager.md#scylla_mgmt_pkg) | `SCT_SCYLLA_MGMT_PKG` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`scylla_mgmt_upgrade_to_repo`](configuration_options/scylla-manager.md#scylla_mgmt_upgrade_to_repo) | `SCT_SCYLLA_MGMT_UPGRADE_TO_REPO` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`scylla_network_config`](configuration_options/scylla-installation-and-configuration.md#scylla_network_config) | `SCT_SCYLLA_NETWORK_CONFIG` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_repo`](configuration_options/scylla-installation-and-configuration.md#scylla_repo) | `SCT_SCYLLA_REPO` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_repo_m`](configuration_options/scylla-manager.md#scylla_repo_m) | `SCT_SCYLLA_REPO_M` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`scylla_rsyslog_setup`](configuration_options/monitoring-events-and-reporting.md#scylla_rsyslog_setup) | `SCT_SCYLLA_RSYSLOG_SETUP` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`scylla_setup_no_raid`](configuration_options/scylla-installation-and-configuration.md#scylla_setup_no_raid) | `SCT_SCYLLA_SETUP_NO_RAID` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`scylla_version`](configuration_options/scylla-installation-and-configuration.md#scylla_version) | `SCT_SCYLLA_VERSION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`search_test_config`](configuration_options/performance-regression-tests.md#search_test_config) | `SCT_SEARCH_TEST_CONFIG` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`seeds_num`](configuration_options/general-and-provisioning.md#seeds_num) | `SCT_SEEDS_NUM` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`seeds_selector`](configuration_options/general-and-provisioning.md#seeds_selector) | `SCT_SEEDS_SELECTOR` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`server_encrypt`](configuration_options/scylla-installation-and-configuration.md#server_encrypt) | `SCT_SERVER_ENCRYPT` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`server_encrypt_mtls`](configuration_options/scylla-installation-and-configuration.md#server_encrypt_mtls) | `SCT_SERVER_ENCRYPT_MTLS` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`service_level_shares`](configuration_options/scylla-installation-and-configuration.md#service_level_shares) | `SCT_SERVICE_LEVEL_SHARES` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`simulated_racks`](configuration_options/general-and-provisioning.md#simulated_racks) | `SCT_SIMULATED_RACKS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`simulated_regions`](configuration_options/general-and-provisioning.md#simulated_regions) | `SCT_SIMULATED_REGIONS` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`sizing_db`](configuration_options/general-and-provisioning.md#sizing_db) | `SCT_SIZING_DB` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`sizing_db_oracle`](configuration_options/general-and-provisioning.md#sizing_db_oracle) | `SCT_SIZING_DB_ORACLE` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`sizing_loader`](configuration_options/general-and-provisioning.md#sizing_loader) | `SCT_SIZING_LOADER` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`sizing_monitor`](configuration_options/general-and-provisioning.md#sizing_monitor) | `SCT_SIZING_MONITOR` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`skip_test_stages`](configuration_options/general-and-provisioning.md#skip_test_stages) | `SCT_SKIP_TEST_STAGES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`sla`](configuration_options/nemesis-chaos-testing.md#sla) | `SCT_SLA` | [Nemesis (chaos testing)](configuration_options/nemesis-chaos-testing.md) |
| [`space_node_threshold`](configuration_options/longevity-tests.md#space_node_threshold) | `SCT_SPACE_NODE_THRESHOLD` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`spot_max_test_duration`](configuration_options/general-and-provisioning.md#spot_max_test_duration) | `SCT_SPOT_MAX_TEST_DURATION` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`spot_placement_score_min`](configuration_options/aws-backend.md#spot_placement_score_min) | `SCT_SPOT_PLACEMENT_SCORE_MIN` | [AWS backend](configuration_options/aws-backend.md) |
| [`spot_score_overrides_configured_az`](configuration_options/general-and-provisioning.md#spot_score_overrides_configured_az) | `SCT_SPOT_SCORE_OVERRIDES_CONFIGURED_AZ` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`spot_score_region_relocation_margin`](configuration_options/aws-backend.md#spot_score_region_relocation_margin) | `SCT_SPOT_SCORE_REGION_RELOCATION_MARGIN` | [AWS backend](configuration_options/aws-backend.md) |
| [`spot_termination_retry`](configuration_options/general-and-provisioning.md#spot_termination_retry) | `SCT_SPOT_TERMINATION_RETRY` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`ssh_transport`](configuration_options/general-and-provisioning.md#ssh_transport) | `SCT_SSH_TRANSPORT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`sstable_file`](configuration_options/refresh-sstable-loading-tests.md#sstable_file) | `SCT_SSTABLE_FILE` | [Refresh (sstable loading) tests](configuration_options/refresh-sstable-loading-tests.md) |
| [`sstable_md5`](configuration_options/refresh-sstable-loading-tests.md#sstable_md5) | `SCT_SSTABLE_MD5` | [Refresh (sstable loading) tests](configuration_options/refresh-sstable-loading-tests.md) |
| [`sstable_size`](configuration_options/longevity-tests.md#sstable_size) | `SCT_SSTABLE_SIZE` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`sstable_url`](configuration_options/refresh-sstable-loading-tests.md#sstable_url) | `SCT_SSTABLE_URL` | [Refresh (sstable loading) tests](configuration_options/refresh-sstable-loading-tests.md) |
| [`stop_on_hw_perf_failure`](configuration_options/performance-regression-tests.md#stop_on_hw_perf_failure) | `SCT_STOP_ON_HW_PERF_FAILURE` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`stop_test_on_stress_failure`](configuration_options/stress-commands-and-load-generation.md#stop_test_on_stress_failure) | `SCT_STOP_TEST_ON_STRESS_FAILURE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`store_cdclog_reader_stats_in_es`](configuration_options/stress-commands-and-load-generation.md#store_cdclog_reader_stats_in_es) | `SCT_STORE_CDCLOG_READER_STATS_IN_ES` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_after_cluster_upgrade`](configuration_options/upgrade-tests.md#stress_after_cluster_upgrade) | `SCT_STRESS_AFTER_CLUSTER_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`stress_before_migration`](configuration_options/stress-commands-and-load-generation.md#stress_before_migration) | `SCT_STRESS_BEFORE_MIGRATION` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_before_upgrade`](configuration_options/upgrade-tests.md#stress_before_upgrade) | `SCT_STRESS_BEFORE_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`stress_cdc_log_reader_batching_enable`](configuration_options/stress-commands-and-load-generation.md#stress_cdc_log_reader_batching_enable) | `SCT_STRESS_CDC_LOG_READER_BATCHING_ENABLE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cdclog_reader_cmd`](configuration_options/stress-commands-and-load-generation.md#stress_cdclog_reader_cmd) | `SCT_STRESS_CDCLOG_READER_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd`](configuration_options/stress-commands-and-load-generation.md#stress_cmd) | `SCT_STRESS_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_1`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_1) | `SCT_STRESS_CMD_1` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_cache_warmup`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_cache_warmup) | `SCT_STRESS_CMD_CACHE_WARMUP` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_complex_prepare`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_complex_prepare) | `SCT_STRESS_CMD_COMPLEX_PREPARE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_complex_verify_delete`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_complex_verify_delete) | `SCT_STRESS_CMD_COMPLEX_VERIFY_DELETE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_complex_verify_more`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_complex_verify_more) | `SCT_STRESS_CMD_COMPLEX_VERIFY_MORE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_complex_verify_read`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_complex_verify_read) | `SCT_STRESS_CMD_COMPLEX_VERIFY_READ` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_d`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_d) | `SCT_STRESS_CMD_LWT_D` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_dc`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_dc) | `SCT_STRESS_CMD_LWT_DC` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_de`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_de) | `SCT_STRESS_CMD_LWT_DE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_i`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_i) | `SCT_STRESS_CMD_LWT_I` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_ine`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_ine) | `SCT_STRESS_CMD_LWT_INE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_mixed`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_mixed) | `SCT_STRESS_CMD_LWT_MIXED` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_mixed_baseline`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_mixed_baseline) | `SCT_STRESS_CMD_LWT_MIXED_BASELINE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_u`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_u) | `SCT_STRESS_CMD_LWT_U` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_uc`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_uc) | `SCT_STRESS_CMD_LWT_UC` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_lwt_ue`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_lwt_ue) | `SCT_STRESS_CMD_LWT_UE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_m`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_m) | `SCT_STRESS_CMD_M` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_mv`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_mv) | `SCT_STRESS_CMD_MV` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_no_mv`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_no_mv) | `SCT_STRESS_CMD_NO_MV` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_no_mv_profile`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_no_mv_profile) | `SCT_STRESS_CMD_NO_MV_PROFILE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_r`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_r) | `SCT_STRESS_CMD_R` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_read_10m`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_read_10m) | `SCT_STRESS_CMD_READ_10M` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_read_60m`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_read_60m) | `SCT_STRESS_CMD_READ_60M` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_read_cl_quorum`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_read_cl_quorum) | `SCT_STRESS_CMD_READ_CL_QUORUM` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_read_disk`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_read_disk) | `SCT_STRESS_CMD_READ_DISK` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_cmd_w`](configuration_options/stress-commands-and-load-generation.md#stress_cmd_w) | `SCT_STRESS_CMD_W` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_duration`](configuration_options/stress-commands-and-load-generation.md#stress_duration) | `SCT_STRESS_DURATION` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_during_entire_upgrade`](configuration_options/upgrade-tests.md#stress_during_entire_upgrade) | `SCT_STRESS_DURING_ENTIRE_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`stress_image`](configuration_options/stress-commands-and-load-generation.md#stress_image) | `SCT_STRESS_IMAGE` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_multiplier`](configuration_options/stress-commands-and-load-generation.md#stress_multiplier) | `SCT_STRESS_MULTIPLIER` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_multiplier_m`](configuration_options/stress-commands-and-load-generation.md#stress_multiplier_m) | `SCT_STRESS_MULTIPLIER_M` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_multiplier_r`](configuration_options/stress-commands-and-load-generation.md#stress_multiplier_r) | `SCT_STRESS_MULTIPLIER_R` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_multiplier_w`](configuration_options/stress-commands-and-load-generation.md#stress_multiplier_w) | `SCT_STRESS_MULTIPLIER_W` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_process_step`](configuration_options/performance-regression-tests.md#stress_process_step) | `SCT_STRESS_PROCESS_STEP` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`stress_read_cmd`](configuration_options/stress-commands-and-load-generation.md#stress_read_cmd) | `SCT_STRESS_READ_CMD` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_step_duration`](configuration_options/performance-regression-tests.md#stress_step_duration) | `SCT_STRESS_STEP_DURATION` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`stress_template_context`](configuration_options/stress-commands-and-load-generation.md#stress_template_context) | `SCT_STRESS_TEMPLATE_CONTEXT` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`stress_threads_start_num`](configuration_options/performance-regression-tests.md#stress_threads_start_num) | `SCT_STRESS_THREADS_START_NUM` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`target_manager_version`](configuration_options/scylla-manager.md#target_manager_version) | `SCT_TARGET_MANAGER_VERSION` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`target_scylla_mgmt_agent_address`](configuration_options/scylla-manager.md#target_scylla_mgmt_agent_address) | `SCT_TARGET_SCYLLA_MGMT_AGENT_ADDRESS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`target_scylla_mgmt_server_address`](configuration_options/scylla-manager.md#target_scylla_mgmt_server_address) | `SCT_TARGET_SCYLLA_MGMT_SERVER_ADDRESS` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`target_upgrade_version`](configuration_options/upgrade-tests.md#target_upgrade_version) | `SCT_TARGET_UPGRADE_VERSION` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`teardown_validators`](configuration_options/logs-diagnostics-and-teardown.md#teardown_validators) | `SCT_TEARDOWN_VALIDATORS` | [Logs, diagnostics and teardown](configuration_options/logs-diagnostics-and-teardown.md) |
| [`test_duration`](configuration_options/general-and-provisioning.md#test_duration) | `SCT_TEST_DURATION` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`test_id`](configuration_options/general-and-provisioning.md#test_id) | `SCT_TEST_ID` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`test_metadata`](configuration_options/general-and-provisioning.md#test_metadata) | `SCT_TEST_METADATA` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`test_method`](configuration_options/general-and-provisioning.md#test_method) | `SCT_TEST_METHOD` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`topology_barrier_stall_events`](configuration_options/monitoring-events-and-reporting.md#topology_barrier_stall_events) | `SCT_TOPOLOGY_BARRIER_STALL_EVENTS` | [Monitoring, events and reporting](configuration_options/monitoring-events-and-reporting.md) |
| [`unified_package`](configuration_options/scylla-installation-and-configuration.md#unified_package) | `SCT_UNIFIED_PACKAGE` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`update_db_packages`](configuration_options/scylla-installation-and-configuration.md#update_db_packages) | `SCT_UPDATE_DB_PACKAGES` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`upgrade_node_packages`](configuration_options/upgrade-tests.md#upgrade_node_packages) | `SCT_UPGRADE_NODE_PACKAGES` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`upgrade_node_system`](configuration_options/upgrade-tests.md#upgrade_node_system) | `SCT_UPGRADE_NODE_SYSTEM` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`upgrade_sstables`](configuration_options/upgrade-tests.md#upgrade_sstables) | `SCT_UPGRADE_SSTABLES` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`use_capacity_reservation`](configuration_options/aws-backend.md#use_capacity_reservation) | `SCT_USE_CAPACITY_RESERVATION` | [AWS backend](configuration_options/aws-backend.md) |
| [`use_cloud_manager`](configuration_options/scylla-manager.md#use_cloud_manager) | `SCT_USE_CLOUD_MANAGER` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`use_dedicated_host`](configuration_options/aws-backend.md#use_dedicated_host) | `SCT_USE_DEDICATED_HOST` | [AWS backend](configuration_options/aws-backend.md) |
| [`use_dns_names`](configuration_options/general-and-provisioning.md#use_dns_names) | `SCT_USE_DNS_NAMES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`use_hdrhistogram`](configuration_options/performance-regression-tests.md#use_hdrhistogram) | `SCT_USE_HDRHISTOGRAM` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`use_ldap`](configuration_options/scylla-installation-and-configuration.md#use_ldap) | `SCT_USE_LDAP` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`use_ldap_authentication`](configuration_options/scylla-installation-and-configuration.md#use_ldap_authentication) | `SCT_USE_LDAP_AUTHENTICATION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`use_ldap_authorization`](configuration_options/scylla-installation-and-configuration.md#use_ldap_authorization) | `SCT_USE_LDAP_AUTHORIZATION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`use_legacy_cluster_init`](configuration_options/general-and-provisioning.md#use_legacy_cluster_init) | `SCT_USE_LEGACY_CLUSTER_INIT` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`use_mgmt`](configuration_options/scylla-manager.md#use_mgmt) | `SCT_USE_MGMT` | [Scylla Manager](configuration_options/scylla-manager.md) |
| [`use_placement_group`](configuration_options/aws-backend.md#use_placement_group) | `SCT_USE_PLACEMENT_GROUP` | [AWS backend](configuration_options/aws-backend.md) |
| [`use_preinstalled_scylla`](configuration_options/scylla-installation-and-configuration.md#use_preinstalled_scylla) | `SCT_USE_PREINSTALLED_SCYLLA` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`use_prepared_loaders`](configuration_options/stress-commands-and-load-generation.md#use_prepared_loaders) | `SCT_USE_PREPARED_LOADERS` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`use_scylla_doctor_on_failure`](configuration_options/scylla-doctor.md#use_scylla_doctor_on_failure) | `SCT_USE_SCYLLA_DOCTOR_ON_FAILURE` | [Scylla Doctor](configuration_options/scylla-doctor.md) |
| [`use_spot_placement_scores`](configuration_options/general-and-provisioning.md#use_spot_placement_scores) | `SCT_USE_SPOT_PLACEMENT_SCORES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`use_zero_nodes`](configuration_options/general-and-provisioning.md#use_zero_nodes) | `SCT_USE_ZERO_NODES` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`user_credentials_path`](configuration_options/general-and-provisioning.md#user_credentials_path) | `SCT_USER_CREDENTIALS_PATH` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`user_data_format_version`](configuration_options/scylla-installation-and-configuration.md#user_data_format_version) | `SCT_USER_DATA_FORMAT_VERSION` | [Scylla installation and configuration](configuration_options/scylla-installation-and-configuration.md) |
| [`user_prefix`](configuration_options/general-and-provisioning.md#user_prefix) | `SCT_USER_PREFIX` | [General and provisioning](configuration_options/general-and-provisioning.md) |
| [`user_profile_table_count`](configuration_options/stress-commands-and-load-generation.md#user_profile_table_count) | `SCT_USER_PROFILE_TABLE_COUNT` | [Stress commands and load generation](configuration_options/stress-commands-and-load-generation.md) |
| [`validate_large_collections`](configuration_options/longevity-tests.md#validate_large_collections) | `SCT_VALIDATE_LARGE_COLLECTIONS` | [Longevity tests](configuration_options/longevity-tests.md) |
| [`validator_step_timeout_minutes`](configuration_options/spark-migrator-cassandra-to-scylla.md#validator_step_timeout_minutes) | `SCT_VALIDATOR_STEP_TIMEOUT_MINUTES` | [Spark migrator (Cassandra to Scylla)](configuration_options/spark-migrator-cassandra-to-scylla.md) |
| [`vector_store_docker_image`](configuration_options/vector-store.md#vector_store_docker_image) | `SCT_VECTOR_STORE_DOCKER_IMAGE` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_port`](configuration_options/vector-store.md#vector_store_port) | `SCT_VECTOR_STORE_PORT` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_scylla_password`](configuration_options/vector-store.md#vector_store_scylla_password) | `SCT_VECTOR_STORE_SCYLLA_PASSWORD` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_scylla_port`](configuration_options/vector-store.md#vector_store_scylla_port) | `SCT_VECTOR_STORE_SCYLLA_PORT` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_scylla_username`](configuration_options/vector-store.md#vector_store_scylla_username) | `SCT_VECTOR_STORE_SCYLLA_USERNAME` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_service_level_shares`](configuration_options/vector-store.md#vector_store_service_level_shares) | `SCT_VECTOR_STORE_SERVICE_LEVEL_SHARES` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_source_build_timeout`](configuration_options/vector-store.md#vector_store_source_build_timeout) | `SCT_VECTOR_STORE_SOURCE_BUILD_TIMEOUT` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_source_ref`](configuration_options/vector-store.md#vector_store_source_ref) | `SCT_VECTOR_STORE_SOURCE_REF` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_source_repo`](configuration_options/vector-store.md#vector_store_source_repo) | `SCT_VECTOR_STORE_SOURCE_REPO` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_threads`](configuration_options/vector-store.md#vector_store_threads) | `SCT_VECTOR_STORE_THREADS` | [Vector Store](configuration_options/vector-store.md) |
| [`vector_store_version`](configuration_options/vector-store.md#vector_store_version) | `SCT_VECTOR_STORE_VERSION` | [Vector Store](configuration_options/vector-store.md) |
| [`verify_stress_after_cluster_upgrade`](configuration_options/upgrade-tests.md#verify_stress_after_cluster_upgrade) | `SCT_VERIFY_STRESS_AFTER_CLUSTER_UPGRADE` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`verify_stress_after_migration`](configuration_options/upgrade-tests.md#verify_stress_after_migration) | `SCT_VERIFY_STRESS_AFTER_MIGRATION` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`workload_name`](configuration_options/performance-regression-tests.md#workload_name) | `SCT_WORKLOAD_NAME` | [Performance regression tests](configuration_options/performance-regression-tests.md) |
| [`write_stress_during_entire_test`](configuration_options/upgrade-tests.md#write_stress_during_entire_test) | `SCT_WRITE_STRESS_DURING_ENTIRE_TEST` | [Upgrade tests](configuration_options/upgrade-tests.md) |
| [`xcloud_availability_zones`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_availability_zones) | `SCT_XCLOUD_AVAILABILITY_ZONES` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`xcloud_credentials_path`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_credentials_path) | `SCT_XCLOUD_CREDENTIALS_PATH` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`xcloud_env`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_env) | `SCT_XCLOUD_ENV` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`xcloud_provider`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_provider) | `SCT_XCLOUD_PROVIDER` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`xcloud_replication_factor`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_replication_factor) | `SCT_XCLOUD_REPLICATION_FACTOR` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`xcloud_scaling_config`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_scaling_config) | `SCT_XCLOUD_SCALING_CONFIG` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`xcloud_vpc_peering`](configuration_options/scylla-cloud-xcloud-backend.md#xcloud_vpc_peering) | `SCT_XCLOUD_VPC_PEERING` | [Scylla Cloud (xcloud) backend](configuration_options/scylla-cloud-xcloud-backend.md) |
| [`zero_token_instance_type_db`](configuration_options/general-and-provisioning.md#zero_token_instance_type_db) | `SCT_ZERO_TOKEN_INSTANCE_TYPE_DB` | [General and provisioning](configuration_options/general-and-provisioning.md) |
