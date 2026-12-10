# General and provisioning

[← All configuration options](../configuration_options.md)

Cluster topology, region/AZ placement, instance provisioning, credentials and test-level
plumbing. Options here apply to every backend and every test type.

**87 options.**


<a id="adaptive_timeout_multipliers"></a>

## **adaptive_timeout_multipliers** / SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS

Optional dict of adaptive-timeout multipliers keyed by operation name (from Operations enum value[0], e.g. decommission, remove_node, new_node, repair, etc.). If the current operation key is absent, multiplier 1.0 is used.<br>YAML example:<br>[`adaptive_timeout_multipliers`](#adaptive_timeout_multipliers):<br>  decommission: 4<br>  new_node: 2<br>Environment variable examples:<br>SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS="{'decommission': 4, 'new_node': 2}"<br>Or dot-notation: SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS.decommission=4<br>Or double-underscore (bash-exportable): SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS__decommission=4

**default:** {}

**type:** sdcm.sct_config.AdaptiveTimeoutMultipliers


<a id="adaptive_timeout_store_metrics"></a>

## **adaptive_timeout_store_metrics** / SCT_ADAPTIVE_TIMEOUT_STORE_METRICS

Store adaptive timeout metrics in Argus. Disabled for performance tests only.

**default:** True

**type:** bool


<a id="add_node_cnt"></a>

## **add_node_cnt** / SCT_ADD_NODE_CNT

The number of nodes to add during the test.

**default:** 1

**type:** int


<a id="agent"></a>

## **agent** / SCT_AGENT

SCT agent section: a lightweight service installed on DB, loader and monitor nodes that<br>replaces SSH-based command execution with REST API calls.

**default:** the defaults of its options

**type:** section (6 options below)


<a id="agent.enabled"></a>

## **agent.enabled** / SCT_AGENT__ENABLED

Install the SCT agent on the nodes and run commands through its REST API instead of SSH

**default:** False

**type:** bool

```yaml
agent:
  enabled: False
```


<a id="agent.port"></a>

## **agent.port** / SCT_AGENT__PORT

Port of the agent's HTTP API

**default:** 16000

**type:** int

```yaml
agent:
  port: 16000
```


<a id="agent.binary_url"></a>

## **agent.binary_url** / SCT_AGENT__BINARY_URL

URL the nodes download the agent binary from

**default:** N/A

**type:** str (appendable)

```yaml
agent:
  binary_url: N/A
```


<a id="agent.max_concurrent_jobs"></a>

## **agent.max_concurrent_jobs** / SCT_AGENT__MAX_CONCURRENT_JOBS

Most jobs one agent runs at the same time

**default:** 10

**type:** int

```yaml
agent:
  max_concurrent_jobs: 10
```


<a id="agent.log_level"></a>

## **agent.log_level** / SCT_AGENT__LOG_LEVEL

Log level of the agent service, e.g. `info` or `debug`

**default:** info

**type:** str (appendable)

```yaml
agent:
  log_level: info
```


<a id="agent.tls"></a>

## **agent.tls** / SCT_AGENT__TLS

Serve the agent's API over TLS, with a certificate signed by the test CA

**default:** False

**type:** bool

```yaml
agent:
  tls: False
```


<a id="availability_zone"></a>

## **availability_zone** / SCT_AVAILABILITY_ZONE

Availability zone to use. Specify multiple (comma separated) to deploy resources to multi az (works on AWS).<br>"Same for multi-region scenario.

**default:** N/A

**type:** str (appendable)

**backend overrides:**
- `a`: aws, oci, aws-siren, k8s-local-kind-aws
- `c`: k8s-gke
- `a,b`: k8s-eks


<a id="billing_project"></a>

## **billing_project** / SCT_BILLING_PROJECT

Billing project for the test run. Used for cost tracking and reporting

**default:** N/A

**type:** str (appendable)


<a id="bisect_end_date"></a>

## **bisect_end_date** / SCT_BISECT_END_DATE

End date for bisecting test runs to find regressions

**default:** N/A

**type:** str (appendable)


<a id="bisect_start_date"></a>

## **bisect_start_date** / SCT_BISECT_START_DATE

Start date for bisecting test runs to find regressions

**default:** N/A

**type:** str (appendable)


<a id="cluster_backend"></a>

## **cluster_backend** / SCT_CLUSTER_BACKEND

backend that will be used, aws/gce/azure/oci/docker/xcloud

**default:** N/A

**type:** str


<a id="cluster_health_check"></a>

## **cluster_health_check** / SCT_CLUSTER_HEALTH_CHECK

Enable or disable starting cluster health checker for all nodes

**default:** True

**type:** bool


<a id="cluster_health_check_parallel_workers"></a>

## **cluster_health_check_parallel_workers** / SCT_CLUSTER_HEALTH_CHECK_PARALLEL_WORKERS

Number of parallel workers for health checks. Values above 10 are not recommended (diminishing returns, risk of API rate limiting). Default: 5.

**default:** 5

**type:** int


<a id="config_files"></a>

## **config_files** / SCT_CONFIG_FILES

a list of config files that would be used

**default:** N/A

**type:** str | list[str] → list[str]


<a id="data_volume_disk_iops"></a>

## **data_volume_disk_iops** / SCT_DATA_VOLUME_DISK_IOPS

Number of iops for ebs type io2|io3|gp3

**default:** 0

**type:** int

**backend overrides:**
- `10000`: aws, azure, aws-siren, k8s-local-kind-aws, k8s-eks


<a id="data_volume_disk_num"></a>

## **data_volume_disk_num** / SCT_DATA_VOLUME_DISK_NUM

Number of additional data volumes attached to instances<br>if [`data_volume_disk_num`](#data_volume_disk_num) > 0, then data volumes (ebs on aws) will be<br>used for scylla data directory

**default:** 0

**type:** int


<a id="data_volume_disk_size"></a>

## **data_volume_disk_size** / SCT_DATA_VOLUME_DISK_SIZE

Size of additional volume in GB

**default:** 0

**type:** int

**backend overrides:**
- `500`: aws, azure, oci, aws-siren, k8s-local-kind-aws, k8s-eks


<a id="data_volume_disk_throughput"></a>

## **data_volume_disk_throughput** / SCT_DATA_VOLUME_DISK_THROUGHPUT

Throughput in MiB/sec for ebs type gp3. Min is 125. Max is 1000.

**default:** N/A

**type:** int


<a id="data_volume_disk_type"></a>

## **data_volume_disk_type** / SCT_DATA_VOLUME_DISK_TYPE

Type of additional volumes. AWS: gp2|gp3|io2|io3. OCI: lower_cost|balanced|higher_performance|ultra

**default:** N/A

**type:** Literal['gp2', 'gp3', 'io2', 'io3', '', 'lower_cost', 'balanced', 'higher_performance', 'ultra']

**backend overrides:**
- `gp2`: aws, azure, aws-siren, k8s-local-kind-aws, k8s-eks
- `ultra`: oci


<a id="db_nodes_shards_selection"></a>

## **db_nodes_shards_selection** / SCT_DB_NODES_SHARDS_SELECTION

How to select number of shards of Scylla. Expected values: default/random.<br>Default value: 'default'.<br>In case of random option - Scylla will start with different (random) shards on every node of the cluster

**default:** default

**type:** Literal['default', 'random']


<a id="docker_min_free_space_gb_loader"></a>

## **docker_min_free_space_gb_loader** / SCT_DOCKER_MIN_FREE_SPACE_GB_LOADER

Free space, in GB, the Docker image store of a loader host needs before the run pulls the stress<br>tool images. Setup first removes images no container uses, then fails if the space is still short.<br>A host that is both loader and monitor needs the sum. 0 turns the check off.

**default:** 3

**type:** int


<a id="docker_min_free_space_gb_monitor"></a>

## **docker_min_free_space_gb_monitor** / SCT_DOCKER_MIN_FREE_SPACE_GB_MONITOR

Free space, in GB, the Docker image store of a monitor host needs before the run pulls the<br>monitoring stack images. Setup first removes images no container uses, then fails if the space is still short.<br>A host that is both loader and monitor needs the sum. 0 turns the check off.

**default:** 10

**type:** int


<a id="fallback_to_next_availability_zone"></a>

## **fallback_to_next_availability_zone** / SCT_FALLBACK_TO_NEXT_AVAILABILITY_ZONE

On capacity errors, automatically retry provisioning in the next available AZ in the same region. Backend-agnostic parameter; supersedes [`aws_fallback_to_next_availability_zone`](aws-backend.md#aws_fallback_to_next_availability_zone). On OCI, each node goes to any configured AD which has capacity, so use it with [`simulated_racks`](#simulated_racks).

**default:** False

**type:** bool

**backend overrides:**
- `True`: aws, gce, aws-siren, gce-siren, k8s-local-kind-aws, k8s-gke, k8s-eks


<a id="fallback_to_next_region"></a>

## **fallback_to_next_region** / SCT_FALLBACK_TO_NEXT_REGION

On capacity errors, after all AZs/zones in the configured region are exhausted, relocate to the next eligible region: a single-region cluster moves as a whole, while in a multi-region test only the exhausted datacenter is relocated (to a region no other datacenter occupies) and the cluster is retried. On AWS the target region should be VPC-peered with the runner region with infra-prepared and AMI available; on GCE the global VPC and global images make any supported region eligible. Only applies during initial setup. Supported backends: AWS, GCE.

**default:** False

**type:** bool

**backend overrides:**
- `True`: aws, gce, aws-siren, gce-siren, k8s-local-kind-aws, k8s-gke, k8s-eks


<a id="force_run_iotune"></a>

## **force_run_iotune** / SCT_FORCE_RUN_IOTUNE

Force running iotune on the DB nodes, regardless if image has predefined values

**default:** N/A

**type:** bool


<a id="instance_provision"></a>

## **instance_provision** / SCT_INSTANCE_PROVISION

[`instance_provision`](#instance_provision): spot|on_demand|spot_fleet|auto. 'auto' defers the choice to [`spot_max_test_duration`](#spot_max_test_duration): spot at or below the threshold, on_demand above it. Because every Jenkins pipeline gives the `provision_type` job parameter a concrete default, 'auto' is the opt-in a job needs for duration-based selection to apply at all. Resolved to a concrete value at config load, so nothing downstream ever sees 'auto'. AWS 'spot_fleet' launches through EC2 Fleet in all-or-nothing batches of 10, spot or nothing - never on-demand; with [`simulated_racks`](#simulated_racks), the DB nodes an AZ has no spot capacity for spill into the region's other AZs.

**default:** spot

**type:** Literal['spot', 'on_demand', 'spot_fleet', 'spot_low_price', 'auto']

**backend overrides:**
- `on_demand`: oci, k8s-gke, k8s-eks


<a id="instance_provision_fallback_on_demand"></a>

## **instance_provision_fallback_on_demand** / SCT_INSTANCE_PROVISION_FALLBACK_ON_DEMAND

Create the instance on_demand when the requested [`instance_provision`](#instance_provision) type could not be obtained, rather than failing the run. Expected values: true|false (default - false). Opt-in per test case (artifact tests set it), since it turns a spot shortage into an on-demand purchase at several times the cost.

**default:** False

**type:** bool


<a id="instance_provision_loader"></a>

## **instance_provision_loader** / SCT_INSTANCE_PROVISION_LOADER

[`instance_provision`](#instance_provision) for the loader nodes: spot|on_demand|spot_fleet. Unset - the default - follows [`instance_provision`](#instance_provision). A loader reclaimed mid-test stops the stress, so long runs on spot DB nodes can keep the loaders on_demand. Supported backends: AWS.

**default:** N/A

**type:** Literal['spot', 'on_demand', 'spot_fleet']


<a id="instance_provision_monitor"></a>

## **instance_provision_monitor** / SCT_INSTANCE_PROVISION_MONITOR

[`instance_provision`](#instance_provision) for the monitor nodes: spot|on_demand|spot_fleet. Unset - the default - follows [`instance_provision`](#instance_provision). A monitor reclaimed mid-test ends the run and loses its metrics, so long runs on spot DB nodes can keep the monitor on_demand. Supported backends: AWS.

**default:** N/A

**type:** Literal['spot', 'on_demand', 'spot_fleet']


<a id="instance_type_db"></a>

## **instance_type_db** / SCT_INSTANCE_TYPE_DB

AWS image type of the db node

**default:** N/A

**type:** str (appendable)

**backend overrides:**
- `i4i.4xlarge`: k8s-eks


<a id="instance_type_db_oracle"></a>

## **instance_type_db_oracle** / SCT_INSTANCE_TYPE_DB_ORACLE

AWS image type of the oracle node

**default:** N/A

**type:** str (appendable)


<a id="instance_type_db_target"></a>

## **instance_type_db_target** / SCT_INSTANCE_TYPE_DB_TARGET

Target AWS instance type for platform migration (e.g., i8g.2xlarge for ARM)

**default:** N/A

**type:** str (appendable)


<a id="instance_type_loader"></a>

## **instance_type_loader** / SCT_INSTANCE_TYPE_LOADER

AWS image type of the loader node

**default:** N/A

**type:** str (appendable)


<a id="instance_type_monitor"></a>

## **instance_type_monitor** / SCT_INSTANCE_TYPE_MONITOR

AWS image type of the monitor node

**default:** N/A

**type:** str (appendable)


<a id="instance_type_runner"></a>

## **instance_type_runner** / SCT_INSTANCE_TYPE_RUNNER

instance type of the sct-runner node

**default:** N/A

**type:** str (appendable)

**backend overrides:**
- `c6i.2xlarge`: k8s-local-kind-aws
- `e2-standard-8`: k8s-local-kind-gce


<a id="instance_type_vector_store"></a>

## **instance_type_vector_store** / SCT_INSTANCE_TYPE_VECTOR_STORE

AWS/GCP cloud provider instance type for Vector Store nodes

**default:** N/A

**type:** str (appendable)

**backend overrides:**
- `t4g.medium`: aws, aws-siren, k8s-local-kind-aws, k8s-eks
- `e2-medium`: gce, gce-siren, k8s-gke


<a id="intra_node_comm_public"></a>

## **intra_node_comm_public** / SCT_INTRA_NODE_COMM_PUBLIC

If True, all communication between nodes are via public addresses

**default:** N/A

**type:** bool


<a id="ip_ssh_connections"></a>

## **ip_ssh_connections** / SCT_IP_SSH_CONNECTIONS

Type of IP used to connect to machine instances.<br>This depends on whether you are running your tests from a machine inside<br>your cloud provider, where it makes sense to use 'private', or outside (use 'public')<br><br>Default: Use public IPs to connect to instances (public)<br>Use private IPs to connect to instances (private)<br>Use IPv6 IPs to connect to instances (ipv6)

**default:** private

**type:** Literal['public', 'private', 'ipv6']


<a id="keystore_backend"></a>

## **keystore_backend** / SCT_KEYSTORE_BACKEND

Credential storage backend for KeyStore: 'secretsmanager' (default) or 's3' (legacy)

**default:** secretsmanager

**type:** Literal['s3', 'secretsmanager']


<a id="keystore_sm_prefix"></a>

## **keystore_sm_prefix** / SCT_KEYSTORE_SM_PREFIX

AWS Secrets Manager secret name prefix when [`keystore_backend`](#keystore_backend)=secretsmanager (default: 'sct/')

**default:** sct/

**type:** str (appendable)


<a id="keystore_sm_region"></a>

## **keystore_sm_region** / SCT_KEYSTORE_SM_REGION

AWS region holding the KeyStore secrets when [`keystore_backend`](#keystore_backend)=secretsmanager (default: 'us-east-1')

**default:** us-east-1

**type:** str (appendable)


<a id="latency_decorator_error_thresholds"></a>

## **latency_decorator_error_thresholds** / SCT_LATENCY_DECORATOR_ERROR_THRESHOLDS

Error thresholds for latency decorator. Defined by dict: {<write, read, mixed>: {<default|nemesis_name>:{<metric_name>: {<rule>: <value>}}}

**default:** {'write': {'default': {'P90 write': {'fixed_limit': None}, 'P99 write': {'fixed_limit': 10}}}, 'read': {'default': {'P90 read': {'fixed_limit': None}, 'P99 read': {'fixed_limit': 10}}}, 'read_disk_only': {'default': {'P90 read': {'fixed_limit': None}, 'P99 read': {'fixed_limit': 10}}}, 'mixed': {'default': {'P90 write': {'fixed_limit': None}, 'P90 read': {'fixed_limit': None}, 'P99 write': {'fixed_limit': 10}, 'P99 read': {'fixed_limit': 10}}}}

**type:** dict | YAML/JSON string → dict


<a id="n_db_nodes"></a>

## **n_db_nodes** / SCT_N_DB_NODES

Number list of database nodes in multiple data centers.

**default:** N/A

**type:** int | list[int] → list[int]

**backend overrides:**
- `4`: k8s-local-kind, k8s-local-kind-aws, k8s-local-kind-gce, k8s-gke, k8s-eks
- `3`: xcloud


<a id="n_db_zero_token_nodes"></a>

## **n_db_zero_token_nodes** / SCT_N_DB_ZERO_TOKEN_NODES

Number of zero token nodes in cluster. Value should be set as [0, 1, 1] for multidc configuration in same manner as [`n_db_nodes`](#n_db_nodes) and should be equal number of regions

**default:** 0

**type:** int | list[int] → list[int]


<a id="n_loaders"></a>

## **n_loaders** / SCT_N_LOADERS

Number list of loader nodes in multiple data centers

**default:** N/A

**type:** int | list[int] → list[int]

**backend overrides:**
- `1`: k8s-local-kind, k8s-local-kind-aws, k8s-local-kind-gce, k8s-gke, k8s-eks, xcloud


<a id="n_monitor_nodes"></a>

## **n_monitor_nodes** / SCT_N_MONITOR_NODES

Number list of monitor nodes in multiple data centers

**default:** 1

**type:** int | list[int] → list[int]

**backend overrides:**
- `0`: k8s-local-kind, k8s-local-kind-aws, k8s-local-kind-gce


<a id="parallel_node_operations"></a>

## **parallel_node_operations** / SCT_PARALLEL_NODE_OPERATIONS

When defined true, will run node operations in parallel. Supported operations: startup

**default:** True

**type:** bool


<a id="pre_filter_unavailable_availability_zones"></a>

## **pre_filter_unavailable_availability_zones** / SCT_PRE_FILTER_UNAVAILABLE_AVAILABILITY_ZONES

Filter availability zones upfront to only those that support all required instance types. Replaces invalid AZs with valid alternatives in the same region before any provisioning attempt. Supported backends: AWS, GCE.

**default:** True

**type:** bool


<a id="pre_flight_capacity_probe"></a>

## **pre_flight_capacity_probe** / SCT_PRE_FLIGHT_CAPACITY_PROBE

Before provisioning, probe capacity by launching and terminating one on-demand instance per dynamic type ([`instance_type_db_target`](#instance_type_db_target), [`nemesis_grow_shrink_instance_type`](nemesis-chaos-testing.md#nemesis_grow_shrink_instance_type)) in the chosen AZ. On capacity errors, raise to trigger AZ/region fallback. Costs ~1 min per type. AWS-only.

**default:** False

**type:** bool


<a id="pytest_addopts"></a>

## **pytest_addopts** / SCT_PYTEST_ADDOPTS

Extra pytest options for `run-pytest` (passed to pytest as PYTEST_ADDOPTS)

**default:** N/A

**type:** str


<a id="raid_level"></a>

## **raid_level** / SCT_RAID_LEVEL

Number of of raid level: 0 - RAID0, 5 - RAID5

**default:** 0

**type:** int


<a id="region_name"></a>

## **region_name** / SCT_REGION_NAME

Cloud region(s) to run in. A space-separated list or YAML list provisions a multi-region cluster, one entry per datacenter. Despite the AWS-sounding default, this is the generic region option; GCE uses [`gce_datacenter`](gce-backend.md#gce_datacenter) and Azure uses [`azure_region_name`](azure-backend.md#azure_region_name).

**default:** N/A

**type:** str | list[str] → list[str]

**backend overrides:**
- `['eu-west-1']`: aws, aws-siren, k8s-local-kind-aws, k8s-eks


<a id="requested_by_user"></a>

## **requested_by_user** / SCT_REQUESTED_BY_USER

The user a service account triggered the job for; reported as the user of the run instead of the service account (also read from BUILD_USER_REQUESTED_BY)

**default:** N/A

**type:** str


<a id="reuse_cluster"></a>

## **reuse_cluster** / SCT_REUSE_CLUSTER

If [`reuse_cluster`](#reuse_cluster) is set it should hold [`test_id`](#test_id) of the cluster that will be reused.<br>`reuse_cluster: 7dc6db84-eb01-4b61-a946-b5c72e0f6d71`

**default:** N/A

**type:** str (appendable)


<a id="root_disk_size_db"></a>

## **root_disk_size_db** / SCT_ROOT_DISK_SIZE_DB

Root (boot) disk size in GB for the DB nodes.

**default:** N/A

**type:** int

**backend overrides:**
- `30`: aws, azure, oci, aws-siren, k8s-local-kind-aws, k8s-eks
- `50`: gce, gce-siren, k8s-gke


<a id="root_disk_size_loader"></a>

## **root_disk_size_loader** / SCT_ROOT_DISK_SIZE_LOADER

Root (boot) disk size in GB for the loader nodes.

**default:** N/A

**type:** int

**backend overrides:**
- `20`: aws, oci, aws-siren, k8s-local-kind-aws, k8s-eks


<a id="root_disk_size_monitor"></a>

## **root_disk_size_monitor** / SCT_ROOT_DISK_SIZE_MONITOR

Root (boot) disk size in GB for the monitoring node.

**default:** N/A

**type:** int

**backend overrides:**
- `50`: aws, gce, azure, oci, aws-siren, gce-siren, k8s-local-kind-aws, k8s-gke, k8s-eks


<a id="root_disk_size_runner"></a>

## **root_disk_size_runner** / SCT_ROOT_DISK_SIZE_RUNNER

root disk size in Gb for sct-runner

**default:** N/A

**type:** int

**backend overrides:**
- `140`: k8s-local-kind-aws, k8s-local-kind-gce


<a id="sct_public_ip"></a>

## **sct_public_ip** / SCT_SCT_PUBLIC_IP

Override the default hostname address of the sct test runner,<br>for the monitoring of the Nemesis.<br>can only work out of the box in AWS

**default:** N/A

**type:** str (appendable)


<a id="seeds_num"></a>

## **seeds_num** / SCT_SEEDS_NUM

Number of seeds to select

**default:** 1

**type:** int


<a id="seeds_selector"></a>

## **seeds_selector** / SCT_SEEDS_SELECTOR

How to select the seeds. Expected values: random/first/all

**default:** all

**type:** Literal['random', 'first', 'all']


<a id="simulated_racks"></a>

## **simulated_racks** / SCT_SIMULATED_RACKS

Forces GossipingPropertyFileSnitch (regardless [`endpoint_snitch`](scylla-installation-and-configuration.md#endpoint_snitch)) to simulate racks.<br>Provide number of racks to simulate. Takes effect only with more than one DB node: a<br>single-node cluster stays in one rack and [`endpoint_snitch`](scylla-installation-and-configuration.md#endpoint_snitch) is left alone. On the docker<br>backend the rack is passed to the image entrypoint as `--dc/--rack`, which requires Scylla<br>>= 2026.1; an older image fails the configuration, so set 1 to opt out.

**default:** 3

**type:** int

**backend overrides:**
- `0`: xcloud


<a id="simulated_regions"></a>

## **simulated_regions** / SCT_SIMULATED_REGIONS

Number of simulated regions for the test

**default:** 0

**type:** Literal[0, 2, 3, 4, 5]


<a id="sizing_db"></a>

## **sizing_db** / SCT_SIZING_DB

Cloud-agnostic instance sizing constraints for db nodes

**default:** N/A

**type:** dict


<a id="sizing_db_oracle"></a>

## **sizing_db_oracle** / SCT_SIZING_DB_ORACLE

Cloud-agnostic instance sizing constraints for db_oracle nodes

**default:** {'vcpu': 8, 'memory': '>=60'}

**type:** dict


<a id="sizing_loader"></a>

## **sizing_loader** / SCT_SIZING_LOADER

Cloud-agnostic instance sizing constraints for loader nodes. Loaders default to Arm. A stress tool whose loader image is published for linux/amd64 only (cassandra-harry, hydra-kcl, nosqlbench, and the alternator DNS sidecar used by YCSB when [`alternator_use_dns_routing`](alternator-dynamodb-api.md#alternator_use_dns_routing) is set) sets arch to x86_64 for you. Set arch here to pick the architecture yourself

**default:** {'vcpu': 4, 'memory': '>=8'}

**type:** dict


<a id="sizing_monitor"></a>

## **sizing_monitor** / SCT_SIZING_MONITOR

Cloud-agnostic instance sizing constraints for monitor nodes

**default:** {'vcpu': 2, 'memory': '>=8'}

**type:** dict


<a id="skip_test_stages"></a>

## **skip_test_stages** / SCT_SKIP_TEST_STAGES

Skip selected stages of a test scenario, as a mapping of stage name to true/false<br>(e.g. `{"setup": true}`). Used to reuse a cluster across runs or to shorten a debug<br>cycle. See `docs/skip-test-stages.md` for the stage names and what each one covers.

**default:** {}

**type:** dict | YAML/JSON string → dict


<a id="spot_score_overrides_configured_az"></a>

## **spot_score_overrides_configured_az** / SCT_SPOT_SCORE_OVERRIDES_CONFIGURED_AZ

Let the spot capacity score override an [`availability_zone`](#availability_zone) that was set explicitly - in a test case, an SCT_* env var or on the command line. Off by default, so a deliberate AZ pin keeps its meaning. Note this is only needed for *deliberate* pins: an [`availability_zone`](#availability_zone) inherited from `defaults/` is not treated as a choice, and the score is free to move off it regardless of this setting. Supported backends: AWS, GCE.

**default:** False

**type:** bool


<a id="spot_max_test_duration"></a>

## **spot_max_test_duration** / SCT_SPOT_MAX_TEST_DURATION

Duration (min) up to which [`instance_provision`](#instance_provision) defaults to spot; longer tests default to on_demand, since interruption exposure grows with runtime. Only applies when [`instance_provision`](#instance_provision) was not set explicitly by a test case, env var or CLI - an explicit value always wins.

**default:** 720

**type:** int


<a id="spot_termination_retry"></a>

## **spot_termination_retry** / SCT_SPOT_TERMINATION_RETRY

Re-run the test inside the same Jenkins build when an attempt is lost to a spot reclaim. One [`instance_provision`](#instance_provision) value per retry, e.g. `[spot, on_demand]`: at most 2 entries, and the last must be `on_demand`, so a retrying test always ends on an attempt that cannot be reclaimed. Empty (the default) means no retry. Read by `sct.py spot-retry-decision`; only pipelines that call `runWithSpotRetry` act on it.

**default:** []

**type:** str | list[str] → list[str]


<a id="ssh_transport"></a>

## **ssh_transport** / SCT_SSH_TRANSPORT

Set type of ssh library to use. Could be 'libssh2' (default) or 'fabric'

**default:** libssh2

**type:** Literal['libssh2', 'fabric']


<a id="test_duration"></a>

## **test_duration** / SCT_TEST_DURATION

Test duration (min). Parameter used to keep instances produced by tests<br>and for jenkins pipeline timeout and TimoutThread.

**default:** 60

**type:** int


<a id="test_id"></a>

## **test_id** / SCT_TEST_ID

Set the [`test_id`](#test_id) of the run manually. Use only from the env before running Hydra

**default:** N/A

**type:** str (appendable)


<a id="test_metadata"></a>

## **test_metadata** / SCT_TEST_METADATA

Structured metadata for test documentation and labeling, embedded in the test-case YAML and validated on config load by `sdcm.test_metadata.TestMetadata`. Flows to Argus. Covers description, tier, test_type, stress_tools, nemesis_labels and features; see `skills/reviewing-pipeline-docs/` for the field-by-field guide and `skills/labeling-pipelines/references/taxonomy-values.md` for the accepted values. `sct.py lint-test-docs` checks coverage.

**default:** N/A

**type:** sdcm.test_metadata.TestMetadata


<a id="test_method"></a>

## **test_method** / SCT_TEST_METHOD

class.method used to run the test. Filled automatically with run-test sct command.

**default:** N/A

**type:** str


<a id="use_spot_placement_scores"></a>

## **use_spot_placement_scores** / SCT_USE_SPOT_PLACEMENT_SCORES

Order availability zones and region-fallback candidates by the backend's spot capacity signal instead of alphabetically, so spot requests go to the AZ/zone most likely to have capacity: `ec2:GetSpotPlacementScores` on AWS, Capacity Advisor obtainability (`advice.capacity`) on GCE. Scores only reorder candidates that already passed the instance/machine-type offering filter; they never veto one. Ignored for `instance_provision: on_demand`, and silently ignored when the permission is missing. Supported backends: AWS, GCE.

**default:** False

**type:** bool

**backend overrides:**
- `True`: aws, gce, aws-siren, gce-siren, k8s-local-kind-aws, k8s-gke, k8s-eks


<a id="use_dns_names"></a>

## **use_dns_names** / SCT_USE_DNS_NAMES

Use dns names instead of ip addresses for nodes in cluster

**default:** False

**type:** bool


<a id="use_legacy_cluster_init"></a>

## **use_legacy_cluster_init** / SCT_USE_LEGACY_CLUSTER_INIT

Use legacy cluster initialization with autobootsrap disabled and parallel node setup

**default:** False

**type:** bool


<a id="use_zero_nodes"></a>

## **use_zero_nodes** / SCT_USE_ZERO_NODES

If True, enable support in SCT of zero nodes (configuration, nemesis)

**default:** False

**type:** bool


<a id="user_credentials_path"></a>

## **user_credentials_path** / SCT_USER_CREDENTIALS_PATH

Path to the SSH private key SCT uses to reach the nodes it provisions. The QA key is fetched automatically from the KeyStore, so this rarely needs setting by hand.

**default:** N/A

**type:** str

**backend overrides:**
- `~/.ssh/scylla_test_id_ed25519`: aws, gce, azure, oci, docker, baremetal, aws-siren, gce-siren, k8s-local-kind, k8s-local-kind-aws, k8s-local-kind-gce, k8s-gke, k8s-eks


<a id="user_prefix"></a>

## **user_prefix** / SCT_USER_PREFIX

the prefix of the name of the cloud instances, defaults to username

**default:** N/A

**type:** str (appendable)


<a id="zero_token_instance_type_db"></a>

## **zero_token_instance_type_db** / SCT_ZERO_TOKEN_INSTANCE_TYPE_DB

Instance type for zero-token DB nodes -- nodes that join the ring for reads/writes but own no token range. Falls back to [`instance_type_db`](#instance_type_db) when unset.

**default:** N/A

**type:** str (appendable)
