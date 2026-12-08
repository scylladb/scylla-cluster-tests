from __future__ import annotations

import os
import stat
from pathlib import Path

import boto3
import pytest

# we need to set the environment variable before importing moto
# otherwise it won't pick it up

os.environ["MOTO_AMIS_PATH"] = str(Path(__file__).parents[1] / "test_data" / "mocked_ami_data.json")
from moto.server import ThreadedMotoServer

from sdcm.ec2_client import EC2ClientWrapper
from sdcm.keystore import KEYSTORE_S3_BUCKET, KEYSTORE_SM_PREFIX, KEYSTORE_SM_REGION, KeyStore
from sdcm.provision.aws import utils as aws_utils
from sdcm.sct_provision.common.layout import SCTProvisionLayout, create_sct_configuration
from sdcm.utils.aws_region import AwsRegion
from sdcm.utils.aws_utils import tags_as_ec2_tags
from sdcm.utils.common import get_scylla_ami_versions
from sdcm.utils.context_managers import environment
from sdcm.utils.version_utils import parse_scylla_version_tag

pytestmark = pytest.mark.integration

AWS_REGION = "us-east-1"


@pytest.fixture(scope="session", autouse=True)
def fixture_get_real_keys():
    """Sync the real SCT test SSH keys from the KeyStore into ~/.ssh before the session starts."""
    KeyStore().sync(
        keys=["scylla_test_id_ed25519", "scylla_test_id_ed25519.pub"],
        local_path=Path("~/.ssh/").expanduser(),
        permissions=0o0600,
    )


@pytest.fixture(scope="module", autouse=True)
def moto_server():
    """Fixture to run a mocked AWS server for testing."""
    # Note: pass `port=0` to get a random free port.
    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    aws_endpoint_url = f"http://{host}:{port}"

    # this is a bit tricky with other unittest (if we run in parallel, which we currently don't)
    # it might break some actually tests, we should consider moving as session based fixture just for
    # blocking unittests from touching actual AWS service
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("AWS_ENDPOINT_URL", aws_endpoint_url)
        yield aws_endpoint_url
    server.stop()
    # KeyStore's cache is process-wide; drop the fake entries seeded below so no later
    # module can be handed them once it talks to the real services again.
    KeyStore().clear_cache()


@pytest.fixture(scope="module", autouse=True)
def keystore_configure(moto_server):
    """Seed the moto S3 keystore bucket and Secrets Manager with fake credentials and the test SSH keys."""
    entries = {
        "gcp-sct-project-1.json": b"{}",
        "aws_images_role.json": (
            b'{"role_arn": "arn:aws:iam::123456789012:role/role-name", "role_session_name": "role-session-name"}'
        ),
        "builder_ssh_sources.json": b'{"jenkins": ["192.0.2.10/32"]}',
    }
    for file in ("scylla_test_id_ed25519", "scylla_test_id_ed25519.pub"):
        entries[file] = (Path("~/.ssh").expanduser() / file).read_bytes()

    s3 = boto3.resource(service_name="s3", region_name=AWS_REGION, endpoint_url=moto_server)
    bucket = s3.Bucket(KEYSTORE_S3_BUCKET)
    bucket.create()
    for key, body in entries.items():
        bucket.put_object(Key=key, Body=body)

    # KeyStore reads from Secrets Manager by default, so mirror the same entries
    # there under the `sct/` prefix - seeding only the bucket would leave every
    # lookup failing with ResourceNotFoundException.
    sm = boto3.client("secretsmanager", region_name=KEYSTORE_SM_REGION, endpoint_url=moto_server)
    for key, body in entries.items():
        sm.create_secret(Name=f"{KEYSTORE_SM_PREFIX}{key}", SecretBinary=body)


@pytest.fixture(scope="module")
def aws_region(keystore_configure) -> AwsRegion:
    """Return an AwsRegion configured in moto with SCT networking and the manager backup instance profile."""
    # we need all of SCT info configured in moto
    # hence we configure the region first
    _aws_region = AwsRegion(region_name=AWS_REGION)
    _aws_region.configure()

    # when provisioning on_demend this is part of the checks
    iam = boto3.client("iam", region_name=AWS_REGION)
    iam.create_instance_profile(InstanceProfileName="qa-scylla-manager-backup-instance-profile")

    return _aws_region


def test_01_keystore() -> None:
    """Test the s3 keystore functionality."""
    k = KeyStore()
    assert k.get_gcp_credentials() == {}


def test_02_keystore_sync(tmp_path) -> None:
    """Validate the sync is working and setting right permissions."""
    k = KeyStore()
    k.sync(keys=["scylla_test_id_ed25519", "scylla_test_id_ed25519.pub"], local_path=tmp_path, permissions=0o0600)

    for file in tmp_path.iterdir():
        assert stat.S_IMODE(file.stat().st_mode) == 0o600


@pytest.mark.parametrize("instance_provision", ["on_demand", "spot", "spot_fleet"])
def test_03_provision(aws_region: AwsRegion, instance_provision: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # test AWS provision flow

    """Provisioning a 3-db/1-monitor/1-loader AWS layout completes against moto for each instance provision mode."""
    # moto lists only the first instance of an instant EC2 Fleet in the CreateFleet response.
    # Batches of one instance make the listed set complete, so a batch is not rolled back as short.
    monkeypatch.setattr(aws_utils, "EC2_FLEET_BATCH_SIZE", 1)
    # TODO: switch all this to configuration yaml, it would be clear and easier to maintain
    with environment(
        SCT_CLUSTER_BACKEND="aws",
        SCT_REGION_NAME="us-east-1",
        SCT_AMI_ID_DB_SCYLLA="ami-760aaa0f",
        SCT_INSTANCE_TYPE_DB="m5.xlarge",
        SCT_N_DB_NODES="3",
        SCT_N_MONITOR_NODES="1",
        SCT_N_LOADERS="1",
        SCT_LOGS_TRANSPORT="ssh",
        SCT_INSTANCE_PROVISION=instance_provision,
        # we need to set the monitor id, otherwise it will fail on every update of it
        SCT_AMI_ID_MONITOR="scylladb-monitor-4-8-0-2024-08-06t03-34-43z",
        # switch to a specific image that has ssm information backed into moto itself
        SCT_AMI_ID_LOADER="resolve:ssm:/aws/service/ami-amazon-linux-latest/amzn-ami-hvm-x86_64-ebs:73",
    ):
        params = create_sct_configuration("test_04_provision")

        layout = SCTProvisionLayout(params=params)
        layout.provision()

    # TODO: add some checks here, like checking if the instances are existing running in moto


def test_04_get_scylla_ami_versions() -> None:
    """Searching all Scylla AMI versions returns exactly the AMIs from the mocked AMI data."""
    amis = get_scylla_ami_versions(region_name=AWS_REGION, version="all")

    assert {ami.id for ami in amis} == {
        "ami-03c6a218ada59a3c6",
        "ami-0c4b2f47376303de9",
        "ami-0e5174dc58971bf48",
        "ami-050a1c9be69353d38",
        "ami-0b676a2642ece0ba8",
        "ami-760aaa0f",
        "ami-04c1efb7a7322d71e",
    }


@pytest.mark.integration
def test_04b_get_scylla_ami_versions_full_tag() -> None:
    """Integration test that searches AWS AMIs by full version tag.

    This test verifies that when a full version tag is used (e.g.,
    2024.2.5-0.20250221.cb9e2a54ae6d-1), it can successfully find AMIs
    with that exact scylla_version tag in AWS.

    This test uses the mocked AWS infrastructure provided by moto,
    which loads AMI data from mocked_ami_data.json.
    """
    # Full version tag that exists in mocked_ami_data.json
    full_version_tag = "2024.2.5-0.20250221.cb9e2a54ae6d-1"

    # Parse the tag to verify it's valid
    tag = parse_scylla_version_tag(full_version_tag)
    assert tag.full_tag == full_version_tag, "Full tag should be preserved"

    # Search for AMIs with this full version tag
    # This calls the mocked AWS API using the moto server
    amis = get_scylla_ami_versions(region_name=AWS_REGION, version=full_version_tag)

    # Verify we found at least one AMI
    assert len(amis) > 0, f"Should find at least one AMI with version tag {full_version_tag}"

    # Verify the AMI has the correct scylla_version tag
    for ami in amis:
        ami_tags = {tag_item["Key"]: tag_item["Value"] for tag_item in ami.tags}
        scylla_version = ami_tags.get("scylla_version")
        assert scylla_version == full_version_tag, (
            f"AMI {ami.id} should have scylla_version tag matching {full_version_tag}, but got {scylla_version}"
        )

    # Verify the tag contains the expected components
    assert tag.base_version in tag.full_tag
    assert tag.date in tag.full_tag
    assert tag.commit_id in tag.full_tag


def test_05_ec2_client_spot(aws_region: AwsRegion) -> None:
    """Creating a spot instance returns one instance with the requested image and instance type."""
    ec2 = EC2ClientWrapper(region_name=aws_region.region_name)
    instances = ec2.create_spot_instances(
        instance_type="m5.xlarge",
        image_id="ami-760aaa0f",
        region_name=aws_region.region_name,
        tag_specifications=[
            {"ResourceType": "spot-instances-request", "Tags": tags_as_ec2_tags({"Name": "test-spot-instance"})}
        ],
        network_if=[{"DeviceIndex": 0, "SubnetId": "subnet-0a1b2c3d4e5f6g7h8", "AssociatePublicIpAddress": True}],
    )
    assert len(instances) == 1
    assert instances[0].image_id == "ami-760aaa0f"
    assert instances[0].instance_type == "m5.xlarge"
