import pytest

from sdcm.utils import common
from sdcm.utils.common import get_latest_scylla_release


@pytest.fixture
def latest_yaml(monkeypatch):
    """Serve latest.yaml from a list holding its content instead of the downloads bucket."""
    content = []

    def fake_read(verify):
        return content[0]

    monkeypatch.setattr(common, "_read_latest_release_file", fake_read)
    yield content
    get_latest_scylla_release.cache_clear()


def test_get_latest_scylla_release(latest_yaml):
    """get_latest_scylla_release() returns the GA version under `latest` in latest.yaml."""
    latest_yaml.append(
        "# Updated by scylla-pkg promote-release on every GA promotion.\n"
        "latest: 2026.4.0\n"
        "docker_latest: 2026.3.6\n"
        "series:\n"
        "  '2026.4': 2026.4.0\n"
        "  '2026.3': 2026.3.6\n"
    )

    assert get_latest_scylla_release() == "2026.4.0"


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("", id="empty"),
        pytest.param("- 2026.4.0\n", id="not_a_mapping"),
        pytest.param("series:\n  '2026.4': 2026.4.0\n", id="no_latest"),
        pytest.param("latest: 2026.4.0~rc1\n", id="rc"),
        pytest.param("latest: 2026.4\n", id="series_only"),
    ],
)
def test_get_latest_scylla_release_without_ga(latest_yaml, content):
    """latest.yaml without a GA version under `latest` raises a ValueError."""
    latest_yaml.append(content)

    with pytest.raises(ValueError, match="has no GA version in 'latest'"):
        get_latest_scylla_release()


def test_read_latest_release_file(monkeypatch):
    """_read_latest_release_file() reads latest.yaml from the downloads bucket key and returns it decoded."""
    calls = []

    class FakeBody:
        def read(self):
            return b"latest: 2026.4.0\n"

    class FakeClient:
        def get_object(self, **kwargs):
            calls.append(kwargs)
            return {"Body": FakeBody()}

    monkeypatch.setattr(common.boto3, "client", lambda *args, **kwargs: FakeClient())

    assert common._read_latest_release_file(verify=True) == "latest: 2026.4.0\n"
    assert calls == [{"Bucket": common.SCYLLA_DOWNLOADS_BUCKET, "Key": common.LATEST_RELEASE_KEY}]
