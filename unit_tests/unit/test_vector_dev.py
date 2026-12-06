"""vector joins a minicloud's own network namespace, else it publishes its port on the host."""

import pytest

from sdcm.utils.vector_dev import VECTOR_DEV_PORT, VectorDevContainerMixin


class _Vector(VectorDevContainerMixin):
    name = "node-1"
    vector_confpath = "/tmp/vector.yaml"


@pytest.mark.parametrize("own_netns", [False, True])
def test_vector_network(tmp_path, monkeypatch, own_netns):
    monkeypatch.setenv("SCT_MINICLOUD_OWN_NETNS", str(own_netns).lower())
    monkeypatch.setenv("SCT_MINICLOUD_CONTAINER_NAME", "minicloud-2")
    monkeypatch.setenv("_SCT_LOGDIR", str(tmp_path))

    args = _Vector().vector_container_run_args("vector")

    if own_netns:
        assert args["network_mode"] == "container:minicloud-2"
        assert "ports" not in args
        assert _Vector().vector_port == VECTOR_DEV_PORT
    else:
        assert args["ports"] == {f"{VECTOR_DEV_PORT}/tcp": None}
        assert "network_mode" not in args
