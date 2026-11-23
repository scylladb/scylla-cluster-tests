# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB

"""Run commands on a node through the cloud API, for log collection when SSH is down.

The AWS counterpart is `SSMCommandRunner`. This one wraps `VmInstance.run_command()`, which goes
through the cloud's VM agent on Azure (Run Command) and OCI (Instance Agent Run Command).
"""

import base64
import logging
import math
import uuid
import zlib
from pathlib import Path

from invoke.runners import Result

LOGGER = logging.getLogger(__name__)


class ProvisionerCommandRunner:
    """Run commands through `VmInstance.run_command()`, reading large output back in slices.

    A cloud agent returns only so much output per call (Azure: the last 4 KB), so a log is staged
    on the node gzipped and base64-encoded, and read back `chunk_size` characters per call.
    Only the last `max_log_bytes` of a log are kept: for a node that failed to come up, the end
    is what matters.
    """

    def __init__(self, instance, chunk_size: int, max_chunks: int, max_log_bytes: int):
        self.instance = instance
        self.instance_id = instance.name
        self.chunk_size = chunk_size
        self.max_chunks = max_chunks
        self.max_log_bytes = max_log_bytes
        self.unreachable: str | None = None

    def run(self, cmd: str, ignore_status: bool = True, **_) -> Result:
        # a call to a node whose agent doesn't answer waits out its timeout (5-6 minutes):
        # after the first such failure, don't wait again
        if self.unreachable:
            raise RuntimeError(f"{self.instance_id}: the cloud agent failed an earlier call: {self.unreachable}")
        try:
            result = self.instance.run_command(cmd)
        except Exception as exc:
            self.unreachable = repr(exc)
            raise
        if not ignore_status and result.exited:
            raise RuntimeError(f"{cmd!r} failed on {self.instance_id}: {result.stderr}")
        return result

    def run_command_and_save_output(self, command: str, local_output_file: str, **_) -> Result:
        staged = f"/tmp/sct-oob-{uuid.uuid4().hex}"
        budget = self.chunk_size * self.max_chunks
        # how well a log compresses varies: halve the tail until it fits the calls, so the end is kept
        tails = " ".join(str(self.max_log_bytes >> shift) for shift in range(4))
        size_result = self.run(
            f"({command}) 2>&1 | tail -c {self.max_log_bytes} > {staged}.raw; "
            f"for n in {tails}; do tail -c $n {staged}.raw | gzip -c | base64 -w0 > {staged}; "
            f'[ "$(wc -c < {staged})" -le {budget} ] && break; done; '
            f"rm -f {staged}.raw; wc -c < {staged}"
        )
        size = int(size_result.stdout.strip().splitlines()[-1])
        chunks = math.ceil(size / self.chunk_size)
        if chunks > self.max_chunks:
            LOGGER.warning(
                "%s: %s needs %d calls, reading the first %d only",
                self.instance_id,
                command,
                chunks,
                self.max_chunks,
            )
        reads = [
            f"dd if={staged} bs={self.chunk_size} skip={index} count=1 status=none"
            for index in range(min(chunks, self.max_chunks))
        ]
        # the last read removes the staged file: a call less (20-40s on Azure), and no cleanup call
        # whose error would drop what was read. After an error, a file is left in /tmp of a broken node.
        reads[-1] += f"; rm -f {staged}"
        encoded = "".join(self.run(read).stdout.strip() for read in reads)
        # base64 of a truncated read may end mid-quantum; decompressobj returns what arrived
        encoded = encoded[: len(encoded) - len(encoded) % 4]
        output = zlib.decompressobj(wbits=zlib.MAX_WBITS | 16).decompress(base64.b64decode(encoded))
        Path(local_output_file).write_bytes(output)
        return Result(stdout="", stderr="", exited=0, command=command)


def oob_runner_for(instance) -> ProvisionerCommandRunner | None:
    """A runner for the instance, or None when its provisioner has no command channel without SSH.

    None for DB nodes too: Scylla images mask the cloud agent (walinuxagent, oracle-cloud-agent).
    """
    if getattr(instance, "tags", {}).get("NodeType") == "scylla-db":
        return None
    provisioner = getattr(instance, "_provisioner", None)
    if chunk_size := getattr(provisioner, "oob_chunk_size", None):
        return ProvisionerCommandRunner(
            instance,
            chunk_size=chunk_size,
            max_chunks=provisioner.oob_max_chunks,
            max_log_bytes=provisioner.oob_max_log_bytes,
        )
    return None
