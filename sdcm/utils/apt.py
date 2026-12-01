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
# Copyright (c) 2025 ScyllaDB

from typing import Optional

from sdcm.utils import package_lock

# Cloud provider agents run their own apt commands at boot and may hold the apt locks for
# minutes (e.g. the oracle-cloud-agent snap runs `apt update` on OCI instances), so wait
# as long as the cloud-init apt configuration does (see sdcm/provision/user_data.py).
APT_LOCK_TIMEOUT = 300

# Time limit for the package lists refresh in the boot-time scripts, the cache cleanup and the lock
# waits included. A slow mirror must not keep cloud-init busy past the SCT wait for it
# (sdcm/provision/helpers/cloud_init.py, 600 s): on giving up, the node keeps its current lists,
# and node setup refreshes them again over SSH.
APT_UPDATE_TIME_BUDGET = 300
# Lock wait of each attempt in that refresh: short, so a lock wait which starts just before the
# time limit cannot overrun it by much. The attempts together still wait for a cloud agent which
# holds the lock for minutes.
APT_UPDATE_LOCK_WAIT = 60

# Time limit of each `apt-get update` attempt of the node setup over SSH, the lock wait excluded.
# A healthy refresh takes less than a minute. A failing mirror makes apt retry each file for minutes,
# and the setup retries the whole refresh.
APT_UPDATE_ATTEMPT_TIME = 180

# All the lock files apt/dpkg may hold. `DPkg::Lock::Timeout` covers only the dpkg ones,
# the others have to be waited for explicitly, see apt_lock_wait().
APT_LOCK_FILES = (
    "/var/lib/dpkg/lock",
    "/var/lib/dpkg/lock-frontend",
    "/var/lib/apt/lists/lock",
    "/var/cache/apt/archives/lock",
)

APT_DEFAULTS = {
    "Acquire::http::Timeout": "60",
    "Acquire::Retries": "3",
    "DPkg::Lock::Timeout": str(APT_LOCK_TIMEOUT),
    "Dpkg::Options::": '"--force-confold"',
}

APT_CONFDEF = '-o Dpkg::Options::="--force-confdef"'


def apt_lock_wait(lock_timeout: int = APT_LOCK_TIMEOUT, kill_stale: bool = False) -> str:
    """Build a shell loop which waits for all the apt/dpkg locks to be released.

    `DPkg::Lock::Timeout` makes apt wait for the dpkg locks only: `apt-get clean` and
    `apt-get update` still fail immediately when the archives/lists locks are taken
    (checked on Ubuntu 24.04), so poll all of them with fuser the same way
    sdcm/utils/rpm.py:rpm_lock_wait() does for the rpm lock. Logs the lock holders.

    Quote free (uses double quotes only), so it can be embedded both into ``bash -c '...'``
    commands and into the generated cloud-init scripts.

    Args:
        lock_timeout: Max seconds to wait for the apt locks (default 300, polls every 5s).
        kill_stale: When the wait runs out, kill the lock holders and repair dpkg
            (``dpkg --configure -a``), see sdcm/utils/package_lock.py:lock_wait().
    """
    return package_lock.lock_wait(
        name="apt",
        lock_files=" ".join(APT_LOCK_FILES),
        lock_timeout=lock_timeout,
        poll=5,
        kill_stale=kill_stale,
        # A holder killed while dpkg runs leaves packages unpacked, and configuring them asks about the
        # conffiles SCT changed (e.g. scylla.yaml): without the force options the prompt waits on the
        # SSH channel's stdin, which never closes, until the SSH timeout.
        repair="DEBIAN_FRONTEND=noninteractive dpkg --force-confdef --force-confold --configure -a </dev/null",
    )


def apt_cmd(
    subcommand: str = "",
    options: Optional[dict[str, str]] = None,
    dpkg_options: bool = True,
    lock_wait: bool = False,
    lock_timeout: int = APT_LOCK_TIMEOUT,
    kill_stale: bool = False,
    time_limit: Optional[int] = None,
) -> str:
    """Build an apt-get command string with safe defaults for non-interactive use.

    Args:
        subcommand: The apt-get subcommand with arguments (e.g. "update", "install -y nginx").
            If empty, returns the apt-get prefix with options (useful as a command prefix).
        options: Override or extend default apt options. Keys are apt option names, values are their values.
        dpkg_options: Include the dpkg config file options (--force-confold/--force-confdef).
            Set to False for subcommands which never invoke dpkg (e.g. "clean").
        lock_wait: Prefix the command with apt_lock_wait(), i.e. wait for the apt locks which
            `DPkg::Lock::Timeout` does not cover. The result gets wrapped into ``bash -c '...'``,
            so do not use it where the result is embedded into another single quoted command.
        lock_timeout: Max seconds the lock_wait prefix waits for the apt locks.
        kill_stale: Make the lock_wait prefix kill the lock holders when the wait runs out, for
            retries which may find their own previous attempt still running (implies lock_wait).
        time_limit: Max seconds apt-get may run, the lock_wait prefix excluded. On expiry,
            ``timeout`` kills apt-get and its download methods, and the command exits with 124.

    Returns:
        Complete apt-get command string ready for remoter.sudo().
    """
    merged = dict(APT_DEFAULTS)
    if not dpkg_options:
        merged.pop("Dpkg::Options::", None)
    if options:
        merged.update(options)

    parts = ["apt-get"]
    for key, value in merged.items():
        parts.append(f"-o {key}={value}")
    if dpkg_options:
        parts.append(APT_CONFDEF)
    if subcommand:
        parts.append(subcommand)

    cmd = " ".join(parts)
    if time_limit is not None:
        cmd = f"timeout --kill-after=10s {time_limit} {cmd}"
    if lock_wait or kill_stale:
        # Escape single quotes in the command portion to prevent shell injection.
        # The wait loop is static (no external input), only the apt options need escaping.
        cmd = cmd.replace("'", r"'\''")
        cmd = f"bash -c '{apt_lock_wait(lock_timeout, kill_stale)} && {cmd}'"

    return cmd
