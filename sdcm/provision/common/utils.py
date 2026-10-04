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
# Copyright (c) 2021 ScyllaDB

import re
from textwrap import dedent

from sdcm.utils.apt import APT_UPDATE_LOCK_WAIT, APT_UPDATE_TIME_BUDGET, apt_cmd, apt_lock_wait
from sdcm.utils.curl import curl_with_retry
from sdcm.utils.rpm import rpm_lock_wait


def configure_syslogng_target_script(hostname: str = "") -> str:
    return dedent(
        f"""
        source_name=`cat /etc/syslog-ng/syslog-ng.conf | tr -d "\\n" | tr -d "\\r" | sed -r "s/\\}};/\\}};\\n/g; \
        s/source /\\nsource /g" | grep -P "^source.*system\\(\\)" | cut -d" " -f2`

        if grep -P "keep-timestamp\\([^)]+\\)" /etc/syslog-ng/syslog-ng.conf; then
            sed -i -r "s/keep-timestamp([ ]*yes[ ]*)/keep-timestamp(no)/g" /etc/syslog-ng/syslog-ng.conf
        else
            sed -i -r "s/([ \t]*options[ \t]*\\\\{{)/\\\\1\\n  keep-timestamp(no);\\n/g" /etc/syslog-ng/syslog-ng.conf
        fi

        write_syslog_ng_destination

        if ! grep -P "log {{.*destination\\\\(remote_sct\\\\)" /etc/syslog-ng/syslog-ng.conf; then
            echo "
        filter filter_sct {{
            # filter audit out
            not program(\\"^audit\\");
        }};
            " >> /etc/syslog-ng/syslog-ng.conf
            echo "log {{ source($source_name); filter(filter_sct); destination(remote_sct); }};" >> /etc/syslog-ng/syslog-ng.conf
        fi

        if [ ! -z "{hostname}" ]; then
            if grep "rewrite r_host" /etc/syslog-ng/syslog-ng.conf; then
                sed -i -r "s/rewrite r_host \\{{ set\\(\\"[^\\"]+\\"/rewrite r_host {{ set(\\"{hostname}\\"/" /etc/syslog-ng/syslog-ng.conf
            else
                echo "rewrite r_host {{ set(\\"{hostname}\\", value(\\"HOST\\")); }};" >>  /etc/syslog-ng/syslog-ng.conf
                sed -i -r "s/destination\\(remote_sct\\);[ \\t]*\\}};/destination\\(remote_sct\\); rewrite\\(r_host\\); \\}};/" /etc/syslog-ng/syslog-ng.conf
            fi
        fi
        """
    )


VECTOR_TARGET_FUNCTION = "write_vector_target"


def define_vector_target_function(host: str, port: int) -> str:
    """Define a shell function which points vector at SCT and restarts it.

    Boot scripts call it from two places (reused node and fresh install), so the config is
    written into the script once - EC2 caps user data at 16 KB (SCT-1147).
    """
    return f"{VECTOR_TARGET_FUNCTION}() {{\n" + _vector_target_body(host=host, port=port) + "}\n"


def configure_vector_target_script(host: str, port: int) -> str:
    """Self-contained variant of `define_vector_target_function`, for running over SSH."""
    return define_vector_target_function(host=host, port=port) + f"{VECTOR_TARGET_FUNCTION}\n"


def _vector_target_body(host: str, port: int) -> str:
    """Prepare vector configuration script with client-side log filtering.

    Configures vector to filter verbose logs before sending them to SCT, reducing memory pressure
    on database nodes and network resources usage.

    Filter Pipeline:
        journald > filter_audit > filter_system_services > filter_verbose_scylla > filter_suppress_warnings > sct-runner

    Filters:
        - filter_audit: remove audit logs
        - filter_system_services: remove unnecessary system services logs
        - filter_verbose_scylla: remove compaction/repair/streaming scylla logs
        - filter_suppress_warnings: remove Severity.SUPPRESS events
    """
    return dedent("""
        cat > /etc/vector/vector.yaml <<'EOF'
sources:
    journald:
        type: journald
    vector_metrics:
        type: internal_metrics

transforms:
    filter_audit:
        inputs: [journald]
        type: filter
        condition: |
            !starts_with(to_string(.SYSLOG_IDENTIFIER) ?? "default", "AUDIT")

    filter_system_services:
        inputs: [filter_audit]
        type: filter
        condition: |
            identifier = to_string(.SYSLOG_IDENTIFIER) ?? ""
            identifier != "sshd" &&
            identifier != "systemd" &&
            identifier != "systemd-logind" &&
            identifier != "sudo" &&
            identifier != "dhclient"

    filter_verbose_scylla:
        inputs: [filter_system_services]
        type: filter
        condition: |
            message = to_string(.message) ?? ""
            !contains(message, "] compaction - [Compact") &&
            !contains(message, "] table - Done with off-strategy compaction") &&
            !contains(message, "] table - Starting off-strategy compaction") &&
            !contains(message, "] repair - Repair") &&
            !contains(message, "repair id [id=") &&
            !contains(message, "] stream_session - [Stream") &&
            !contains(message, "] sstable - Rebuilding bloom filter") &&
            !contains(message, "] storage_proxy - Exception when communicating with")

    filter_suppress_warnings:
        inputs: [filter_verbose_scylla]
        type: filter
        condition: |
            message = to_string(.message) ?? ""
            !(match(message, to_regex!("^WARNING.*[shard.*]")) || match(message, to_regex!("^!.*WARNING.*[shard.*]")))

sinks:
    sct-runner:
        type: vector
        inputs: [filter_suppress_warnings]
        address: http://{host}:{port}
        healthcheck: false
    prometheus:
        type: prometheus_exporter
        address: 0.0.0.0:9577
        inputs: [vector_metrics]
        healthcheck: false
EOF

        chmod 0755 /etc/vector
        chmod 0644 /etc/vector/vector.yaml

        systemctl restart vector || echo "WARNING: vector.service restart failed, SCT checks the service after this script"
    """).format(host=host, port=port)


# `cat > file <<'EOF'` and friends; `<<<` (a here-string) has no body to keep
HEREDOC_START = re.compile(r"(?<!<)<<(-?)\s*(['\"]?)(\w+)\2")
TRAILING_COMMENT = re.compile(r"\s+#\s.*$")


def minify_shell_script(script: str) -> str:
    """Drop what bash does not need from a boot script: indentation, blank lines and comments.

    EC2 caps user data at 16 KB (SCT-1147) and the generated scripts are written for humans.
    Heredoc bodies are config files (YAML among them), so they are kept byte for byte. Trailing
    comments are dropped only from lines without quotes, where a ` #` cannot be part of a string.
    Lines inside a multi-line quoted string are treated as code, so put text whose indentation or
    `#` lines matter into a heredoc.

    Args:
        script: the shell script to shrink.

    Returns:
        The same script, without the parts bash ignores.
    """
    lines = []
    heredoc_end, strip_tabs = None, False
    for raw_line in script.splitlines():
        if heredoc_end is not None:
            lines.append(raw_line)
            if (raw_line.lstrip("\t") if strip_tabs else raw_line) == heredoc_end:
                heredoc_end = None
            continue
        if not lines and raw_line.startswith("#!"):
            lines.append(raw_line)
            continue
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if not any(quote in line for quote in "'\"`"):
            line = TRAILING_COMMENT.sub("", line)
        lines.append(line)
        if heredoc := HEREDOC_START.search(line):
            strip_tabs, heredoc_end = bool(heredoc.group(1)), heredoc.group(3)
    return "\n".join(lines) + "\n"


def configure_hosts_set_hostname_script(hostname: str) -> str:
    return (
        f'grep -P "127.0.0.1[^\\\\n]+{hostname}" /etc/hosts || sed -ri "s/(127.0.0.1[ \\t]+'
        f'localhost[^\\n]*)$/\\1\\t{hostname}/" /etc/hosts\n'
    )


def configure_sshd_script():
    return dedent("""
    if [ -f "/etc/security/limits.d/20-nproc.conf" ]; then
        sed -i -e "s/^\\*[[:blank:]]*soft[[:blank:]]*nproc[[:blank:]]*.*/*\t\tsoft\tnproc\t\tunlimited/" \
    /etc/security/limits.d/20-nproc.conf || true
    else
        echo "*    hard    nproc    unlimited" > /etc/security/limits.d/20-nproc.conf || true
    fi

    sed -i "s/#MaxSessions \\(.*\\)$/MaxSessions 1000/" /etc/ssh/sshd_config || true
    sed -i "s/#MaxStartups \\(.*\\)$/MaxStartups 60/" /etc/ssh/sshd_config || true
    sed -i "s/#LoginGraceTime \\(.*\\)$/LoginGraceTime 15s/" /etc/ssh/sshd_config || true
    sed -i "s/#ClientAliveInterval \\(.*\\)$/ClientAliveInterval 60/" /etc/ssh/sshd_config || true
    sed -i "s/#ClientAliveCountMax \\(.*\\)$/ClientAliveCountMax 10/" /etc/ssh/sshd_config || true
    """)


def restart_sshd_service():
    return "systemctl restart sshd || systemctl restart ssh || true\n"


def restart_syslogng_service():
    return "systemctl restart syslog-ng  || true\n"


def configure_backoff_timeout():
    return dedent("""\
        backoff() {
            local attempt=$1
            local max_timeout=${2:-60}
            local base=${3:-5}
            local timeout

            timeout=$((attempt * base))
            if [ $timeout -gt $max_timeout ]; then
                timeout=$max_timeout
            fi
            echo $timeout
        }
    """)


def update_repo_cache():
    # NOTE: cloud provider agents run their own package manager commands at boot
    #       (e.g. the oracle-cloud-agent snap runs `apt update` on OCI instances),
    #       so the cache cleanup must wait for the package manager lock and be retried.
    #       Also, it is `apt-get clean`, not `apt-get clean all`: unlike yum,
    #       apt-get clean takes no arguments.
    # NOTE: this script gets wrapped into "bash -cxe '<script>'", so it must not use single quotes.
    return dedent(f"""\
        if yum --help 2>/dev/null 1>&2 ; then
            echo "Cleaning yum cache..."
            for n in 1 2 3 4 5 6 7 8 9; do
                {rpm_lock_wait()}
                if yum clean all; then
                    break
                fi
                sleep $(backoff $n)
            done
            rm -rf /var/cache/yum/
        elif apt-get --help 2>/dev/null 1>&2 ; then
            # one time limit for the whole refresh: the cleanup, the update and their lock waits
            _apt_deadline=$((SECONDS + {APT_UPDATE_TIME_BUDGET}))
            _apt_retry_until_deadline() {{
                local name=$1
                shift
                local n=0
                while [ $SECONDS -lt $_apt_deadline ]; do
                    n=$((n + 1))
                    {apt_lock_wait(lock_timeout=APT_UPDATE_LOCK_WAIT)}
                    local time_left=$((_apt_deadline - SECONDS))
                    if [ $time_left -le 0 ]; then
                        break
                    fi
                    if timeout --kill-after=10s $time_left "$@"; then
                        return 0
                    fi
                    sleep $(backoff $n)
                done
                echo "WARNING: $name did not succeed in {APT_UPDATE_TIME_BUDGET} seconds, giving up"
            }}

            echo "Cleaning apt cache..."
            _apt_retry_until_deadline "apt-get clean" {apt_cmd("clean", dpkg_options=False)}
            rm -rf /var/cache/apt/
            _apt_retry_until_deadline "apt-get update" {apt_cmd("-y update", dpkg_options=False)}
        else
            echo "Unsupported distro"
        fi
    """)


def install_syslogng_service():
    return dedent("""\
        SYSLOG_NG_INSTALLED=""
        if yum --help 2>/dev/null 1>&2 ; then
            if rpm -q syslog-ng ; then
                rm /etc/syslog-ng/syslog-ng.conf  # Make sure we have default syslog-ng.conf
                yum reinstall -y syslog-ng
                SYSLOG_NG_INSTALLED=1
            else
                for n in 1 2 3 4 5 6 7 8 9; do # cloud-init is running it with set +o braceexpand
                    if yum install -y epel-release; then
                        break
                    fi
                    sleep $(backoff $n)
                done

                for n in 1 2 3 4 5 6 7 8 9; do # cloud-init is running it with set +o braceexpand
                    if yum install -y --downloadonly syslog-ng; then
                        break
                    fi
                    sleep $(backoff $n)
                done

                for n in 1 2 3; do # cloud-init is running it with set +o braceexpand
                    if yum install -y syslog-ng; then
                        SYSLOG_NG_INSTALLED=1
                        break
                    fi
                    sleep $(backoff $n)
                done
            fi
        elif apt-get --help 2>/dev/null 1>&2 ; then
            if dpkg-query --show syslog-ng ; then
                rm /etc/syslog-ng/syslog-ng.conf  # Make sure we have default syslog-ng.conf
                apt-get purge -o DPkg::Lock::Timeout=300 -y syslog-ng*
                DPKG_FORCE=confmiss apt-get --reinstall -o DPkg::Lock::Timeout=300 -y install syslog-ng
                SYSLOG_NG_INSTALLED=1
            else
                cat /etc/apt/sources.list
                for n in 1 2 3; do # cloud-init is running it with set +o braceexpand
                    DEBIAN_FRONTEND=noninteractive apt-get install -o DPkg::Lock::Timeout=300 -y syslog-ng || true
                    if dpkg-query --show syslog-ng ; then
                        SYSLOG_NG_INSTALLED=1
                        break
                    fi
                    sleep $(backoff $n)
                done
            fi
        else
            echo "Unsupported distro"
        fi
    """)


def install_vector_service():
    vector_setup_curl = curl_with_retry(
        "https://setup.vector.dev",
        silent=True,
        follow_redirects=True,
        fail_early=True,
        extra_flags="-S",
    )
    return dedent(f"""\
        # install repo
        for n in 2 4 6 8 10 10 10 10; do # cloud-init is running it with set +o braceexpand
            if bash -c "$({vector_setup_curl})"; then
                if yum --help 2>/dev/null 1>&2; then
                    if yum -y list vector >/dev/null 2>&1; then
                        break
                    fi
                elif apt-get --help 2>/dev/null 1>&2; then
                    if apt-cache show vector >/dev/null 2>&1; then
                        break
                    fi
                else
                    break
                fi
            fi
            sleep $(backoff $n)
        done

        # install vector
        if yum --help 2>/dev/null 1>&2 ; then
            # Rocky Linux 8 / EL8: vector >= 0.55.0 requires GLIBC_2.29/2.30 not available on EL8 (SCT-261,
            # https://github.com/vectordotdev/vector/issues/25253). Use --nobest so yum picks the latest
            # version that actually resolves on this OS.
            _yum_vector_flags=""
            if [ -f /etc/os-release ] && . /etc/os-release 2>/dev/null && [ "$ID" = "rocky" ] && echo "$VERSION_ID" | grep -q "^8"; then
                _yum_vector_flags="--nobest"
            fi
            for n in 2 4 6 8 10 10 10 10; do # cloud-init is running it with set +o braceexpand
                if yum install -y $_yum_vector_flags vector; then
                    break
                fi
                sleep $(backoff $n)
            done
        elif apt-get --help 2>/dev/null 1>&2 ; then
            for n in 2 4 6 8 10 10 10 10; do # cloud-init is running it with set +o braceexpand
                DEBIAN_FRONTEND=noninteractive apt-get install -o DPkg::Lock::Timeout=300 -y vector || true
                if dpkg-query --show vector ; then
                    break
                fi
                sleep $(backoff $n)
            done
        else
            echo "Unsupported distro"
        fi

        systemctl enable vector
    """)


def install_syslogng_exporter():
    exporter_curl = curl_with_retry(
        "https://github.com/brandond/syslog_ng_exporter/releases/download/0.1.0/syslog_ng_exporter",
        follow_redirects=True,
        extra_flags="-O",
    )
    return dedent(f"""\
    {exporter_curl}
    chmod +x syslog_ng_exporter
    mv syslog_ng_exporter /usr/local/bin

    if [ -e /etc/systemd/system/syslog_ng_exporter.service ]; then
        rm /etc/systemd/system/syslog_ng_exporter.service
    fi

    cat <<EOM >> /etc/systemd/system/syslog_ng_exporter.service
    [Unit]
    Description=Syslog-ng metrics Exporter
    Wants=network.target network-online.target
    After=network.target network-online.target

    [Service]
    Type=simple
    ExecStart=/usr/local/bin/syslog_ng_exporter
    StandardOutput=journal
    StandardError=journal
    Restart=on-failure

    [Install]
    WantedBy=multi-user.target
    EOM

    systemctl daemon-reload
    systemctl enable syslog_ng_exporter.service
    systemctl start syslog_ng_exporter.service
""")


def disable_daily_apt_triggers():
    return dedent("""\
    if apt-get --help >/dev/null 2>&1 ; then
        smi_installed=false
        dpkg -s scylla-machine-image &> /dev/null && smi_installed=true
        dpkg -s scylla-enterprise-machine-image &> /dev/null && smi_installed=true
        if [ ! -f /tmp/disable_daily_apt_triggers_done ] && [ "$smi_installed" = "false" ]; then
            rm -f /etc/apt/apt.conf.d/*unattended-upgrades /etc/apt/apt.conf.d/*auto-upgrades || true
            rm -f /etc/apt/apt.conf.d/*periodic /etc/apt/apt.conf.d/*update-notifier || true
            systemctl stop apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service || true
            systemctl disable apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service || true
            apt-get remove -o DPkg::Lock::Timeout=300 -y unattended-upgrades update-manager || true
            touch /tmp/disable_daily_apt_triggers_done
        fi
    fi
    """)


CVE_2026_98432_NFT_TABLE = "cve_2026_98432"


def apply_cve_2026_98432_mitigation() -> str:
    """Drop incoming IPv4 TCP packets with IP options, the RHSB-2026-016 mitigation for CVE-2026-98432.

    Until Ubuntu ships a fixed kernel (SCT-1412). The rule matches only packets whose IP header
    carries options. TCP options (MSS, SACK, timestamps, window scaling) are in the TCP header and
    pass, so SSH and every other connection SCT makes keep working.

    The rule lives in its own table, loaded by its own systemd unit, so it survives a reboot and
    anything that disables `nftables.service` or flushes the iptables tables. The
    file deletes the table before it adds it, so running the script again doesn't duplicate the rule.

    The unit sets `DefaultDependencies=no`, like Debian's `nftables.service`. Without it the unit is
    ordered after `sysinit.target`, while cloud-init's network stage runs before `sysinit.target` and
    starts `systemd-networkd-wait-online`, which waits on `network-pre.target`, which waits on this
    unit: the boot hangs on clouds where cloud-init waits for the network (OCI).

    Remove it with `systemctl disable --now sct-cve-2026-98432` once the fixed kernel is in.

    Returns:
        The shell script which installs and starts the mitigation. It does nothing on a host without `nft`.
    """
    table = CVE_2026_98432_NFT_TABLE
    return dedent(f"""\
    if ! command -v nft >/dev/null 2>&1 && command -v apt-get >/dev/null 2>&1; then
        apt-get -o DPkg::Lock::Timeout=300 install -y -qq nftables || true
    fi
    if command -v nft >/dev/null 2>&1 && command -v systemctl >/dev/null 2>&1; then
    mkdir -p /etc/sct
    cat > /etc/sct/{table}.nft <<'SCT_CVE_EOF'
    table inet {table}
    delete table inet {table}
    table inet {table} {{
        chain input {{
            type filter hook input priority -310; policy accept;
            ip protocol tcp ip hdrlength > 5 counter drop
        }}
    }}
    SCT_CVE_EOF
    cat > /etc/systemd/system/sct-cve-2026-98432.service <<'SCT_CVE_EOF'
    [Unit]
    Description=RHSB-2026-016 mitigation for CVE-2026-98432 (drop IPv4 TCP with IP options)
    DefaultDependencies=no
    Before=network-pre.target shutdown.target
    Wants=network-pre.target
    Conflicts=shutdown.target

    [Service]
    Type=oneshot
    RemainAfterExit=yes
    ExecStart=nft -f /etc/sct/{table}.nft
    ExecStop=-nft delete table inet {table}

    [Install]
    WantedBy=multi-user.target
    SCT_CVE_EOF
    systemctl daemon-reload || true
    systemctl enable --now sct-cve-2026-98432.service || true
    fi
    """)


def configure_syslogng_destination_conf(host: str, port: int, throttle_per_second: int) -> str:
    return dedent("""
        write_syslog_ng_destination() {{
            disk_buffer_option=""
            if syslog-ng -V | grep -q disk; then
                disk_buffer_option="disk-buffer(
                    mem-buf-size(1048576)
                    disk-buf-size(104857600)
                    reliable(yes)
                    dir(\\\"/var/log\\\")
                )"
            fi

        cat <<EOF >/etc/syslog-ng/conf.d/remote_sct.conf
        destination remote_sct {{
            syslog(
                "{host}"
                transport("tcp")
                port({port})
                throttle({throttle_per_second})
                $disk_buffer_option
            );
        }};
        EOF
        }}
        """).format(host=host, port=port, throttle_per_second=throttle_per_second)


def configure_syslogng_file_source(log_file: str) -> str:
    """Configures an additional syslog-ng source for ScyllaDB logs from a file."""
    return dedent(f"""
        cat <<EOF >/etc/syslog-ng/conf.d/scylla_file_source.conf
        source s_scylla_file {{
            file("{log_file}" follow-freq(1) flags(no-parse));
        }};
        EOF

        echo "log {{ source(s_scylla_file); filter(filter_sct); destination(remote_sct); rewrite(r_host); }};" >> /etc/syslog-ng/syslog-ng.conf
    """)


def install_vector_from_local_pkg(pkg_path: str) -> str:
    """Install Vector from a local .deb package"""
    return dedent(f"""\
        dpkg -i --force-confold --force-confdef {pkg_path}

{update_repo_cache()}
        for n in 1 2 3; do
            DEBIAN_FRONTEND=noninteractive apt-get install -o Dpkg::Options::=--force-confold -o Dpkg::Options::=--force-confdef -o DPkg::Lock::Timeout=300 -y vector || true
            if dpkg-query --show vector ; then
                break
            fi
            sleep $(backoff $n)
        done

        if ! dpkg-query --show vector ; then
            echo "ERROR: Failed to install vector package"
            exit 1
        fi

        # vector is intentionally not started — it is started by configure_vector_target_script only
        # after the SCT target config is written
        systemctl enable vector
    """)


def install_docker_service():
    get_docker_curl = curl_with_retry(
        "get.docker.com",
        silent=True,
        follow_redirects=True,
        fail_early=True,
        output="get-docker.sh",
        extra_flags="-S",
    )
    return dedent(f"""\
        # Install Docker

        for n in 1 2 3; do
            if {get_docker_curl}; then
                break
            fi
            sleep $(backoff $n)
        done

        for n in 1 2 3; do
            if sh get-docker.sh ; then
                break
            fi
            sleep $(backoff $n)
        done

        # Configure Docker to use Google Container Registry mirrors
        mkdir -p /etc/docker
        cat > /etc/docker/daemon.json <<EOF
        {{
          "registry-mirrors": [
            "https://mirror.gcr.io"
          ]
        }}
        EOF

        systemctl enable docker.service
        systemctl start docker.service
    """)
