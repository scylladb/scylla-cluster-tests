import contextlib
import dataclasses
import os
import re
import shutil
import subprocess
import tempfile
from functools import cached_property
from pathlib import Path
from textwrap import dedent
from typing import Dict, Iterable, List, Sequence, Tuple, Union

import pytest
from parameterized import parameterized

from sdcm import sct_abs_path
from sdcm.remote import LocalCmdRunner


class HydraTestCaseTmpDir:
    """Context manager that creates a temporary HOME, optionally with AWS credentials, and removes it on exit."""

    def __init__(self, home_dir: str, aws_creds: bool):
        self.home_dir = home_dir
        self.aws_creds = aws_creds

    @staticmethod
    def _touch_file(file_path: str):
        if not os.path.exists(file_path):
            with open(file_path, "w", encoding="utf-8") as token_file:
                token_file.write(" ")
                token_file.flush()

    @cached_property
    def aws_token_dir_path(self):
        """Path of the .aws directory under the temporary HOME."""
        return os.path.join(self.home_dir, ".aws")

    @cached_property
    def aws_token_path(self):
        """Path of the AWS credentials file under the temporary HOME."""
        return os.path.join(self.aws_token_dir_path, "credentials")

    def setup(self):
        """Create the HOME directory and, when requested, a placeholder AWS credentials file."""
        if not os.path.exists(self.home_dir):
            os.makedirs(self.home_dir)
        if self.aws_creds:
            if not os.path.exists(self.aws_token_dir_path):
                os.makedirs(self.aws_token_dir_path)
            self._touch_file(self.aws_token_path)

    def teardown(self):
        """Remove the temporary HOME directory, ignoring errors."""
        with contextlib.suppress(Exception):
            shutil.rmtree(self.home_dir)

    def __enter__(self):
        self.setup()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.teardown()


@dataclasses.dataclass
class HydraTestCaseParams:
    """One hydra.sh invocation: command, expected/unexpected output patterns, return code and env."""

    name: str
    cmd: str
    expected: List[Union[str, re.Pattern]]
    not_expected: List[Union[str, re.Pattern]]
    return_code: int
    env: Dict[str, str]

    def __str__(self):
        return self.name

    __repr__ = __str__

    @property
    def as_tuple(self):
        """Return (cmd, expected, not_expected, return_code, env) for unpacking in the test."""
        return self.cmd, self.expected, self.not_expected, self.return_code, self.env

    def __enter__(self):
        pass


class LongevityPipelineTest:
    """This class takes pipeline parameters and produces hydra test cases parameters as a tuple in hydra_test_cases"""

    sct_base_path = sct_abs_path("").rstrip("/")
    test_id = "11111111-1111-1111-1111-111111111111"
    runner_arg = "--execute-on-runner 1.1.1.1 "

    def __init__(self, backend: str, runner: bool, aws_creds: bool):
        self.home_dir = tempfile.mkdtemp()
        self.backend = backend
        self.runner = runner
        self.aws_creds = aws_creds
        self.home_dir_postfix = ""

    def set_test_home_dir_postfix(self, postfix: str):
        """Set the sub-directory of the temporary HOME used by the next test case."""
        self.home_dir_postfix = postfix

    @staticmethod
    def docker_run_prefix(runner: bool):
        """Return the regex prefix of the `docker run` line, remote over SSH when a runner is used."""
        if runner:
            return "docker -H ssh://ubuntu@1.1.1.1 run --rm --privileged -h ip-1.1.1.1.*"
        return "docker run --rm --privileged .*"

    def sct_path(self, runner: bool):
        """Return the SCT checkout path: on the runner when one is used, else the local one."""
        if runner:
            return "/home/ubuntu/scylla-cluster-tests"
        return self.sct_base_path

    def expected(self, runner):
        """Return patterns hydra.sh must print: volume/group mounts, plus key reset and rsyncs with a runner."""
        docker_run_prefix = self.docker_run_prefix(runner)
        sct_dir = self.sct_path(runner)
        expected = (
            re.compile(f"{docker_run_prefix} -v {sct_dir}:{sct_dir} .* -v /var/run:/run"),
            re.compile(f"{docker_run_prefix} --group-add 1 --group-add 2 --group-add 3"),
        )
        if not runner:
            return expected

        expected += (
            self.pattern_remove_known_key,
            self.pattern_rsync_aws_token,
            self.pattern_rsync_sct_dir,
        )
        return expected

    def not_expected(self, runner: bool):
        """Return patterns hydra.sh must not print: hydra-only args, and runner sync steps without a runner."""
        # Hydra arguments should not leak
        not_expected = ("--dry-run-hydra", "--execute-on-runner")
        if not runner:
            # No sync if no runner is used
            return not_expected + (
                self.pattern_remove_known_key,
                "rsync -ar -e ssh -o StrictHostKeyChecking=no --delete ",
            )

        return not_expected

    @cached_property
    def pattern_remove_known_key(self):
        """The ssh-keygen command that drops the runner's stale host key."""
        return 'ssh-keygen -R "1.1.1.1" || true'

    @cached_property
    def pattern_rsync_aws_token(self):
        """The rsync command that copies ~/.aws to the runner."""
        return "rsync -ar -e 'ssh -o StrictHostKeyChecking=no' --delete ~/.aws ubuntu@1.1.1.1:/home/ubuntu/"

    @cached_property
    def pattern_rsync_sct_dir(self):
        """The rsync command that copies the SCT checkout to the runner."""
        return (
            f"rsync -ar -e 'ssh -o StrictHostKeyChecking=no' --delete {self.sct_base_path} ubuntu@1.1.1.1:/home/ubuntu/"
        )

    @cached_property
    def step_name_prefix(self):
        """Test case name prefix built from backend, runner and aws_creds."""
        return f"{self.backend}_{self.runner}_{self.aws_creds}"

    @cached_property
    def show_conf_cmd(self):
        """Hydra command for the output-conf pipeline step."""
        return f"output-conf -b {self.backend}"

    @cached_property
    def create_runner_cmd(self):
        """Hydra command for the create-runner-instance pipeline step."""
        return (
            f"create-runner-instance --cloud-provider {self.backend} --region eu-north-1 --availability-zone a "
            f"--test-id {self.test_id} --duration 465"
        )

    @cached_property
    def run_test_cmd(self):
        """Hydra command for the run-test step, with --execute-on-runner when a runner is used."""
        # Command line of the hydra it self
        if self.runner:
            return f"{self.runner_arg}{self.run_test_cmd_docker}"
        return self.run_test_cmd_docker

    @cached_property
    def run_test_cmd_docker(self):
        """The run-test command as it must appear inside the docker container."""
        # Command line that should be run in the docker
        return f"run-test longevity_test.LongevityTest.test_custom_time --backend {self.backend}"

    @cached_property
    def collect_logs_cmd(self):
        """Hydra command for the collect-logs step, with --execute-on-runner when a runner is used."""
        # Command line of the hydra it self
        if self.runner:
            return f"{self.runner_arg}{self.collect_logs_cmd_docker}"
        return self.collect_logs_cmd_docker

    @cached_property
    def collect_logs_cmd_docker(self):
        """The collect-logs command as it must appear inside the docker container."""
        # Command line that should be run in the docker
        return "collect-logs"

    @cached_property
    def clean_resources_cmd(self):
        """Hydra command for the clean-resources step, with --execute-on-runner when a runner is used."""
        # Command line of the hydra it self
        if self.runner:
            return f"{self.runner_arg}{self.clean_resources_cmd_docker}"
        return self.clean_resources_cmd_docker

    @cached_property
    def clean_resources_cmd_docker(self):
        """The clean-resources command as it must appear inside the docker container."""
        # Command line that should be run in the docker
        return f"clean-resources --post-behavior --test-id {self.test_id}"

    @cached_property
    def clean_runner_instances_cmd(self):
        """Hydra command for clean-runner-instances, with --execute-on-runner when a runner is used."""
        if self.runner:
            return f"{self.runner_arg}{self.clean_runner_instances_cmd_docker}"
        return self.clean_runner_instances_cmd_docker

    @cached_property
    def clean_runner_instances_cmd_docker(self):
        """The clean-runner-instances command as it must appear inside the docker container."""
        return f"clean-runner-instances --test-id {self.test_id} --backend {self.backend}"

    @cached_property
    def send_email_cmd(self):
        """Hydra command for the send-email step, with --execute-on-runner when a runner is used."""
        # Command line of the hydra it self
        if self.runner:
            return f"{self.runner_arg}{self.send_email_cmd_docker}"
        return self.send_email_cmd_docker

    @cached_property
    def send_email_cmd_docker(self):
        """The send-email command as it must appear inside the docker container."""
        # Command line that should be run in the docker
        return "send-email --test-status SUCCESS --start-time 1627268929 --email-recipients qa@scylladb.com"

    @property
    def test_home_dir(self) -> str:
        """HOME directory of the current test case: the temp dir plus its postfix."""
        return os.path.join(self.home_dir, self.home_dir_postfix)

    @cached_property
    def is_gce_or_gke(self) -> bool:
        """True when the backend is a GCE or GKE one."""
        return "gce" in self.backend or "gke" in self.backend

    @property
    def get_longevity_env(self) -> Dict[str, str]:
        """Env vars a Jenkins longevity job passes to hydra.sh."""
        longevity_end = {
            "SCT_TEST_ID": self.test_id,
            "HOME": self.test_home_dir,
            "USER": "root",
            "BUILD_TAG": "1234",
            "SCT_CLUSTER_BACKEND": self.backend,
            "SCT_CONFIG_FILES": '["/jenkins/slave/workspace/siren-tests/longevity-tests/cloud-longevity-small-data-'
            'set-1h-gcp/siren-tests/sct_plugin/configurations/scylla_cloud_nemesis_small_set.yaml"]',
        }
        return longevity_end

    @property
    def before_runner_not_expected(self):
        """Unexpected patterns for steps that run before the runner exists (local execution)."""
        # All steps before runner is created should not have runner related steps
        return self.not_expected(runner=False)

    @property
    def before_runner_expected(self):
        """Expected patterns for steps that run before the runner exists (local execution)."""
        # All steps before runner is created should not have runner related steps
        return self.expected(runner=False)

    @property
    def before_runner_docker_run_prefix(self):
        """The local `docker run` prefix used by steps before the runner exists."""
        # All steps before runner is created do not have runner parameter
        return self.docker_run_prefix(runner=False)

    @property
    def after_runner_not_expected(self):
        """Unexpected patterns for steps that run after the runner is created."""
        # All steps before runner is created should not have runner related steps
        return self.not_expected(runner=self.runner)

    @property
    def after_runner_expected(self):
        """Expected patterns for steps that run after the runner is created."""
        # All steps before runner is created should not have runner related steps
        return self.expected(runner=self.runner)

    @property
    def after_runner_docker_run_prefix(self):
        """The `docker run` prefix, local or remote, used by steps after the runner is created."""
        # All steps before runner is created do not have runner parameter
        return self.docker_run_prefix(runner=self.runner)

    @property
    def test_tmp_dir(self) -> HydraTestCaseTmpDir:
        """Temporary HOME context for the current test case."""
        return HydraTestCaseTmpDir(home_dir=self.test_home_dir, aws_creds=self.aws_creds)

    @property
    def test_case_show_conf(self):
        """Case for output-conf: runs locally in docker without runner steps."""
        self.set_test_home_dir_postfix("show_conf")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_show_conf",
            cmd=self.show_conf_cmd,
            expected=[
                *self.before_runner_expected,
                re.compile(f"{self.before_runner_docker_run_prefix} eval './sct.py  {self.show_conf_cmd}'"),
            ],
            not_expected=[*self.before_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def test_case_create_runner(self):
        """Case for create-runner-instance: runs locally in docker without runner steps."""
        self.set_test_home_dir_postfix("create_runner")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_create_runner",
            cmd=self.create_runner_cmd,
            expected=[
                *self.before_runner_expected,
                re.compile(f"{self.before_runner_docker_run_prefix} eval './sct.py  {self.create_runner_cmd}'"),
            ],
            not_expected=[*self.before_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def test_case_run_test(self):
        """Case for run-test: runs in docker on the runner when one is used."""
        self.set_test_home_dir_postfix("run_test")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_run_test",
            cmd=self.run_test_cmd,
            expected=[
                *self.after_runner_expected,
                re.compile(f"{self.after_runner_docker_run_prefix} eval './sct.py  {self.run_test_cmd_docker}'"),
            ],
            not_expected=[*self.after_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def test_case_collect_logs(self):
        """Case for collect-logs: runs in docker on the runner when one is used."""
        self.set_test_home_dir_postfix("collect_logs")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_collect_logs",
            cmd=self.collect_logs_cmd,
            expected=[
                *self.after_runner_expected,
                re.compile(f"{self.after_runner_docker_run_prefix} eval './sct.py  {self.collect_logs_cmd_docker}'"),
            ],
            not_expected=[*self.after_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def test_case_clean_resources(self):
        """Case for clean-resources: runs in docker on the runner when one is used."""
        self.set_test_home_dir_postfix("clean_resources")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_clean_resources",
            cmd=self.clean_resources_cmd,
            expected=[
                *self.after_runner_expected,
                re.compile(f"{self.after_runner_docker_run_prefix} eval './sct.py  {self.clean_resources_cmd_docker}'"),
            ],
            not_expected=[*self.after_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def test_case_clean_runner_instances(self):
        """Case for clean-runner-instances: runs in docker on the runner when one is used."""
        self.set_test_home_dir_postfix("clean_runner_instances")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_clean_runner_instances",
            cmd=self.clean_runner_instances_cmd,
            expected=[
                *self.after_runner_expected,
                re.compile(
                    f"{self.after_runner_docker_run_prefix} eval './sct.py  {self.clean_runner_instances_cmd_docker}'"
                ),
            ],
            not_expected=[*self.after_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def test_case_send_email(self):
        """Case for send-email: runs in docker on the runner when one is used."""
        self.set_test_home_dir_postfix("send_email")
        return HydraTestCaseParams(
            name=f"{self.step_name_prefix}_send_email",
            cmd=self.send_email_cmd,
            expected=[
                *self.after_runner_expected,
                re.compile(f"{self.after_runner_docker_run_prefix} eval './sct.py  {self.send_email_cmd_docker}'"),
            ],
            not_expected=[*self.after_runner_not_expected],
            return_code=0,
            env=self.get_longevity_env,
        ), self.test_tmp_dir

    @property
    def hydra_test_cases(self) -> Iterable[Tuple[HydraTestCaseParams, HydraTestCaseTmpDir]]:
        """Creates list of test case parameters that represent steps in longevity pipeline steps"""
        return (
            self.test_case_show_conf,
            self.test_case_create_runner,
            self.test_case_run_test,
            self.test_case_collect_logs,
            self.test_case_clean_resources,
            self.test_case_clean_runner_instances,
        )


STUB_DOCKER_SCRIPT = """#!/usr/bin/env bash
case "$1" in
    images) echo "stub-image-id" ;;
    pull) echo "stub: pull skipped, no real registry access in unit tests" ;;
    --help) echo "stub docker cli" ;;
    *) exit 0 ;;
esac
"""


class TestHydraSh:
    """Dry-runs docker/env/hydra.sh for each longevity pipeline step and checks the commands it prints."""

    cmd_runner = LocalCmdRunner()

    @pytest.fixture(scope="class")
    def stub_docker_bin_dir(self, tmp_path_factory):
        """Provide a PATH dir with a stub `docker` that answers images/pull instantly."""
        # hydra.sh calls `docker images`/`docker pull` for real even with --dry-run-hydra (only the
        # final `docker run` is echoed instead of executed), which hits the network and dominates the
        # runtime of this file. Stub `docker` on PATH so those two calls return instantly.
        bin_dir = tmp_path_factory.mktemp("stub_docker_bin")
        docker_stub_path = bin_dir / "docker"
        docker_stub_path.write_text(STUB_DOCKER_SCRIPT, encoding="utf-8")
        docker_stub_path.chmod(0o755)
        return str(bin_dir)

    @pytest.fixture(autouse=True)
    def fixture_env(self, monkeypatch, stub_docker_bin_dir):
        """Drop SCT_/AWS_/GOOGLE_ env vars and put the docker stub first on PATH."""
        self.monkeypatch = monkeypatch

        for name in os.environ:
            if any(name.startswith(prefix) for prefix in ["SCT_", "AWS_", "GOOGLE_"]):
                self.monkeypatch.delenv(name)

        self.monkeypatch.setenv("PATH", stub_docker_bin_dir + os.pathsep + os.environ["PATH"])

    def prepare_environment(self, env):
        """Set the given env vars for the current test."""
        for name, value in env.items():
            self.monkeypatch.setenv(name, value)

    @staticmethod
    def validate_result(
        result,
        expected_status: int,
        expected: Sequence[Union[str, re.Pattern]],
        not_expected: Sequence[Union[str, re.Pattern]],
    ):
        """Return error messages for a wrong return code, missing expected or present unexpected patterns."""
        errors = []
        if expected_status is not None:
            if result.return_code != expected_status:
                errors.append(f"Returned status {result.return_code}, while expected {expected_status}")

        for pattern_expected in expected:
            if isinstance(pattern_expected, re.Pattern):
                if not pattern_expected.search(result.stdout):
                    errors.append(f"Can't find regex {pattern_expected.pattern}")
            elif isinstance(pattern_expected, str):
                if pattern_expected not in result.stdout:
                    errors.append(f"Can't find {pattern_expected}")

        for pattern_not_expected in not_expected:
            if isinstance(pattern_not_expected, re.Pattern):
                if pattern_not_expected.search(result.stdout):
                    errors.append(f"Found pattern that should not be there: {pattern_not_expected}")
            elif isinstance(pattern_not_expected, str):
                if pattern_not_expected in result.stdout:
                    errors.append(f"Found pattern that should not be there: {pattern_not_expected}")
        return errors

    @parameterized.expand(
        LongevityPipelineTest(backend="aws", runner=False, aws_creds=True).hydra_test_cases
        + LongevityPipelineTest(backend="aws", runner=True, aws_creds=True).hydra_test_cases
        + LongevityPipelineTest(backend="gce", runner=False, aws_creds=True).hydra_test_cases
        + LongevityPipelineTest(backend="gce", runner=True, aws_creds=True).hydra_test_cases
        + LongevityPipelineTest(backend="gce-siren", runner=False, aws_creds=True).hydra_test_cases
        + LongevityPipelineTest(backend="gce-siren", runner=True, aws_creds=True).hydra_test_cases
    )
    def test_run_test(self, test_case_params: HydraTestCaseParams, tmp_dir: HydraTestCaseTmpDir):
        """Each pipeline step's hydra.sh dry run prints the expected docker/rsync commands and exits as expected."""
        with tmp_dir:
            cmd, expected, not_expected, expected_status, env = test_case_params.as_tuple
            self.prepare_environment(env)
            result = self.cmd_runner.run(
                sct_abs_path("docker/env/hydra.sh") + " --dry-run-hydra " + cmd, ignore_status=True
            )
            errors = self.validate_result(
                result=result,
                expected_status=expected_status,
                expected=expected,
                not_expected=not_expected,
            )

        assert not errors, f"Case: {cmd}\nReturned:\n{result}\nFound following errors:\n" + ("\n".join(errors))

    @pytest.mark.parametrize(("hydra_pull", "message"), [("", "Pull version"), ("missing", "in local cache")])
    def test_build_server_pulls_unless_pull_missing(self, hydra_pull, message):
        """A build server pulls the image on every call, unless HYDRA_PULL=missing and the image is cached."""
        self.prepare_environment({"BUILD_TAG": "1234", "HYDRA_PULL": hydra_pull})

        result = self.cmd_runner.run(
            sct_abs_path("docker/env/hydra.sh") + " --dry-run-hydra --help", ignore_status=True
        )

        assert message in result.stdout


def run_hydra_runner_id(tmp_path, failures: int, output: str = "1000 4 27 999") -> subprocess.CompletedProcess:
    """Run hydra.sh's runner_id() against a fake runner whose first `failures` calls are refused."""
    hydra_sh = Path(sct_abs_path("docker/env/hydra.sh")).read_text(encoding="utf-8")
    runner_id_func = re.search(r"^function runner_id \(\) \{\n.*?^\}\n", hydra_sh, re.MULTILINE | re.DOTALL).group(0)
    fake_runner = tmp_path / "fake_runner"
    fake_runner.write_text(
        dedent(f"""\
            #!/usr/bin/env bash
            calls=$(( $(cat {tmp_path}/calls 2>/dev/null || echo 0) + 1 ))
            echo $calls > {tmp_path}/calls
            if [[ $calls -le {failures} ]]; then echo "Permission denied (publickey)." >&2; exit 255; fi
            echo "{output}"
        """),
        encoding="utf-8",
    )
    fake_runner.chmod(0o755)
    script = f"sleep() {{ :; }}\n{runner_id_func}\nRUNNER_CMD={fake_runner}\nrunner_id -G"
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=False)


@pytest.mark.parametrize("failures", [0, 1, 4])
def test_runner_id_retries_refused_ssh(tmp_path, failures):
    """runner_id() returns the ids once the runner accepts the SSH connection."""
    result = run_hydra_runner_id(tmp_path, failures=failures)
    assert result.returncode == 0, result.stderr
    assert result.stdout == "1000 4 27 999\n"
    assert result.stderr.count("retrying") == failures


def test_runner_id_fails_after_all_attempts(tmp_path):
    """runner_id() fails instead of returning an empty group list."""
    result = run_hydra_runner_id(tmp_path, failures=5)
    assert result.returncode == 1
    assert result.stdout == ""
    assert "after 5 attempts" in result.stderr


def test_runner_id_rejects_empty_output(tmp_path):
    """An `id` call that succeeds with no output is treated as a failure."""
    result = run_hydra_runner_id(tmp_path, failures=0, output="")
    assert result.returncode == 1
