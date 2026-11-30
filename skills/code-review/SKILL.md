---
name: code-review
description: >-
  Reviews SCT pull requests for correctness and SCT conventions. Use when
  reviewing a PR or a diff, a method signature change (override
  compatibility), imports, backend impact and provision labels, the
  trigger-matrix arch after a DB instance type change, per-node loops in
  cluster setup or teardown, or cross-test state leaks in unit tests and
  new process-wide state in `sdcm/`.
---

# Code Review for SCT

Review SCT pull requests for correctness, safety, and convention compliance.

[REVIEW.md](../../REVIEW.md) at the repository root is the short review guide for people and agents.
This skill holds the detailed checks behind its three passes. The standards are indexed in
[docs/INDEX.md](../../docs/INDEX.md).

## Essential Principles

### Override Safety Is the Highest-Priority Check

**When a method signature changes on a base class, every subclass override MUST be updated.**

SCT uses deep class hierarchies (e.g., `BaseCluster` -> `AWSCluster` -> `MonitorSetEKS`). A signature change in a parent class that isn't propagated to all overrides causes a runtime `TypeError` — invisible to linting, invisible in the diff, caught only in production. This is the single most dangerous class of bug in SCT because it passes all static checks and all existing tests.

Real incident: PR #13445 added `ami_id` to `AWSCluster._create_instances()` but missed `MonitorSetEKS._create_instances()` in `cluster_k8s/eks.py`. The bug survived multiple review rounds and broke EKS monitor provisioning at runtime (PR #14113 fixed it).

**Why this must be check #1**: LLMs process diffs, not the full class hierarchy. Without explicit instruction to search for overrides outside the diff, no reviewer — human or AI — will find them.

### Look Beyond the Diff

**The diff shows what changed, not what broke.**

Many SCT bugs come from code that was NOT modified but should have been. When reviewing:
- A method signature change -> search for ALL overrides
- A new parameter threaded through a call chain -> verify every link in the chain
- A configuration option added -> check `defaults/` for missing default values
- A backend-specific change -> check if other backends need the same change

### Convention Violations Are Bugs

**SCT enforces strict conventions because inconsistency causes real failures in a multi-backend test framework.**

Import ordering, error handling patterns, test style — these aren't style preferences. Inline imports cause circular dependency failures in production. `unittest.TestCase` breaks pytest fixture injection. Wrong provision labels mean backend regressions go untested.

### Review What's Missing, Not Just What's Present

**The most valuable review comment is about code that should exist but doesn't.**

Ask: Is there a test for this change? Is there a default value for this config option? Are there other backends that need the same fix? Is the docstring updated? Missing code is harder to spot than wrong code, and it's where AI reviewers add the most value.

## When to Use

- Reviewing a PR diff for SCT repository
- Checking whether a method signature change breaks subclass overrides
- Verifying import conventions in new or modified Python files
- Assessing backend impact of infrastructure code changes
- Evaluating whether a PR needs provision test labels
- Checking for missing tests, missing defaults, or missing docstrings
- Reviewing nemesis operations or cluster configuration changes
- Spotting loops that do SSH, cloud-API, or HTTP work on one node at a time

## When NOT to Use

- Writing new code from scratch (use relevant implementation skills)
- Writing unit tests (use `writing-unit-tests` skill)
- Writing integration tests (use `writing-integration-tests` skill)
- Creating plans (use `writing-intents`, `writing-specs`, then `writing-plans`)
- Fixing backport conflicts (use `fix-backport-conflicts` skill)

## Review Checks (Quick Reference)

Detailed checklist with examples in [review-checklist.md](references/review-checklist.md).
Real incident catalog in [common-issues.md](references/common-issues.md).

**Order**: run Check 1 first — a missing override parameter is blocking, so report it before anything
else. Then run only the checks whose **Trigger** matches the diff; most PRs hit three or four of them.

### Check 1: Override & Inheritance Safety

**Trigger**: Any PR that adds, removes, or changes parameters on a method definition.

1. Search for ALL overrides: `grep -rn "def <method_name>" sdcm/ unit_tests/`
2. For each override NOT in the diff -> **FLAG as potential breakage**
3. Verify new params are accepted AND forwarded to `super()`
4. Check test stubs in `unit_tests/` that mock or override the same method

**High-risk polymorphic methods** (sorted by override count):

| Method | Overrides | Key files to check |
|---|---|---|
| `add_nodes` | 18+ | All `cluster_*.py`, `cluster_k8s/`, `unit_tests/` stubs |
| `_create_instances` | 5+ | `cluster_aws.py`, `cluster_gce.py`, `cluster_azure.py`, `cluster_oci.py`, `cluster_k8s/eks.py` |
| `_create_on_demand_instances` | 2+ | `cluster_aws.py` subclasses |
| `_create_spot_instances` | 2+ | `cluster_aws.py` subclasses |
| `wait_for_init` | 5+ | All backend cluster files |
| `destroy` | 5+ | All backend cluster and node files |

### Check 2: Import Conventions

**Trigger**: Any new or modified `import` statement.

- All imports at top of file, never inside functions
- Three groups separated by blank lines: stdlib, third-party, internal
- Alphabetically sorted within each group
- Only exception: cyclic dependency with explanatory comment

### Check 3: Circular Import Prevention

**Trigger**: Any PR that adds new `import` statements between `sdcm/` subpackages, or modifies `__init__.py` files.

Circular imports in SCT cause hard-to-diagnose `ImportError` or `AttributeError` at module load time. They are invisible to linting and only surface at runtime.

**Detection patterns:**
1. Module A imports from module B's `__init__.py`, and B (transitively) imports from A
2. `__init__.py` files that re-export symbols from submodules — importing the package triggers all submodule imports
3. Inline/deferred imports with comments like `# avoid circular import` — these are workarounds, not fixes

**What to flag:**
- New imports added to `__init__.py` files (especially in packages like `sdcm/monitorstack/`, `sdcm/sct_events/`, `sdcm/utils/`)
- New cross-package imports between modules that are known to have tight coupling (e.g., `logcollector` ↔ `monitorstack`, `cluster` ↔ `provision`)
- Deferred imports introduced as a "fix" — the real fix is restructuring the dependency graph

**Resolution approach:**
- Extract shared constants/types into a leaf module (e.g., `constants.py`)
- Move functions that create the cycle into a separate submodule
- Keep `__init__.py` empty — callers import directly from submodules
- Verify with: `python -c "from sdcm.<module> import <symbol>"` for both sides of the cycle

Real incident: `sdcm/monitorstack/__init__.py` imported `logcollector` for verify functions, while `logcollector` imported `sdcm.monitorstack.ui` — triggering `__init__.py` and creating a cycle. Fixed by splitting into `constants.py`, `verify.py`, `restore.py` with empty `__init__.py`.

### Check 4: Error Handling

**Trigger**: Any `try/except`, `raise`, or error handling code.

- No empty `catch(e) {}` or bare `except: pass`
- Use `silence()` context manager over bare try/except where appropriate
- Custom exceptions should subclass appropriate SCT base exceptions
- Error messages should include enough context for debugging

### Check 5: Test Coverage

**Trigger**: Any non-trivial code change.

- New public functions/methods should have corresponding tests in `unit_tests/`
- Tests must use pytest style, not `unittest.TestCase`
- Tests must use fixtures, not `setUp`/`tearDown`
- Parametrize when testing multiple input variations
- For a diff under `unit_tests/unit/`, go through the Success Criteria in `skills/writing-unit-tests/SKILL.md`. It is the one-line form of every unit test rule, and each item names the `UT-n` rule to cite in the finding. Tests under `unit_tests/integration/` or marked `@pytest.mark.integration` follow `skills/writing-integration-tests/SKILL.md` instead

### Check 6: Configuration Changes

**Trigger**: Any change to `sdcm/sct_config.py` or config-related files.

- New config options MUST have defaults in `defaults/test_default.yaml` or backend-specific files
- Config parameter must have proper type, description, and example
- Pre-commit hook updates `docs/configuration_options.md` automatically

### Check 7: Backend Impact

**Trigger**: Any change to files in `sdcm/cluster_*.py`, `sdcm/provision/`, or `sdcm/utils/*_utils.py`.

- Verify the correct provision test labels are requested
- Check if the same change is needed for other backends
- Backend file -> label mapping in [review-checklist.md](references/review-checklist.md)

### Check 8: Commit Message Format

**Trigger**: Every PR.

- Conventional Commits format: `type(scope): subject`
- Valid types: `ci`, `docs`, `feature`, `fix`, `improvement`, `perf`, `refactor`, `revert`, `style`, `test`, `unit-test`, `build`, `chore`
- Scope minimum 3 chars, subject 10-120 chars, body minimum 30 chars
- A bug fix states its root cause in the commit body and the PR description: the mechanism, the code path, and the evidence
- A test-isolation fix names the state that leaked, and the test that failed because of it when one failed

### Check 9: HTTP Resilience & Retry Patterns

**Trigger**: PR touches files with `curl`, `requests.get`, `requests.post`, or `remoter.run("curl`.

- `curl` goes through `curl_with_retry()` (`sdcm/utils/curl.py`) — including inside `shell_script_cmd(f"""...""")` blocks, where it is easy to miss
- No bare `--retry-all-errors` literal (breaks curl < 7.71) — use the `RETRY_ALL_ERRORS_PROBE`
- `requests` calls use a `Session` with `HTTPAdapter(max_retries=Retry(...))`, as in `sdcm/rest/rest_client.py`
- Full rules: [review-checklist.md](references/review-checklist.md#http-resilience--retry-patterns-skillmd-check-9) and [docs/http-retry-conventions.md](../../docs/http-retry-conventions.md)

### Check 10: DB Instance Type vs. Trigger-Matrix Arch

**Trigger**: PR changes `instance_type_db`, `sizing_db` (or its `arch`) in a `test-cases/` or `configurations/` file, or the test config list of a jenkinsfile — including backports to `branch-*`.

- Follow the change to the job's entries in `configurations/triggers/*.yaml`; if the DB arch changes, the entry's `arch` must change for the releases this branch serves
- Verify with `uv run sct.py trigger-matrix-audit --remote upstream`
- How to split an entry by release: [review-checklist.md](references/review-checklist.md#trigger-matrix-arch-skillmd-check-10)

### Check 11: Spec Compliance

**Trigger**: PR adds or changes files under `docs/plans/`, or its description links a flow directory `docs/plans/<feature>/<change>/`.

- Read the `intent.md`, `spec.md`, and `plan.md` that exist. Each one is optional. The flow is described in [docs/development-flow.md](../../docs/development-flow.md)
- When `spec.md` exists:
  - The change stays inside the design, the constraints, and the decisions, and keeps each contract the spec names
  - The change builds nothing that the spec does not design. Each design change in the range updates the spec
  - No `(open)` line remains in the spec's `Decisions` section
  - The last PR of the change sets the spec's `Status` line to `built`. A change that replaces an older design sets `superseded` in the older spec
- When only `intent.md` exists, the change solves the problem it states and stays out of its `Out of scope` section
- When `plan.md` exists, every box is checked, or the PR description tells why a box stays open
- The flow is optional: a PR without a flow directory is not a finding
- A PR that adds a new plan in an older format is a finding: a new 7-section plan with frontmatter, a new row in `docs/plans/MASTER.md` or entry in `docs/plans/progress.json`, or a new file in `docs/plans/mini-plans/`. Ask for an `intent.md` and a `spec.md` in `docs/plans/<feature>/<change>/` instead. Status updates of existing plans are fine

### Check 12: Serial Per-Node Blocking I/O

**Trigger**: PR adds or changes a loop over the nodes of a cluster (`for node in self.nodes`, `node_list`, the
created `instances`, a comprehension over nodes) whose body blocks on the node, directly or one call down: SSH
(`node.remoter.run/sudo/stop`, `remote_scylla_yaml()`, `node.init()`), a cloud API call (`node.destroy()`, tagging),
an HTTP or CQL request, log or coredump collection and upload, or `wait.wait_for(...)` polling. It also fires when
the PR adds such a call to an existing loop, or to a function that a node loop calls. It weighs most on
setup paths (`add_nodes`, `_create_node`, `wait_for_init`, `sdcm/provision/`, `sdcm/sct_provision/`) and teardown
paths (`tearDown`, `stop_resources*`, `clean_resources`, `destroy()`, `get_backtraces`, `resources_cleanup.py`).

- The loop costs N × the per-node time, and a `wait_for` loop costs up to N × its timeout. On a 100-node cluster
  one loop costs an hour of setup or teardown. No linter and no unit test sees it
- Independent iterations → flag the loop and ask for `ParallelObject`. Some loops must stay serial (seed first,
  rolling restarts, steps that keep quorum, one topology change at a time); ask for a one-line comment that says why
- A parallel version must keep the timeouts, the error behavior, and the node order. The helpers have traps:
  the default `timeout=6` of `ParallelObject` (a timeout cancels the nodes still queued), `num_workers=0` on an
  empty cluster, and the worker cap of `run_func_parallel`
- Detail, the known instances, and the traps: [serial-node-loops.md](references/serial-node-loops.md)

### Check 13: Cross-Test State Leaks

**Trigger**: PR changes a test, a fixture, or a `conftest.py` under `unit_tests/`, or adds state under `sdcm/` that
lives between tests: a module-level or class-level mutable container, a write to `os.environ`, a `Singleton`, a cache, or a class
that stores the caller's `dict` or `list`.

- [ ] For each changed test and fixture: what does it create or change that outlives the test, and what restores it?
- [ ] Does a fixture of `unit_tests/unit/conftest.py` restore it? The list is in
  [test-isolation.md](references/test-isolation.md#what-the-unit-conftest-restores)
- [ ] Everything else the test restores itself, even when it fails (`monkeypatch`, `patch`, cleanup after `yield`,
  a finalizer): other class attributes and module globals, import-time statements, `module` and `session` fixtures,
  state inside a singleton that existed before the test, logging, and all state in `unit_tests/integration/`
- [ ] Is each thread, runner, pinger, or executor that it starts stopped?
- [ ] Does it use a fixed path outside `tmp_path`, a fixed port, or a fixed name that two xdist workers share?
- [ ] Does it read what another test of the module created, or clear shared state it does not own, such as the whole
  `Singleton` registry?
- [ ] For new state in `sdcm/` that lives between tests: which fixture resets it? A list that an instance created for each test holds needs none

A traced leak with a test that fails because of it is 🚫. A traced leak with no victim today is 🔧. One that you did not
prove is ❓, and names the state and the test that could see it.
The full list of state, the commands that prove a leak, and the known incidents: [test-isolation.md](references/test-isolation.md)

## Reference Index

| File | Content |
|------|---------|
| [review-checklist.md](references/review-checklist.md) | Full review checklist with per-check details and examples |
| [common-issues.md](references/common-issues.md) | Catalog of real incidents with root cause analysis and prevention |
| [serial-node-loops.md](references/serial-node-loops.md) | Check 12: serial per-node loops, the `ParallelObject` traps, and the known instances |
| [test-isolation.md](references/test-isolation.md) | Check 13: cross-test state leaks in unit tests and the known incidents |
| [writing-review-comments.md](references/writing-review-comments.md) | Severity tags, comment layout, and the review summary |

| Workflow | Purpose |
|----------|---------|
| [review-a-pr.md](workflows/review-a-pr.md) | Step-by-step process for reviewing an SCT pull request |

## Success Criteria

A complete code review:

- [ ] Override safety checked — all method signature changes verified against subclass overrides
- [ ] Import conventions verified — no inline imports, correct grouping
- [ ] Circular imports checked — no new cycles introduced, no deferred import workarounds
- [ ] Error handling reviewed — no empty catches, appropriate patterns used
- [ ] Test coverage assessed — new logic has corresponding tests
- [ ] Configuration defaults verified — new options have defaults
- [ ] Backend impact evaluated — correct provision labels requested
- [ ] Commit message validated — Conventional Commits format followed
- [ ] Missing code identified — defaults, docstrings, tests, other backends
- [ ] HTTP resilience verified — no bare curl or requests calls without retry
- [ ] Trigger-matrix arch checked — DB instance/arch changes are reflected in `configurations/triggers/*.yaml`
- [ ] Spec compliance checked — when the PR carries a flow directory, the change matches its `spec.md`
- [ ] Per-node loops checked — independent blocking I/O over the nodes, on setup or teardown paths, runs in parallel, or a comment says why it stays serial
- [ ] Test isolation checked — each change a unit test makes to shared state is restored, by the unit conftest or by the test, everything it starts is stopped, and new process-wide state in `sdcm/` has a fixture that resets it
- [ ] Each finding proven, or tagged ❓ question
- [ ] One review posted, with inline comments and the outcome of each `REVIEW.md` pass
