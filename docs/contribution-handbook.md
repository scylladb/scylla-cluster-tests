# Contribution Handbook

Guidelines for contributing to and maintaining SCT — governance, roles, code
review, branches and backports, CI/CD, and security. The intended audience is
everyone who contributes to the project, not only maintainers.
Inspired by handbooks from the Linux kernel, Kubernetes, CPython,
CNCF projects, and GitHub's Open Source Guides.

## 1. Governance and Roles

### 1.1 Roles and Responsibilities

The project defines the following roles with distinct responsibilities.

**Contributor** — anyone who submits patches, reports bugs, reviews pull requests,
or participates in discussions. Contributors are expected to:
- Verify that tests pass and new code has adequate coverage
- Check for security concerns (injection, credential leaks, OWASP top 10)
- Ensure code follows SCT conventions — see [`AGENTS.md`](../AGENTS.md) for code
  style guidelines, import rules, pytest conventions, and documentation standards
- Leave constructive feedback — explain *why*, not just *what* to change
- Run pre-commit checks before submitting — see
  [`docs/install-local-env.md`](install-local-env.md) for local setup

No special access is required; contributions and reviews go through the standard
PR process. AI agents (Claude via `@claude`, Copilot) can be used to assist with
code changes, reviews, and backport conflict resolution — see section 4.3 for
details. AI-generated contributions are held to the same quality and security
standards as human contributions.

**Maintainer** — contributors who also have merge authority and own the long-term
health of their area. Maintainers are expected to:
- Merge PRs that meet review and CI criteria
- Triage and prioritize issues in their area
- Participate in release planning and backport decisions — see the
  [`fix-backport-conflicts`](../skills/fix-backport-conflicts/SKILL.md) skill for
  the backport workflow
- Mentor new contributors
- Keep documentation and test configurations up to date — see
  [`docs/sct-configuration.md`](sct-configuration.md) for the configuration system
- Attend regular sync meetings or communicate async status updates

**Project lead** — the maintainer responsible for the overall direction of the
project. The project lead makes the final call when consensus cannot be reached
(see sections 1.3 and 1.6) and drives succession planning decisions.

Each role carries obligations, not just permissions. Having merge access without
actively reviewing and triaging is not maintainership — it is dormant access that
should be re-evaluated (see Succession Planning below).

### 1.2 How to Become a Maintainer

Everyone who contributes — patches, bug reports, reviews, discussions — is a
contributor. No special status or access is required, and there is no
intermediate level between contributor and maintainer.

Maintainership is earned through sustained contributions, demonstrated review
quality, and broad knowledge of the area, and is granted by nomination and
approval of the existing maintainers. Maintainers gain merge access, release
authority, and CI/CD configuration access.

**Nomination process (suggested, to be agreed upon by the team):**
1. An existing maintainer nominates the candidate with a summary of contributions
2. Other maintainers in the area review the nomination (minimum 2 approvals, no vetoes)
3. Upon approval, access is granted and the candidate is added to team lists

<!-- TODO: document the nomination process in more detail (where it happens, template, examples) -->

### 1.3 Decision-Making Process

Technical decisions follow a tiered approach based on impact:

**Low impact** (bug fixes, small refactors, test additions) — a single reviewer
approval is sufficient. Once approved, any maintainer can merge — including the
author, if they are a maintainer. Authors do not merge their own PRs before
someone else has reviewed them, except in emergencies (e.g., CI is broken for
everyone).

**Medium impact** (new features, API changes, configuration additions, new test
categories) — requires review from at least two people, including one maintainer
of the affected area. Discussion happens on the PR itself. For adding new
configuration options, see [`docs/sct-configuration.md`](sct-configuration.md).

**High impact** (architectural changes, new backends, framework-wide refactors,
dependency upgrades, deprecations) — requires an implementation plan posted as a
PR for review. The plan must be approved by at least two maintainers before
implementation begins. See [`docs/plans/INSTRUCTIONS.md`](plans/INSTRUCTIONS.md)
for the plan format and the [`writing-plans`](../skills/writing-plans/SKILL.md)
skill for guidance. If consensus cannot be reached, the project lead makes the
final call.

**Principles:**
- Prefer consensus over voting — most decisions should converge through discussion
- Decisions are documented in the PR or plan that implements them, not in side channels
- "Silence is not consent" — explicitly confirm agreement for high-impact decisions
- Reversible decisions can move faster; irreversible ones (public APIs, data formats) need more scrutiny

### 1.4 Code Ownership

Request reviews manually: pick the maintainers who know the touched code, from
the git history of the files, and add them as reviewers on the PR.
Ownership follows expertise: the people who wrote and maintain an area review
its PRs and decide its technical direction, within the project's overall
architecture.

Jenkins CI for PRs ([`Jenkinsfile`](../Jenkinsfile), see section 4.1) warrants
a reviewer familiar with the pipeline: changes there affect everyone.

### 1.5 Succession Planning

Maintainers step down, change roles, or become inactive. The project must handle
these transitions gracefully to avoid stalled reviews, abandoned areas, and bus-factor
risks.

**Stepping down:**
- When a maintainer steps down or becomes inactive, merge access is removed

**Planned transitions:**
- Knowledge transfer includes: undocumented context, ongoing work, known technical debt
- A transition period with overlapping access is recommended

**Bus-factor mitigation:**
- Every area should have at least 2 maintainers who know it
- Critical areas (CI/CD, configuration, core cluster code) should have 3+ maintainers
- Regularly review single-maintainer areas and prioritize finding co-maintainers

### 1.6 Conflict Resolution

Disagreements are normal and healthy. The project uses a structured escalation path
to resolve them without damaging relationships.

<!-- TODO: document a Code of Conduct or link to one -->

**Red flag / coffee break** — at any point, any participant can raise a "red flag"
to signal that a discussion has become heated or is going in circles. The
discussion pauses (a "coffee break") and resumes later, preferably in a
synchronous conversation, once everyone has had time to step back.

**Level 1 — Discussion on the PR or issue.** Most disagreements resolve here through
back-and-forth discussion. Both parties should:
- Focus on the technical merits, not the person
- Provide concrete examples or data to support their position
- Acknowledge valid points from the other side
- Propose compromise solutions when possible

**Level 2 — Involve a third maintainer.** If the two parties cannot reach agreement
after several rounds of discussion, a third maintainer from the same area (or an
adjacent area) is asked to weigh in. The third maintainer reviews the arguments and
either sides with one position or proposes a synthesis.

**Level 3 — Project lead decision.** If Level 2 does not resolve the disagreement,
the project lead makes a binding decision. The decision is documented on the PR or
issue with the rationale. This is rare and should be treated as a signal that the
area needs clearer guidelines or an architecture decision record.

**Ground rules for all levels:**
- No personal attacks, passive aggression, or dismissive language
- Assume good intent — the other person is trying to improve the project
- "Disagree and commit" — once a decision is made, everyone supports it
- Process feedback is welcome after the fact ("we should handle this differently next time") but re-litigating decided issues is not

## 2. Code Review and Merging

### 2.1 Code Review Expectations

Every pull request must be reviewed before merging. Reviewers should check for:

- **Correctness** — does the code do what the PR description says? Are edge cases handled?
- **Test coverage** — are there unit tests for new logic? Integration tests where needed?
  See the [`writing-unit-tests`](../skills/writing-unit-tests/SKILL.md) and
  [`writing-integration-tests`](../skills/writing-integration-tests/SKILL.md) skills
  for testing guidance. For changes that automated CI cannot cover (e.g., Jenkins
  pipeline or provisioning changes), manually triggering the affected pipelines may
  be necessary before merging
- **Style and conventions** — see the standards indexed in [`docs/INDEX.md`](INDEX.md)
- **Security** — no credential leaks, no injection vulnerabilities, no secrets in config
  files. See section 7 (Security) for details
- **Performance** — no unnecessary loops over large datasets, no blocking calls in async
  paths, no unmocked network calls in tests

[`REVIEW.md`](../REVIEW.md) lists the three review passes: bugs and logic, security, and
compliance. When the PR carries a spec in `docs/plans/<feature>/<change>/`, the reviewer checks
the change against it. See [`development-flow.md`](development-flow.md).

Reviewers should explain *why* something needs to change, not just request a change.
A good review comment teaches the author something for next time.

### 2.2 Review Turnaround

Stale PRs slow everyone down. To keep the review pipeline healthy:

- Prioritize reviewing others' PRs over opening new ones
- If you cannot review a PR assigned to you, reassign it or let the author know
- Authors should keep PRs small and focused to make reviews easier and faster
- To keep track of PRs waiting for you, use a GitHub search filter such as
  [`is:open is:pr review-requested:@me`](https://github.com/scylladb/scylla-cluster-tests/pulls?q=is%3Aopen+is%3Apr+review-requested%3A%40me)
  — it lists PRs where your review was requested and you have not reviewed yet
  (the filter clears once you submit a review)

<!-- TODO: agree on expected review turnaround (e.g., first response within N business days) -->

### 2.3 Merge Criteria

A PR is ready to merge when all of the following are true:

- At least one approval from a reviewer (two for medium/high impact — see section 1.3)
- CI checks pass (pre-commit, unit tests, any triggered integration tests). A PR
  with a failing check may still be merged if the failure was analyzed and is
  clearly unrelated to the change (e.g., a known flaky test or an issue already
  broken on `master`)
- No unresolved review comments
- PR description clearly explains what changed and why
- Relevant labels are applied

<!-- TODO: document the label taxonomy and which labels are required before merge -->

Pre-commit checks enforce code quality automatically — see
[`docs/contrib.md`](contrib.md) for setup instructions and
[`.pre-commit-config.yaml`](../.pre-commit-config.yaml) for the full hook list.

### 2.4 Handling Large PRs

Large PRs are harder to review and more likely to introduce bugs. When a PR is too
large:

- Ask the author to split it into smaller, self-contained PRs
- Each PR should be independently reviewable and testable
- A good split follows logical boundaries: preparatory refactoring in one PR, the
  new feature in another. Keep a behavior change and the tests that cover it in the
  same PR — only broader test expansion beyond the change itself is worth splitting out
- If splitting is not practical (e.g., a large migration), review commit-by-commit —
  each commit should represent a coherent step

For high-impact changes, an implementation plan should define the PR breakdown
upfront. See [`docs/plans/INSTRUCTIONS.md`](plans/INSTRUCTIONS.md). A change that
touches the SCT architecture can also carry an intent and a spec for the reviewers.
See [`development-flow.md`](development-flow.md).

### 2.5 Backport Process

When a fix needs to be applied to a release branch:

1. The original fix is merged to the main branch first
2. A backport PR is created by cherry-picking the commit(s) to the target branch
3. If cherry-pick produces conflicts, resolve them in the backport PR

The [`fix-backport-conflicts`](../skills/fix-backport-conflicts/SKILL.md) skill
documents the full workflow for resolving backport conflicts, including how to
preserve original authorship and commit messages.

<!-- TODO: document which branches are active release branches and the backport policy (what gets backported, who decides) -->

### 2.6 Commit Message Conventions

SCT uses [Conventional Commits](https://www.conventionalcommits.org/) enforced by
commitlint. See [`commitlint.config.js`](../commitlint.config.js) for the full
configuration.

**Format:**
```
type(scope): subject

Body explaining what changed and why (minimum 30 characters).
```

**Allowed types:** `ci`, `docs`, `feature`, `fix`, `improvement`, `perf`, `refactor`,
`revert`, `style`, `test`, `unit-test`, `build`, `chore`

**Rules:**
- Scope is required and must be at least 3 characters
- Subject must be 10-120 characters, no trailing period
- Header (type + scope + subject) must be under 100 characters
- Body is required, minimum 30 characters, with a blank line after the subject
- Body lines must be under 120 characters

**Examples:**
```
fix(nemesis): handle timeout during node restart

The restart nemesis did not account for slow nodes that take longer than
the default timeout to rejoin the cluster. Extended the wait and added
a retry with exponential backoff.
```

```
feature(config): add support for custom stress tool parameters

Allow users to pass arbitrary parameters to stress tools via the
stress_cmd_custom_params configuration option. This enables testing
with non-standard workload profiles without modifying test code.
```

## 3. Supported Branches and Backports

### 3.1 Branch Naming and Purpose

SCT maintains several branch types, each tied to a ScyllaDB release line:

| Branch pattern | Purpose | Example |
|---------------|---------|---------|
| `master` | Main development branch, all new work lands here first | `master` |
| `branch-X.Y` | Tracks a ScyllaDB release line | `branch-2024.2`, `branch-2025.1` |
| `branch-perf-vX` | Performance test baselines for specific release series | `branch-perf-v14` |
| `manager-X.Y` | Scylla Manager release line | `manager-3.4` |

Branch creation follows ScyllaDB release cycles — when a new ScyllaDB version
is branched, a corresponding SCT branch is created to track it.

### 3.2 Backport Labels

Every PR targeting `master` **must** carry a backport label, checked by the
[`pr-require-backport-label`](../.github/workflows/pr-require-backport-label.yaml)
GitHub Action. The check skips draft PRs and runs on open, label change, and push,
so a PR that was opened as a draft and later marked ready without any further push
or label change can slip through — apply the label yourself rather than relying on
the check to catch it. The label must match one of:

| Label | Meaning | Target branch |
|-------|---------|--------------|
| `backport/none` | This change does not need backporting | n/a |
| `backport/X.Y` | Backport to a release line (e.g., `backport/2026.1`) | `branch-X.Y` |
| `backport/perf-vX` | Backport to a performance baseline (e.g., `backport/perf-v18`) | `branch-perf-vX` |
| `backport/manager-X.Y` | Backport to the Manager release line (e.g., `backport/manager-3.11`) | `manager-X.Y` |
| `backport-all-live` | Backport to every live release and perf branch; CI expands it into one label per live branch, then removes it | `branch-X.Y`, `branch-perf-vX` (not `manager-X.Y` or `branch-2024.1`) |

A branch is live while its plain `backport/<version>` label exists (not only
`backport/<version>-done`). Changes every branch shares, like
`scylladb/github-automation` updates, use `backport-all-live`; Renovate adds it
for you. After the expansion you can remove the label of a single branch.

Multiple backport labels can be applied to a single PR when a fix needs to land
on several branches. By default the backports are created in parallel, one PR per
target branch; adding the `cascade_backport` label switches to chained
(highest-to-lowest) backports instead. See
[Cascade backports](#cascade-backports) in section 3.3.

### 3.3 Automated Backport Workflow

When a PR carrying a `backport/*` label is merged, the
[`call_backport_with_jira`](../.github/workflows/call_backport_with_jira.yaml)
workflow creates the backport PRs. It is a thin caller for the shared reusable
workflow in
[`scylladb/github-automation`](https://github.com/scylladb/github-automation),
which handles all three target-branch families above:

1. The shared workflow cherry-picks the PR's commits to each target branch
2. A backport PR is created automatically
3. If cherry-pick conflicts occur, the backport PR is created as a **draft** with
   a `conflicts` label
4. A Jira backport sub-task is created under the issue referenced in the PR body
   (`Fixes: SCT-123`) and assigned to the original author; PRs with no Jira
   reference still get their backports

SCT is on the opt-out list of the shared workflow's AI conflict resolver, so a
conflicted backport stays a draft until a person resolves it (section 3.4).

#### Cascade backports

By default all backport PRs are created at once, each one cherry-picked from the
`master` commits. With the `cascade_backport` label on the original PR, the
backports are chained instead, from the highest target to the lowest:

1. When the original PR is merged, only the backport PR for the highest version
   is created, cherry-picked from `master` with `-x`. The Jira backport sub-tasks
   are created for every version at this point.
2. The labels of the lower versions move to that backport PR as `backport/X.Y`.
   On the original PR they become `backport/X.Y-pending`.
3. When the backport PR is merged, the next one is created for the next lower
   version. It cherry-picks the commits of the merged backport PR from its
   release branch, without `-x`, so the commits keep the `cherry picked from`
   line that points at `master`. Its body says it is a backport of the previous
   backport PR, and its branch is `backport/<previous PR>/to-<version>`.
4. Each merged hop turns its label on the original PR into `backport/X.Y-done`.
   The chain ends when no `backport/X.Y` label is left.

Choose `cascade_backport` when the lower branches are closer to the higher
release branch than to `master`. Example: `master` was refactored, so the fix
conflicts on every release branch. With cascade, you resolve the conflicts once
on the highest branch, and each lower hop starts from that resolved version.
For a change that applies cleanly everywhere, keep the default: it is faster,
and one slow review does not hold back the other branches.

How to apply the label:

- Before merging (recommended): add `cascade_backport` together with the
  `backport/X.Y` labels. The backports start when the PR lands on `master`.
- After merging: add `cascade_backport` first, then all the `backport/X.Y`
  labels at once. The label event waits 30 seconds for more labels and then reads
  all the labels on the PR. `cascade_backport` alone starts nothing.
- Adding `cascade_backport` after the parallel backport PRs exist changes
  nothing. Those PRs stay as they are.

What the author sees at each hop:

- One open backport PR at a time, titled `[Backport X.Y] <original title>` and
  assigned to the original author. The lower versions show as `backport/X.Y`
  labels on it.
- On a conflict the hop opens as a draft with the `conflicts` label and a comment
  that mentions the author. Resolve it as in section 3.4. The next hop is created
  only after this one is merged, and it includes your resolution.
- If a hop is closed without being merged, the chain stops. Backport the
  remaining versions by hand.

> **Caveat: hydra image commits.** On a PR that changes the hydra image inputs
> (`Dockerfile`, `docker/env/build_n_push.sh`, `uv.lock`, `pyproject.toml`), the
> [`backport-hydra-fixup`](../.github/workflows/backport-hydra-fixup.yaml)
> workflow drops the `chore(hydra): create image` commit from each backport PR.
> It drops only a commit with a `cherry picked from commit` line. A cascade hop
> picks the previous release branch's own image commit, which has no such line,
> so that commit stays in the PR. It points the branch at the other branch's
> image, and it makes the image build skip as "already built". Until the fixup handles this (scylla-dtest fixed the same bug in
> [scylladb/scylla-dtest#7956](https://github.com/scylladb/scylla-dtest/pull/7956)),
> on every hop after the first: drop that commit by hand, force-push, then remove
> and add the `New Hydra Version` label to build an image for this branch.

> **Note:** the previous in-repo automation
> ([`add-label-when-promoted`](../.github/workflows/add-label-when-promoted.yaml)
> plus [`auto-backport.py`](../.github/scripts/auto-backport.py)) is still present
> and still triggers on overlapping events, so backports can currently be created
> twice. Removing or disabling it is tracked separately from this handbook.

### 3.4 Resolving Backport Conflicts

When an automated backport PR has conflicts:

1. Check out the draft PR locally
2. Resolve the conflict markers in the affected files
3. Recommit with the original author attribution preserved
4. Mark the PR as ready for review

The [`fix-backport-conflicts`](../skills/fix-backport-conflicts/SKILL.md) skill
provides the full step-by-step workflow, and AI agents can run it: Claude by
mentioning `@claude` on the PR (see section 4.3), or Copilot from the reusable
prompt in Agent mode inside VS Code. See
[`docs/contrib.md`](contrib.md#using-with-github-copilot-vs-code) for the Copilot
invocation.

### 3.5 What Gets Backported

- **Bug fixes** — always backport to affected branches
- **Test stability improvements** — backport when the flaky test affects the branch
- **New features** — generally do not backport unless the feature is needed for
  testing a specific release
- **Refactoring** — do not backport unless it is a prerequisite for a bug fix,
  or skipping it would make future backports to that branch significantly harder

<!-- TODO: formalize the backport decision criteria (who decides, escalation for disagreements) -->

## 4. CI/CD and Test Infrastructure

### 4.1 What Runs on Every PR

The main [`Jenkinsfile`](../Jenkinsfile) defines the PR validation pipeline. These
stages run automatically on every PR:

| Stage | What it does | Timeout |
|-------|-------------|---------|
| **precommit** | Runs `hydra.sh pre-commit` (linting, formatting, ruff) | 15 min |
| **unittest** | Runs `hydra.sh unit-tests` | 20 min |
| **collect tests** | Runs `pytest --collect-only` over the repo-root `*_test.py` modules to catch broken imports | 10 min |
| **lint test-cases** | Validates test-case YAML files | 10 min |

These stages run conditionally, triggered by **GitHub labels**:

| Stage | Trigger label(s) | What it does |
|-------|------------------|-------------|
| **integration tests** | `test-integration` | Runs `hydra.sh integration-tests` on a Docker backend |
| **provision tests** | `test-provision`, `test-provision-<backend>` | Provisions a cluster on the specified backend and runs a smoke test |
| **provision reuse** | `test-provision-<backend>-reuse` | Re-runs the provision test with `SCT_REUSE_CLUSTER` to verify cluster reuse |

Available provision backends: `aws`, `gce`, `docker`, `azure`, `k8s-local-kind-aws`,
`k8s-eks`, `xcloud-aws`, `xcloud-gce`, `vs-docker`, `vs-aws`, `minicloud-aws`, `minicloud-gce`,
`minicloud-azure`.

`test-provision-minicloud-aws`, `test-provision-minicloud-gce` and `test-provision-minicloud-azure`
run the AMI, GCE image and Azure image artifacts tests against [minicloud](minicloud.md) on an
sct-runner. They have no `-reuse` variant. Renovate adds all three labels to minicloud image bumps.

`test-artifacts` runs the AMI (aws), CentOS 9 and Ubuntu 22.04 (gce) artifacts tests, the same
as `jenkins-pipelines/oss/artifacts/artifacts-{ami,centos9,ubuntu2204}.jenkinsfile`, each
reporting its own `jenkins/provision_artifacts-*` status. The generic `test-provision` label
does not run them. Renovate adds it to scylla-doctor bumps, as those tests run scylla-doctor.

### 4.2 GitHub Actions

Beyond Jenkins, several GitHub Actions workflows handle automation. The goal is to
gradually move more CI responsibilities to GitHub Actions for better integration
with the PR workflow and reduced Jenkins dependency.

| Workflow | Trigger | Purpose |
|----------|---------|---------|
| [`pr-require-backport-label`](../.github/workflows/pr-require-backport-label.yaml) | Non-draft PR open/label/sync on `master` | Expands `backport-all-live`, then checks that the PR has a `backport/*` label |
| [`call_backport_with_jira`](../.github/workflows/call_backport_with_jira.yaml) | Push to a stable branch; `backport/*` label added | Creates backport PRs and Jira sub-tasks via the shared reusable workflow |
| [`add-label-when-promoted`](../.github/workflows/add-label-when-promoted.yaml) | Push to `master`/`branch-*`/`manager-*`; `backport/*` label added | Legacy in-repo auto-backport — superseded by `call_backport_with_jira` (see section 3.3) |
| [`auto_assign`](../.github/workflows/auto_assign.yaml) | PR/issue opened | Auto-assigns the author to their PR/issue |
| [`claude`](../.github/workflows/claude.yml) | `@claude` mention in comments/issues | Triggers Claude AI agent for code tasks |
| [`skill-review`](../.github/workflows/skill-review.yml) | PR touching `skills/**` | Reviews skill definitions for quality |
| [`call_jira_sync`](../.github/workflows/call_jira_sync.yml) | PR events | Syncs PR status to Jira tickets |
| [`build-docker-image`](../.github/workflows/build-docker-image.yaml) | `New Hydra Version` label | Builds and pushes a new Hydra Docker image |
| [`test-hydra-macos`](../.github/workflows/test-hydra-macos.yaml) | `test-macos` label | Tests Hydra on macOS runners |
| [`stale`](../.github/workflows/stale.yml) | Daily cron | Marks issues stale after 2 years, PRs after 1 year |
| [`scan-issue-refs`](../.github/workflows/scan-issue-refs.yaml) | Weekly | Publishes the issue refs SCT branches use to S3 |
| [`cache-referenced-issues`](../.github/workflows/cache-referenced-issues.yaml) | Every 2 hours | Caches the state of every referenced GitHub issue to S3 and labels it `used-by-*` |

### 4.3 AI Agents in CI

SCT integrates AI agents into the CI workflow for code review and task execution.
See also section 2.1 for review expectations that apply to both human and AI
reviewers.

**AI code review** — four AI reviewers can review a PR: CodeRabbit, Qodo,
GitHub Copilot, and Claude. Each one follows [`REVIEW.md`](../REVIEW.md) and the standards in
[`docs/standards/`](standards/); their configuration holds no rules of its own.
CodeRabbit and Qodo review each non-draft, non-backport PR to `master` once,
when it opens or leaves draft. They do not review new commits. Claude and
Copilot run on request. On the same PRs, a bot posts these commands once:

| Reviewer | How to request (again) | Configuration |
|----------|----------------|---------------|
| CodeRabbit | Comment `@coderabbitai review` (incremental) or `@coderabbitai full review` | [`.coderabbit.yaml`](../.coderabbit.yaml) |
| Qodo | Comment `/agentic_review` | [`.pr_agent.toml`](../.pr_agent.toml) |
| Copilot | Reviewers menu → Copilot, or `gh pr edit <number> --add-reviewer @copilot` | Reads `REVIEW.md` and `AGENTS.md` directly |
| Claude | Comment `@claude review` (org members) | [`claude-review.yml`](../.github/workflows/claude-review.yml), with the `code-review` skill |

To silence the automatic reviews, add the `skip-review` label before the PR
opens, or while it is a draft. That PR then gets no automatic review and no
how-to comment. On an open PR, comment `@coderabbitai pause` to stop CodeRabbit.
The automatic reviews are a trial: after it, only the reviewer that authors act
on most stays automatic. The design and the selection data are in
[`docs/plans/ai-tooling/review-tools/spec.md`](plans/ai-tooling/review-tools/spec.md).
These reviews supplement, but do not replace, human review: treat bot findings as
suggestions to verify against the code, not as rulings.

To run a reviewer on your machine before you push, or without a PR comment,
follow the [`running-ai-reviewers`](../skills/running-ai-reviewers/SKILL.md) skill.
It runs Claude (the `code-review` skill, with your Claude team login) or the
CodeRabbit CLI (GitHub login; reviews count against the scylladb plan) with the
same `REVIEW.md`, and posts nothing.
Qodo and Copilot run only on the PR; for a branch without one, open a draft PR.

**On-demand task execution** — mentioning `@claude` in a PR comment or issue
triggers the [`claude`](../.github/workflows/claude.yml) workflow, except a
comment that starts with `@claude review`, which requests a review (see above). This is
restricted to org members and collaborators. Claude can:
- Implement code changes and push commits
- Fix backport conflicts
- Answer questions about the codebase
- Run tests and analyze failures

**AI agent configuration** — behavior is governed by:
- [`CLAUDE.md`](../CLAUDE.md) — project instructions, skills, and conventions
- [`AGENTS.md`](../AGENTS.md) — codebase overview and coding standards
- [`skills/`](../skills/) — task-specific guidance (see the
  [`designing-skills`](../skills/designing-skills/SKILL.md) skill for creating new ones)

<!-- TODO: document guidelines for when to use @claude vs. doing the work manually -->

### 4.4 Label Reference

Labels serve as the primary mechanism for triggering CI stages and communicating
PR metadata.

| Label category | Labels | Purpose |
|---------------|--------|---------|
| **Backport** | `backport/none`, `backport/X.Y` | Required on every PR to `master` (see section 3.2) |
| **Provision tests** | `test-provision`, `test-provision-<backend>`, `test-provision-<backend>-reuse` | Trigger backend-specific provision tests |
| **Integration** | `test-integration` | Trigger integration test suite |
| **Docker image** | `New Hydra Version` | Build and push a new Hydra Docker image |
| **macOS** | `test-macos` | Trigger macOS Hydra test |
| **Backport status** | `conflicts` | Added to backport PRs with cherry-pick conflicts |
| **Stale** | `no-issue-activity`, `no-pr-activity` | Auto-applied by the stale bot |

<!-- TODO: document any additional labels used for issue triage or priority -->

### 4.5 Jenkins Pipeline Structure

Jenkins pipelines live in `jenkins-pipelines/` organized by test category.
See [`docs/sct-pipelines.md`](sct-pipelines.md) for the full overview.

| Directory | Purpose |
|-----------|---------|
| `jenkins-pipelines/oss/` | General ScyllaDB tests (longevity, upgrade, artifacts, nemesis, etc.) — the `oss` name is historical |
| `jenkins-pipelines/operator/` | Kubernetes operator functional tests |
| `jenkins-pipelines/performance/` | Performance regression tests |
| `jenkins-pipelines/manager/` | Scylla Manager tests |
| `jenkins-pipelines/qa/` | QA-specific test jobs |

Pipeline shared libraries are in `vars/` — these provide reusable functions for
SCT runner creation, test execution, log collection, and result reporting.

## 5. Issue and PR Triage

| Topic | Description | Inspiration |
|-------|-------------|-------------|
| Triage process | How incoming issues are categorized, prioritized, and assigned | Kubernetes issue triage guidelines |
| Labels and milestones | Labeling taxonomy, what labels mean, when to use milestones | Kubernetes SIG label conventions |
| Stale issue policy | When issues are marked stale, when they are closed | GitHub opensource.guide best practices |
| Bug report requirements | What information is needed to reproduce and fix a bug | CPython bug reporting guidelines |
| Feature request process | How feature requests are evaluated, accepted, or declined | opensource.guide "Learning to say no" |
| First-time contributor issues | How to identify and groom "good first issue" tasks | Kubernetes help-wanted guidelines |

## 6. Community and Communication

| Topic | Description | Inspiration |
|-------|-------------|-------------|
| Communication channels | Where discussions happen (Slack, mailing lists, GitHub Discussions) | Kubernetes community channels |
| Meeting cadence and format | Regular syncs, agendas, notes, recordings | Kubernetes SIG meetings |
| Code of conduct | Expected behavior, enforcement, reporting mechanisms | CNCF Code of Conduct |
| Onboarding new contributors | First steps, mentoring, pairing, documentation pointers | CNCF mentorship programs |
| Public roadmap | How the project roadmap is communicated and updated | CNCF project planning |

## 7. Security

### 7.1 Key and Secrets Management

SCT uses a centralized credential store accessed via the
[`KeyStore`](../sdcm/keystore.py) class. It manages SSH keys, cloud provider
credentials, service account tokens, and API keys needed for test infrastructure.

The current approach has known limitations around access control, rotation, and
auditability. An improvement plan is needed to address these gaps.

<!-- TODO: create an implementation plan for key management improvements — detailed inventory and architecture documented in internal Confluence -->

Maintainers working with credentials should:
- Never commit secrets or credential files to the repository
- Use `KeyStore` for all credential access — do not hardcode keys or paths
- Coordinate credential changes with the team to avoid breaking CI
- Report any suspected credential exposure immediately

### 7.2 Security-Sensitive Changes in PRs

PRs that touch the following areas should receive extra scrutiny:

- **`sdcm/keystore.py`** — any change to credential access patterns
- **`sdcm/remote/`** — SSH and command execution (injection risks)
- **`sdcm/provision/security.py`** — security group and firewall rules
- **`.github/workflows/`** — CI workflows with `contents: write` or `id-token: write`
  permissions, especially those using `pull_request_target` (which has access to secrets)
- **`Jenkinsfile`** and `jenkins-pipelines/` — credential bindings, SCT runner access
- **Environment variables** containing `SECRET`, `KEY`, `TOKEN`, `PASSWORD`

AI-generated PRs should be reviewed with the same security standards as human PRs.
The Claude CI workflows restrict access to org members and collaborators, but
reviewers should still verify that AI-generated code does not introduce credential
leaks or injection vulnerabilities.

### 7.3 Dependency Management

Dependencies are managed via `pyproject.toml` and `uv.lock`. Security considerations:

- Review dependency updates for supply chain risks (new or changed transitive dependencies)
- Pin versions in `pyproject.toml`; the resolved versions captured in `uv.lock`
  ensure reproducible builds
- Check for known vulnerabilities before merging dependency updates

<!-- TODO: set up automated vulnerability scanning (e.g., Dependabot, Snyk, or Renovate) -->

### 7.4 GitHub Actions Security

Several workflows use elevated permissions or secrets. Key security patterns:

- **Org membership checks** — the [`claude`](../.github/workflows/claude.yml)
  workflow verifies the commenter is an org member (or has write permission) before
  executing. The [`build-docker-image`](../.github/workflows/build-docker-image.yaml)
  workflow checks `dev` team affiliation
- **`pull_request_target` caution** — workflows using this event run in the context of
  the base repository and can access secrets even for fork PRs. There is no single
  control that makes them safe, so each one has to be assessed on its own:
  - [`build-docker-image`](../.github/workflows/build-docker-image.yaml) checks out and
    builds the PR head, so it gates on `dev` team affiliation — this is the combination
    that most needs a membership gate
  - [`test-hydra-macos`](../.github/workflows/test-hydra-macos.yaml) holds AWS secrets
    but checks out the base branch (the `pull_request_target` default) and only runs
    behind a label, which requires write access to apply
  - [`call_jira_sync`](../.github/workflows/call_jira_sync.yml) never executes fork
    code, but it does pass PR-supplied text (the Jira key in the PR body) into
    authenticated Jira mutations — the exposure here is untrusted *input* reaching a
    credentialed API, not code execution, so the Jira account's permissions are what
    bound the damage
  - [`auto_assign`](../.github/workflows/auto_assign.yaml) only calls the GitHub API
    with `issues`/`pull-requests` write and uses no other secrets

  When adding or changing a `pull_request_target` workflow, state which of these applies:
  keep `permissions` minimal, gate on membership if it must check out the PR head, and
  validate any PR-supplied value before passing it to an authenticated API
- **Token scoping** — `AUTO_BACKPORT_TOKEN`, `CLAUDE_CODE_OAUTH_TOKEN`, and
  `ISSUE_ASSIGNMENT_TO_PROJECT_TOKEN` are scoped to specific operations

<!-- TODO: audit all GitHub Actions secrets and their permission scopes -->

## 8. Documentation

| Topic | Description | Reference |
|-------|-------------|-----------|
| Documentation standards | Style guide, format, where docs live | [`AGENTS.md`](../AGENTS.md) documentation standards section |
| Keeping docs up to date | Process for updating docs when code changes | <!-- TODO: document the doc-update policy --> |
| Configuration documentation | How config parameters are documented, auto-generation | [`docs/sct-configuration.md`](sct-configuration.md) |
| Architecture decision records | How and when to document significant technical decisions | [`docs/plans/`](plans/) for implementation plans |
| Runbooks and playbooks | Operational guides for common maintenance tasks | <!-- TODO: create runbooks directory --> |
| AI agent configuration | Maintaining `CLAUDE.md`, `AGENTS.md`, and skills that guide AI behavior | [`skills/designing-skills/SKILL.md`](../skills/designing-skills/SKILL.md) |

## Sources and References

These topics draw from the following open source maintainer guides and handbooks:

- [Linux Kernel Maintainer Handbook](https://docs.kernel.org/maintainer/index.html) — Git workflow, patch review, pull requests, subsystem maintenance
- [Kubernetes Community](https://github.com/kubernetes/community) — Governance, membership, SIG structure, contributor guide
- [Kubernetes Contributor Guide](https://www.kubernetes.dev/docs/guide/) — Onboarding, OWNERS files, review process
- [CPython Developer's Guide](https://devguide.python.org/) — Development cycle, experts index, release management
- [CNCF Maintainer Resources](https://contribute.cncf.io/maintainers/) — Templates, toolkits, governance frameworks
- [GitHub Open Source Guides](https://opensource.guide/) — Best practices, community building, maintainer wellbeing
- [GitHub Best Practices for Maintainers](https://opensource.guide/best-practices/) — Documentation, saying no, leveraging community
- [GitHub Maintaining Balance for Maintainers](https://opensource.guide/maintaining-balance-for-open-source-maintainers/) — Burnout prevention, boundary setting
