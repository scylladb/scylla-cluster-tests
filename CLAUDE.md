# CLAUDE.md

Project instructions for Claude Code. This file is loaded at session start.

## Rules
- Do NOT @import skill files — they are loaded on demand when triggered by their frontmatter `description`. Eagerly importing all skills wastes ~20K tokens per turn.
- Always use non-interactive flags when available: --yes, -y, --non-interactive, --no-input. Never use commands with --watch, --interactive, or prompts that wait for input.
- Read the target section of a file before editing. Plan the complete edit before applying — do not make speculative changes you may need to revert.
- After 2 consecutive tool failures, stop and reassess your approach before retrying. Diagnose the root cause instead of repeating the same failing command.

## Repository

Scylla Cluster Tests (SCT) — test framework for ScyllaDB. See below for full repository overview, architecture, and conventions.

For development setup, architecture, code style, and testing guidelines see [AGENTS.md](AGENTS.md).

## Skills

Skills are auto-discovered via the `.claude/skills` symlink pointing to `skills/`.

Available skills (invoke via Skill tool or `/skill-name`):
- `designing-skills` — Create and structure AI agent skills
- `fix-backport-conflicts` — Resolve merge conflicts in backport PRs
- `profiling-sct-code` — Profile Python code for performance bottlenecks
- `writing-intents` — Write the intent of a change: the problem, in `docs/plans/<feature>/<change>/intent.md`
- `writing-specs` — Write the design spec of a change in `docs/plans/<feature>/<change>/spec.md`
- `writing-plans` — Write the plan of a spec (`plan.md`), or maintain an existing older-format plan
- `writing-unit-tests` — Write pytest unit tests for SCT
- `writing-integration-tests` — Write integration tests with external services
- `commit-summary` — Generate weekly commit summary reports
- `perf-microbenchmark-trends` — Build/refresh the microbenchmark trends dashboard and draft its email
- `writing-nemesis` — Create new chaos engineering disruptions
- `code-review` — Review PRs for correctness and convention compliance
- `running-ai-reviewers` — Run Claude or CodeRabbit locally with the `REVIEW.md` rules
- `discovering-standards` — Discover the coding standards, write `docs/standards/` and `docs/INDEX.md`, and update `REVIEW.md`
- `updating-standards` — Add or change one coding standard
- `labeling-pipelines` — Add test_metadata to test-case YAML files
- `reviewing-pipeline-docs` — Review test_metadata sections for accuracy
- `stack-sync` — Manage stacked PRs via the gh-stack CLI extension (native GitHub stacked PR support)
- `downscaling-for-minicloud` — Shrink a test-case to run against the local minicloud emulator
- `running-staging-jobs` — Prove a PR on staging Jenkins with per-PR copies of the affected pipelines
- `updating-runner-images` — Roll out a new SCT runner image and move the Jenkins builders onto it

## Development flow

The intent, the spec, and the plan of a change are optional. They go to
`docs/plans/<feature>/<change>/`. See [docs/development-flow.md](docs/development-flow.md).

- Propose them when a change is big or touches the SCT architecture. Reviewers value them.
- They are the only format for a new plan. Never write a new 7-section plan or mini-plan, and never add a plan to `docs/plans/MASTER.md` or `docs/plans/progress.json`. When asked to "plan" or "draft a plan" for something with no spec, start with the intent (`writing-intents`).
- Offer to write them for the user to review before the implementation starts.
- Ask the user before you commit them.
- A bug fix puts its root cause in the commit message and the PR description. It uses the flow only when it changes a contract or a module boundary.

The coding standards are indexed in [docs/INDEX.md](docs/INDEX.md). The review guide is [REVIEW.md](REVIEW.md).
When you review a change, follow `REVIEW.md` and report the outcome of each of its three passes.
