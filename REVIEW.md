# Review guide

This guide applies to each pull request in SCT, from a person or from an
agent. A reviewer works through the three passes in order.

The `code-review` skill in `skills/code-review/` holds the detailed checks
and the real incidents behind them. The standards are in
[docs/INDEX.md](docs/INDEX.md).

## The outcome of a pass

A review states an outcome for each pass: `pass`, or the findings of that
pass. A pass with no outcome did not run. Report the three outcomes together,
in order, so that a reader sees which pass found what.

## Pass 1 — Bugs and logic

- Does the change do what the pull request description says?
- Which input makes it fail? Name one.
- Does a method signature change in a base class reach every override and
  every test stub in `unit_tests/`? This bug passes the linters and the unit
  tests.
- Does the change need the same change on another backend: AWS, GCE, Azure,
  OCI, Docker, K8S, or bare metal?
- Does a new configuration option have a default in `defaults/`?
- Does a loop over the cluster nodes run blocking per-node work (SSH, a
  cloud API call or instance termination, a log or coredump upload) one node
  at a time? On a 100-node cluster setup and teardown grow with each node.
  Ask for `ParallelObject`, or for a comment that says why the order matters.
- Does an error path hide the error? A bare `except` and an ignored return
  value both hide a failure.
- Does a test assert the behavior, or only the implementation?
- Does a test leave state behind that `unit_tests/unit/conftest.py` does not
  restore: a class attribute, a module global, a running thread, an
  import-time statement, a module-scoped fixture, or any state in an
  integration test? Does new class-level or module-level state in `sdcm/` have
  a fixture that resets it? The victim is a test in another module, in an
  order that changes with the xdist worker split.

## Pass 2 — Security

- Does the diff carry a credential, a token, a private key, or an internal
  host name? Credentials go through `KeyStore`.
- Does a remote command or a subprocess call take input that nobody checks?
  Look closely at `sdcm/remote/`.
- Does a change to `.github/workflows/` widen a permission, or run code from
  the pull request head under `pull_request_target`?
- Does a change to `sdcm/provision/security.py` open a port or a network
  range wider than the test needs?
- Does a new dependency arrive without a pin in `pyproject.toml` and
  `uv.lock`?

## Pass 3 — Compliance

- When the pull request carries a flow directory in
  `docs/plans/<feature>/<change>/`, read its `spec.md`. Does the change stay
  inside the design, the constraints, and the decisions? Does it keep each
  contract that the spec names?
- Does the change build something that the spec does not design? Does each
  design change in the range update the spec?
- Does an `(open)` line remain in the `Decisions` section of the spec?
- Does the last pull request of the change set the `Status` line of the spec
  to `built`? Does a change that replaces an older design set `superseded`
  in the older spec?
- When the flow directory holds a `plan.md`, is each box checked? The
  description tells why a box stays open.
- Does the change add a new plan in an older format: a 7-section plan, a new
  entry in `docs/plans/MASTER.md` or `docs/plans/progress.json`, or a file in
  `docs/plans/mini-plans/`? New plans are an `intent.md` and a `spec.md` in
  `docs/plans/<feature>/<change>/` (`docs/development-flow.md`). A status
  update of an existing plan is fine.
- Does a bug fix state its root cause in the commit message and the pull
  request description?
- When the description names a Jira issue that the pull request finishes,
  does it say `Fixes: SCT-xxxx`? `Jira:`, `Refs:`, a key in the title, or a
  key in a sentence leave the issue open after the merge.
- Does the change follow the standards in `docs/standards/`?
- Do the commit messages follow Conventional Commits, as `commitlint.config.js`
  defines them?
- Does the pull request carry a backport label, and a
  `test-provision-<backend>` label for each backend whose provisioning code
  it touches?

## Volume

Report the findings that block the merge first: a bug, a security risk, or
broken behavior. Keep a review to three to five findings, unless more
blockers exist. Group the small findings in one comment. A review with twenty
small findings hides the one that matters.

Findings do not block a merge alone. A maintainer approves the merge.
