# Development flow skills in SCT

**Jira:** SCT-1379

**Status:** built

## Overview

The flow becomes repository skills in `skills/`, which Claude Code and
GitHub Copilot already discover. `writing-intents` and `writing-specs` write
`intent.md` and `spec.md`, and `writing-plans` gets a third format that
writes `plan.md`, all in `docs/plans/<feature>/<change>/`.
`discovering-standards` writes `docs/standards/`, `docs/INDEX.md`, and
`REVIEW.md`. `updating-standards` adds one standard. `code-review` checks a
change against its spec.

## Constraints

- The skills work in a fresh checkout of SCT, with no setup.
- The flow is optional. No flow skill refuses to run because an earlier flow
  document is missing.
- A new plan is written only in the flow. The existing 7-section plans and
  mini-plans keep their format and get status updates. No new ones are written.

## Design

```mermaid
flowchart LR
    I[writing-intents] -->|intent.md| S[writing-specs]
    S -->|spec.md| P[writing-plans]
    P -->|plan.md| C[code]
    C --> R[code-review]
    S -.->|spec.md| R
    D[discovering-standards] -->|docs/standards, INDEX.md, REVIEW.md| R
    U[updating-standards] -->|one standard| D2[docs/standards]
```

| Component | Role |
|---|---|
| `docs/development-flow.md` | The flow for people: when to use it, the layout, the order of work |
| `writing-intents` | Writes `intent.md` from the conversation or from a diff |
| `writing-specs` | Writes `spec.md` from the intent, the code, and the answers of the user |
| `writing-plans` | Writes the spec plan, and maintains the existing older plans. A new plan request with no spec goes to `writing-intents` |
| `discovering-standards` | Finds the conventions, writes the standards, the index, and `REVIEW.md` |
| `updating-standards` | Writes one convention and its index entry |
| `code-review` | Check 11 compares the change with the spec of its flow directory, and flags a new plan in an older format |
| `REVIEW.md` | The three review passes for people and agents |
| `CLAUDE.md` | Tells the agent when to propose the documents |

An agent proposes the documents when a change is big or touches the SCT
architecture. It shows each document to the user, and asks before it commits
it.

## Contracts

### Outputs

```
docs/plans/<feature>/<change>/
├── intent.md   # Problem, Who it affects, Evidence, Definition of done, Out of scope
├── spec.md     # Status line, Overview, Constraints, Design, Contracts, Risks, Deferred work, Decisions
└── plan.md     # Rules, then one task per unit of work (local)
docs/standards/<domain>/<topic>.md   # ## Topic, ### Standard, Sources: line
docs/INDEX.md                        # one entry per standards file
REVIEW.md                            # Pass 1 bugs and logic, Pass 2 security, Pass 3 compliance
```

## Risks

| Risk | Response |
|---|---|
| The standards drift from `AGENTS.md` and the other sources | Each file names its sources. `discovering-standards` refreshes them |
| `writing-plans` and `writing-specs` trigger on the same request | The descriptions split the triggers: the design of one change, and the plan |

## Decisions

- The skills use the gerund names of the other SCT skills. (spec)
- `writing-plans` writes the spec plan, so that one skill answers each plan request. (spec)
- The root cause of a bug goes in the commit message and the pull request description. (spec)
- Each team files SCT issues with its own Jira tooling. (spec)
- The flow documents have no frontmatter and no `MASTER.md` entry. They describe one change and stay with it. (spec)
- `REVIEW.md` sits at the repository root. `CLAUDE.md`, `AGENTS.md`, `.coderabbit.yaml`, and the `code-review` skill point the reviewers to it. (spec)
- The standards domains are `global`, `python`, `testing`, and `config`, the areas of SCT. (spec)
- `spec.md` carries a `Status` line: `draft`, `built`, or `superseded`. It shows whether the design is current. (build)
- `plan.md` stays local by default. It keeps the agent on the tasks and splits the work into commits. (build)
- The discovery aligns the sources that disagree with the code: the generated nemesis files rule and the unit test paths. (build)
- The flow is the only format for a new plan. With two formats open, agents still wrote new 7-section plans, and reviewers asked for an intent and a spec instead (PR 17405). (change)
