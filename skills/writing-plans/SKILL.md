---
name: writing-plans
description: >-
  Write the build plan of an SCT change (plan.md next to spec.md in
  docs/plans/FEATURE/CHANGE/), or maintain a plan that already exists in an
  older format. Triggers: "create a plan", "write a plan", "draft a plan",
  "save a plan", "make a plan for", "generate an implementation plan",
  "implementation roadmap", "feature rollout", "break this into phases",
  "plan before implementing", updating the status of an existing plan, or
  reviewing and shortening one. A request for a new plan with no spec starts
  with an intent and a spec (writing-intents, writing-specs). Never writes a
  new 7-section plan or mini-plan.
---

# Writing Implementation Plans for SCT

New planning in SCT follows the development flow in `docs/development-flow.md`:
`intent.md` (the problem), `spec.md` (the design), then `plan.md` (the tasks
that build the spec), all in `docs/plans/<feature>/<change>/`.

This skill writes `plan.md`. It also maintains the plans that exist in the
older formats (7-section plans and mini-plans). It never starts a new plan in
those formats.

## Routing

Decide before you write anything:

```
1. A flow directory holds a spec.md for this change?  -> SPEC PLAN (plan.md)
2. The request is about an existing 7-section plan
   or mini-plan (status, phases, review, shorten)?    -> MAINTAIN that plan
3. Anything else ("plan X", "draft a plan for X")     -> FLOW FIRST
```

### Spec plan

Write `plan.md` in the flow directory of the spec. When the spec spans more
than one pull request, group the tasks by pull request. Follow
[create-a-spec-plan.md](workflows/create-a-spec-plan.md). Its Phase 1 finds the
flow directory when more than one holds a `spec.md`.

### Maintain an existing plan

- Status change: follow [update-plan-status.md](workflows/update-plan-status.md).
  It keeps the frontmatter, `docs/plans/MASTER.md` and `docs/plans/progress.json`
  in sync.
- Review or shorten: apply [anti-patterns.md](references/anti-patterns.md).
- `docs/plans/INSTRUCTIONS.md` describes the older formats.
- A new phase that needs a design of its own gets a flow directory that links
  the plan. Do not grow the old plan with a new design.

### Flow first

There is no spec yet, so there is nothing for a plan to build. Do not write a
7-section plan or a mini-plan, even when the user says "big plan" or "small
plan", or the PR has a `plans` label.

1. Tell the user that new plans go through the development flow.
2. Offer the intent with `writing-intents`. When the problem is already clear
   and agreed, offer the spec with `writing-specs`.
3. After the spec, come back here for `plan.md`. It is optional.

A small change needs no plan at all: implement it, and give the reason in the
commit message.

## Principles

### Behaviour Over Code

A spec plan names the files, the symbols it adds, and the tests, because the
spec already holds the design. It still names no line numbers: reference
`file.py:ClassName`, never `file.py:123`.

When you review an existing plan, cut code detail: line numbers, snippets of
internal logic, file-internal names. See PAP-1, PAP-9, PAP-10 and PAP-11 in
[anti-patterns.md](references/anti-patterns.md).

### Build Only What the Spec Designs

A task that needs a design change stops, and the spec is updated first.

### Code-Verified References

Every file and class that the plan names exists, or is new in this change.
Read the code before you write the task.

## When NOT to Use

- Trivial changes that need no planning at all
- Regular coding questions
- The problem statement (use `writing-intents`) or the design (use `writing-specs`)

## Reference Index

| File | Content |
|------|---------|
| [spec-plan-template.md](references/spec-plan-template.md) | Spec plan template: the tasks that build a spec |
| [anti-patterns.md](references/anti-patterns.md) | Common plan writing mistakes, for reviewing existing plans |
| [frontmatter-fields.md](references/frontmatter-fields.md) | Frontmatter fields of existing 7-section plans |

| Workflow | Purpose |
|----------|---------|
| [create-a-spec-plan.md](workflows/create-a-spec-plan.md) | 3-phase workflow for writing the plan of a spec |
| [update-plan-status.md](workflows/update-plan-status.md) | Update an existing plan's status across frontmatter, MASTER.md, and progress.json |

## Success Criteria

### Spec Plan

- [ ] Sits in `docs/plans/<feature>/<change>/plan.md`, next to its `spec.md`
- [ ] Has no YAML frontmatter and is NOT registered in MASTER.md or progress.json
- [ ] Has one task per unit of work, each with its files and its checkboxes, the failing test first
- [ ] Names files by path and symbol, never by line number
- [ ] Builds only what the spec designs
- [ ] Each task ends with `uv run sct.py pre-commit` and the unit tests it touches

### Any Request

- [ ] No new file in the 7-section format, and none in `docs/plans/mini-plans/`
- [ ] No new entry in `docs/plans/MASTER.md` or `docs/plans/progress.json`
