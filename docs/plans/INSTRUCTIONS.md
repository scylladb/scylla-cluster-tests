# Implementation Plans - Older Formats

> **New plans use the development flow.** Write an `intent.md` and a `spec.md`
> in `docs/plans/<feature>/<change>/`, with the `writing-intents` and
> `writing-specs` skills. See [docs/development-flow.md](../development-flow.md).
> Do not write a new plan in the 7-section format or as a mini-plan.

This document describes the two formats that came before the flow: the
7-section plans, registered in `MASTER.md` and `progress.json`, and the
mini-plans. It is kept for the plans that already exist in these formats:
read it to understand them, and to update their status as their phases land.

## Plan Structure

Existing 7-section plans follow this structure:

### 1. Problem Statement

Clear description of what needs to be implemented and why.
- Explain the business or technical need
- Describe the pain points with the current situation
- Justify why this work is necessary

### 2. Current State

Analysis of existing implementation (if any).
- **Must include references to specific files, classes, and methods**
- **Note to Agent:** You have access to the codebase. **You MUST use your file listing and reading tools** to locate and inspect the actual files before writing this section. Do not guess or hallucinate file names.
- Describe how things currently work
- Identify what needs to change
- Document any technical debt or limitations

### 3. Goals

Specific, measurable objectives.
- List concrete outcomes
- Define success metrics where applicable
- Keep goals focused and achievable

### 4. Implementation Phases

Step-by-step breakdown with Definition of Done for each phase.
- **Phases should be atomic and scoped to single Pull Requests where possible**
- **Sequential Logic**: Ensure phases are ordered by dependency. Foundational refactoring must happen before feature implementation.
- **If a step requires information not present in the context, explicitly mark it as 'Needs Investigation' rather than making assumptions**
- Each phase should have:
  - Clear description of what will be implemented
  - Definition of Done (DoD) criteria
  - Dependencies on other phases
  - Expected deliverables

### 5. Testing Requirements

Unit, integration, and manual testing for each phase.
- Specify test types needed
- Identify test coverage goals
- List manual testing procedures
- Document performance testing requirements (if applicable)

### 6. Success Criteria

How to determine if the implementation is successful.
- Define measurable outcomes
- Specify acceptance criteria
- List validation steps

### 7. Risk Mitigation

Known risks and how to address them.
- Identify potential blockers
- Document rollback strategies
- List dependencies on external systems
- Note compatibility concerns

## Plan Guidelines

### General Guidelines
- Plans are written in Markdown format
- Store plans in `/docs/plans/` directory
- Use descriptive filenames (e.g., `gce-azure-fallback-features.md`)
- Plans should be implementation-focused, not time-bound
- Keep plans living documents - update them as implementation progresses

### Content Guidelines
- Include clear Definition of Done (DoD) for each phase
- Provide comprehensive testing requirements
- Document backend-specific details (AWS, GCE, Azure, etc.)
- Include code examples where helpful
- **If a requirement or dependency is unclear, explicitly mark it as "Needs Investigation"**
- Use bullet points for clarity
- Link to relevant issues, PRs, or documentation

### Frontmatter Requirements

Every plan file must begin with YAML frontmatter:

```yaml
---
status: draft          # draft | approved | in_progress | blocked | complete
domain: framework      # from domain taxonomy (see MASTER.md)
created: 2026-01-15    # date plan was first written
last_updated: 2026-03-15
owner: null            # GitHub username or null
---
```

### Tracking and Registration

- **MASTER.md** (`docs/plans/MASTER.md`) is the central index of the existing 7-section plans, grouped by domain. No new plan is added there.
- **progress.json** (`docs/plans/progress.json`) provides machine-readable progress tracking for the same plans.
- When a plan's status changes, update all three locations: the plan file frontmatter, MASTER.md, and progress.json. The `writing-plans` skill has a workflow for it.

### Maintaining an Existing Plan
- Update the plan as you learn new information during implementation
- Mark completed phases with checkboxes
- Archive plans once fully implemented by moving them to `/docs/plans/archive/` directory and updating MASTER.md status
- A new change that continues an existing plan, such as its next phase, can get a flow directory that links the plan

## Mini-Plans

Mini-plans are 4-section files (Problem, Approach, Files to Modify, Verification) in `docs/plans/mini-plans/`, named `YYYY-MM-DD-kebab-case-name.md`. They have no YAML frontmatter and are not registered in MASTER.md or progress.json.

Mini-plans are disposable. Delete them after the related PR is merged or after 30 days. Do not write new ones: a small change needs no plan, and a bigger one gets an intent and a spec.
