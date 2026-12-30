# NNN: Title

| Field | Value |
|---|---|
| Status | draft |
| Branch | plan/NNN-short-name |
| Base commit |  |
| Last validated commit |  |

Status: `draft`, `approved`, `implementing`, `validating`, `awaiting decision` or `done`.

## Time per round

Filled in by the planner. The limits are in `docs/development-workflow.md`.

| Round | Role | Time limit | Time taken | Finished in time |
|---|---|---|---|---|
| 1 | implementer | 15 min |  |  |
| 1 | validator | 10 min |  |  |

## Decisions

The user decides by answering in the session or by filling in "User decision".

| ID | Impact | Finding or question | Proposed change | User decision | Reason | Type | Raised by | Round | Done in commit |
|---|---|---|---|---|---|---|---|---|---|
| D1 | - | Is this plan approved? | Start the implementation | **pending** |  | approval | planner | 0 |  |

User decision: `pending`, `approved` or `rejected`. Type: `approval`, `bug`, `improvement` or `deviation`.

Impact: `High` means messages could be lost, secrets exposed or a program stopped in normal use. `Medium` means duplicates, or a problem that needs someone to step in, in certain situations. `Low` means no effect on messages, or only after a setup mistake. Whoever raises the decision fills it in.

## Plan

### Goal

<!-- What this achieves and why, in a few sentences -->

### Scope

| Scope | Item |
|---|---|
| In |  |
| Out |  |

### Steps

| Step | Area | What to do |
|---|---|---|
| 1 |  |  |

## Expected outcome

Each row must be something the validator can check. Only the validator fills in the last two columns, updating them each round.

| ID | Expected outcome | Met | Evidence |
|---|---|---|---|
| E1 |  |  |  |

### Tests to add or update

| Type | What it covers |
|---|---|
| Unit |  |
| Integration |  |

## What was done

Filled in by the implementer. Add rows for each round.

| Round | Step or decision | Changes | Commits | Different from the plan |
|---|---|---|---|---|
| 1 |  |  |  |  |

### Test results

The times are for the whole round of that agent, on its first row. The planner fills them in.

| Round | Run by | Command | Result | Time taken | Finished in time |
|---|---|---|---|---|---|
| 1 | implementer |  |  |  |  |
| 1 | validator |  |  |  |  |

## Validation

Filled in by the validator, one row per round.

| Round | Commits reviewed | Outcomes met | Generic content check | Result |
|---|---|---|---|---|
| 1 |  |  |  |  |

Result: `passed` or `decisions needed`.
