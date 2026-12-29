# Development workflow

Every change starts with a plan. One agent implements it, a different agent validates it, and the user decides on anything that was not in the plan.

## Roles

| Role | Does | Does not |
|---|---|---|
| User | Approves plans, decides on proposals, approves merges | |
| Planner | Writes the plan with the user | Change code |
| Implementer | Implements the approved plan and records what was done | Go beyond the plan, validate its own work |
| Validator | Reviews the changed code, runs all tests, records findings | Change code, approve its own proposals |

The implementer and the validator run in separate sessions with separate contexts. The validator starts from the plan file and the diff only, never from the implementer's conversation.

## Plan files

- One file per plan: `plans/NNN-short-name.md`, copied from `docs/plan-template.md`.
- It holds the plan, the expected outcome, what was done, the validation results and the decisions.
- Use the template's tables for lists, results and decisions. Use plain text where a table does not help, such as the goal.
- `plans/` is ignored by git. It exists only in this checkout, so every session must work here and not in a separate worktree or clone. Do not delete the folder: git cannot restore it.
- Never commit a plan or force-add one.

## Steps

1. **Plan** (`draft`). The planner fills in the goal, scope, steps, expected outcome and tests.
2. **Approve** (`approved`). The user approves the plan, which is decision D1 in the plan file. No code changes before this.
3. **Implement** (`implementing`). The implementer creates the branch `plan/NNN-short-name` from `main`, records the base commit, implements the plan, adds or updates tests, runs all tests, commits to that branch and fills in "What was done".
4. **Validate** (`validating`). The validator, in a new session:
   - reviews only the code changed since the base commit (after the first round, since the last validated commit);
   - runs all the tests, not only those for the changed code;
   - checks each expected outcome itself, treating "What was done" as a claim and not as proof;
   - checks that the changes are generic;
   - records the results, and adds each problem or improvement to the decisions table as `pending`.
5. **Decide** (`awaiting decision`). The user approves or rejects each pending decision.
   - If any is approved, an implementer makes only the approved changes, and the plan goes back to step 4 as a new round.
   - If none is approved, go to step 6. A failing test or an unmet expected outcome must be fixed, or explicitly accepted by the user.
6. **Finish** (`done`). When nothing is pending, the user approves the merge into `main`.

## Decisions

- Only the user approves or rejects, by answering in the session or by filling in the "User decision" column. Agents record the user's answer and never infer it.
- Every open decision has its own row marked `pending`, so the user can see what is waiting.
- Anyone who needs to deviate from the plan adds a decision and waits.
- Rows are never deleted. Rejected proposals stay, with the reason, and are not raised again without new information.

## Keep it generic

Nothing may identify a company, client, product, internal system or real environment. This applies to code, comments, tests, sample data, configuration, documentation, plans, branch names and commit messages.

- Use neutral names such as `service-a` and `example-topic`, and invented data.
- Never copy real messages, filters, hostnames, topics, certificates or credentials, even as examples.
- When bringing in existing code, review it first and leave business-specific files behind. Do not import old git history, because it can contain them.

## Releasing images

Images are published on Docker Hub, so treat everything in them as public. Every release, including a rebuild of an existing version, goes through these steps for each image:

1. **Record.** Copy `docs/release-template.md` to `plans/release-X.Y.Z.md`. Release only from `main`, with no uncommitted changes and all tests passing.
2. **Build** the image locally, without pushing it, and record its image ID.
3. **Validate.** The validator, in a new session, checks that exact image:
   - **No confidential content:** no keys, certificates, tokens, passwords, `.env` files, private configuration or business-specific content. Check the files in every layer, the environment variables, labels and build history. A secret deleted in a later layer is still public. Any finding, of any severity, blocks the release.
   - **Trivy:** scan with an up-to-date vulnerability database. Any `HIGH` or `CRITICAL` finding blocks the release, including those with no fix available.
4. **Approve.** The user approves the push of each release, after seeing the results.
5. **Push** the validated image itself. If it is rebuilt for any reason, go back to step 2.

Commands for the Trivy checks, both of which must exit with 0:

```bash
trivy image --scanners vuln --severity HIGH,CRITICAL --exit-code 1 IMAGE
```

```bash
trivy image --scanners secret --image-config-scanners secret --exit-code 1 IMAGE
```

Trivy does not recognise every secret or any business-specific content, so the manual check is always required.

- Do not hide findings with ignore files, severity changes or `--ignore-unfixed`. Fix them, for example by updating the dependency or base image, through a normal plan.
- Pass credentials and private configuration at run time. Never use `COPY`, `ARG` or `ENV` for them.
- Each image needs a `.dockerignore` that excludes everything except the files the build needs.
- If a secret is ever published, tell the user at once so it can be revoked. Deleting the image is not enough.
