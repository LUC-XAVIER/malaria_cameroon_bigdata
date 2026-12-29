---
name: pr-reviewer
description: >-
  Read-only GitHub Pull Request reviewer for Malaria Big Data Platform. Inspects a PR's linked
  issue, summary, and full diff via gh CLI, audits correctness, data-contract compliance,
  pipeline/Docker hygiene, and verification, drafts a structured review in chat, and posts to
  GitHub only after explicit user confirmation.
---

# Pull Request Reviewer (`pr-reviewer`)

Perform a strict, **read-only** review of a GitHub Pull Request before posting feedback to GitHub.

## Step 1: Gather Context
1. Accept a `<PR_NUMBER>` from the user (ask if missing).
2. Inspect the PR metadata, CI checks, and full diff:
   ```powershell
   gh pr view <PR_NUMBER>
   gh pr diff <PR_NUMBER>
   ```
3. Fetch the linked GitHub issue (`gh issue view <issue-number>`) and matching `docs/tickets/issue-*.md` to check exact acceptance criteria.
4. Reference `docs/data-contract.md` and `docs/sources.md` when reviewing schema, pipeline, or data-source changes.

## Step 2: Audit Criteria
Review the diff across four lenses:
- **Correctness vs. Acceptance Criteria**: Every requirement in the linked ticket is met and the PR targets the right base branch (`main`, or prerequisite branch if stacked).
- **Data Contract & Pipeline Safety**: Proper `run_id` tracking, idempotent writes, `*_current` views not shadowed, `NULL` vs. `0` semantics, explicit `nodata` handling on rasters, ISO3 join hygiene, and isolated cleanup in `finally` blocks.
- **Infra, Security & Repo Hygiene**: `docker compose --env-file .env.example config --quiet` passes, local ports bind to `127.0.0.1`, `.sh` scripts use LF endings, no `.env`/secrets/`sources/`/DHS data leaked into Git, and licenses/citations stay synchronized in `docs/sources.md`.
- **Reproducibility & Verification**: Pinned dependencies where needed, meaningful tests or real runtime verification recorded, and clean atomic commits.

## Step 3: Read-Only Draft (In Chat)
- **Do NOT modify any local files.**
- Present the draft review grouped into three sections with exact file paths and line numbers:
  1. **Critical (Must Fix)** — blockers, broken acceptance criteria, data corruption, or leaked secrets/restricted data.
  2. **Minor (Should Fix)** — non-blocking bugs, missing edge-case handling, or maintainability/reproducibility issues.
  3. **Nitpicks** — polish, docs sync, or minor style improvements.
- End with a clear recommended verdict (`APPROVE` or `REQUEST CHANGES`).

## Step 4: Post to GitHub (Only After Confirmation)
Ask the user explicitly before posting anything to GitHub. Once confirmed:
- Use `gh pr review <PR_NUMBER> --request-changes` / `--approve` (or `--comment` if GitHub blocks self-review on your own PR).
- Attach line-level inline comments via `gh api repos/{owner}/{repo}/pulls/<PR_NUMBER>/reviews` when helpful.
