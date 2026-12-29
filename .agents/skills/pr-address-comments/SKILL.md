---
name: pr-address-comments
description: >-
  Checks out an existing GitHub Pull Request branch, fetches all general and inline review
  comments, plans fixes with the user, implements and verifies each fix, commits with atomic
  Conventional Commits, pushes to the PR branch, and posts a resolution summary comment on
  GitHub. Use whenever the user asks to address PR feedback (e.g., "/pr-address-comments 29").
---

# Address Pull Request Review Comments (`pr-address-comments`)

Resolve GitHub PR review feedback systematically without skipping verification or self-merging.

## Step 1: Sync Branch & Read Feedback
1. Accept a `<PR_NUMBER>` from the user (ask if missing).
2. Check out the PR branch locally:
   ```powershell
   gh pr checkout <PR_NUMBER>
   ```
3. Fetch **all** review feedback — general comments, review bodies, and inline line-level comments:
   ```powershell
   gh pr view <PR_NUMBER> --comments
   gh api repos/{owner}/{repo}/pulls/<PR_NUMBER>/comments --paginate
   gh api repos/{owner}/{repo}/pulls/<PR_NUMBER>/reviews --paginate
   ```

## Step 2: Plan Fixes
- Enumerate every requested change and inline comment (file path, line number, reviewer ask).
- Present the planned fix for each item clearly to the user **before** editing files.
- If any comment is ambiguous or conflicts with requirements, ask the user first.

## Step 3: Implement & Verify
1. Apply each fix cleanly, respecting `docs/data-contract.md` and `docs/sources.md`.
2. Re-run relevant verification:
   - Docker/Compose changes: `docker compose --env-file .env.example config --quiet` (and rebuild/smoke-test if container images or Spark jobs changed).
   - Python tests (where present): `pytest -v`.
   - Notebooks/mappings: re-verify real outputs in the target runtime.

## Step 4: Atomic Commits, Push & Reply on the PR
1. Check `git status --short` to ensure no `.env`, `sources/`, or unrelated files are staged.
2. Make **atomic Conventional Commits** describing the review fixes (one logical unit per commit).
3. Push directly to the PR branch (never to `main`):
   ```powershell
   git push
   ```
4. Post a concise summary comment on the PR listing each addressed comment, the commit SHA(s), and exact verification results:
   ```powershell
   gh pr comment <PR_NUMBER> --body "<summary of fixes>"
   ```
5. **Do not merge the PR yourself** — notify the user that fixes are pushed and ready for re-review.
