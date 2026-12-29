---
name: implement
description: >-
  End-to-end implementation workflow for a GitHub issue or ticket in Malaria Big Data Platform
  (LUC-XAVIER/malaria_cameroon_bigdata). Use whenever the user asks to implement an issue
  (e.g. "implement #12", "work on T14", "build #15") from branch creation to Pull Request.
---

# Implement Ticket (`implement`)

Execute a GitHub issue end-to-end for **Malaria Big Data Platform** (`Spark`, `PostgreSQL`, `MinIO`, `Airflow`, `Superset`).

## Step 1: Fetch & Confirm the Ticket
1. Fetch the GitHub issue (`gh issue view <issue-number>`) and read the matching spec in `docs/tickets/issue-*.md`.
2. Check upstream prerequisites in `docs/tickets/ticket-dependencies.mmd`. If a dependency is still open, confirm with the user whether to stack on that branch or wait.
3. State clearly before starting:
   - Issue number, ticket ID (`T01`–`T24`), and exact title
   - Acceptance criteria and files to create/update

## Step 2: Create a Feature Branch & Update Kanban
- Never commit feature work directly to `main`.
- Ensure the working tree is clean (`git status --short`), then create a feature branch (e.g., `feat/<member>-t<nn>` from `main`, or stacked off a prerequisite branch if agreed).
- Move the issue's Kanban card on Project #1 to **In progress**.

## Step 3: Implement Cleanly
- Follow `docs/data-contract.md` (`run_id` on every table, uppercase `iso3`, `NULL` for missing values never `0`, idempotent loads, `*_current` views never shadowed by test runs).
- Follow `docs/sources.md` (never commit `.env`, credentials, raw datasets in `sources/`, or DHS microdata; keep shell scripts in LF line endings).
- Keep code modular and reproducible (pinned versions, explicit `nodata` on rasters, UTF-8 I/O).

## Step 4: Verify
Run the checks relevant to the files you changed:
- Docker/Compose changes:
  ```powershell
  docker compose --env-file .env.example config --quiet
  ```
- Python code with tests:
  ```powershell
  pytest -v
  ```
- Spark / PostgreSQL / MinIO pipeline changes: run an isolated end-to-end smoke test against the local Docker stack and clean up temporary containers/volumes afterward.

## Step 5: Atomic Commits, Push & Open PR
1. Verify workspace hygiene (`git status --short`) — confirm no `.env`, `sources/`, or raw data files are staged.
2. Commit using **atomic Conventional Commits** (one logical change per commit, e.g. `feat(t14): ...`, `fix(spark): ...`, `docs(t14): ...`).
3. Push the branch and open a Pull Request (`gh pr create`) with:
   - `Closes #<issue-number>`
   - Summary of changes and exact verification results
   - Reviewer assigned per team rotation (*Joan ↔ Xavier ↔ Amine ↔ Leslie*)
4. Move the Kanban card to **In review**.
5. **Do not merge the PR yourself** — wait for review and explicit user approval.
