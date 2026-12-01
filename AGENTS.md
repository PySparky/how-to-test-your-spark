# Repository instructions — How to Test Your Spark

Read [README.md](README.md), `PROVENANCE.md`, and
`THIRD-PARTY-NOTICES.md` before changing the guide, fixtures, or examples.

## Repository purpose and boundaries

This repository teaches focused unit and local integration testing patterns
for PySpark. Keep examples small, deterministic, synthetic, and tied to the
version combinations actually tested here.

## Project tracking and recovery

Use the single private organization-level GitHub Project for strategic work
across all PySparky repositories. Keep issues in their owning repositories and
add active strategic work when you have maintainer access. Contributors without
Project access should use issues in the owning repository; board access is not
required to contribute. Do not create another organization, repository, team,
or local Kanban board. Follow the [organization project-tracking policy](https://github.com/PySparky/.github/blob/main/CONTRIBUTING.md#project-tracking-and-recovery).
For substantial work, use a private workspace `TASK.md` checklist; do not
create remote issues for temporary steps.

## Teaching and test boundaries

- Keep Spark actions explicit and assert deterministic results after an
  explicit ordering where needed.
- Use the existing session-scoped fixture and temporary-view cleanup pattern;
  do not introduce production writes or real user data.
- Preserve the CC0-1.0 scope of copied `.gitignore` material and retain
  dependency notices.
- Follow `mise.toml`, `pyproject.toml`, and `uv.lock`; run the repository's
  documented checks for relevant edits.
