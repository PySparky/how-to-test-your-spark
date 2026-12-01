# Provenance and license scope

## Original PySparky work

Before the LEARN-003 changes, the repository history contained three commits: c80d17b6ea167f15647c22662af077ada350cc04 (2025-04-09), e1719a3f80d0c70caedea97cc59fc94dafdc1366 (2025-04-10), and e85629839725fdcb7d92d9b7a70490ce6efb51ce (2025-05-09). All three record Cenz Wong's GitHub noreply author identity, and no other contributor identity appears in that history. Review of the tracked source and tests found no copied third-party implementation code. This supports the maintainer's MIT grant for the original repository content; Git author metadata is recorded as provenance evidence, not as a separate rights assignment. Reviewed 2026-12-01.

The MIT grant covers original repository code and documentation, including the LEARN-003 examples and testing guide added on 2026-12-01. Those additions were written from the independently authored task requirements and public PySpark API behavior; no legacy core implementation or third-party example code was copied. The existing .gitignore is excluded from the MIT grant.

## Existing ignore template

The .gitignore contains material from GitHub's Python ignore template. Its exact upstream revision was not recorded. It remains under the upstream CC0-1.0 dedication; adding the repository MIT license does not change that separate provenance.

## Packaging

The repository-level `AGENTS.md` is original PySparky project guidance based
on issue #11 and the owner's one-board decision. It is part of the existing
MIT documentation scope and does not change the separate CC0-1.0 `.gitignore`
terms.

This repository is an educational example, not a published Python package. `pyproject.toml` records the MIT scope and the locked local test environment; no package artifact or PyPI release is produced. Development/test dependency license scopes are recorded in [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).
