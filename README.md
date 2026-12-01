# How to Test Your Spark Code

Small, runnable examples for testing PySpark code with ordinary Python unit tests
and a local Spark session. All example data is synthetic; tests do not use a
cloud service or production data.

## Quick start

Install the pinned runtimes and sync the locked Python environment:

```bash
mise install
mise run setup
mise run check
```

`mise run test` runs the suite on its own. `mise run format` applies Ruff formatting;
`mise run format-check` checks formatting without changing files.

The checked tuple is Python 3.10.22 or 3.11.18, PySpark/Spark 3.5.8, and Temurin
Java 17.0.21.1+2. The project targets Python 3.10 and 3.11 because those are the
Python versions exercised with this Spark release in CI.

## What the tests demonstrate

[`examples.py`](examples.py) contains a lazy table-read and projection function.
The unit test uses a mock to check that the function passes the requested table and
column to Spark. This is useful for testing call wiring without starting a JVM; it
does not prove Spark can analyze or execute the query.

The integration test creates a DataFrame from an explicit schema and synthetic
rows, registers it as a local temporary view, and calls the same function using a
real Spark session. It checks the selected schema and values. `collect()` is an
intentional action over two local rows, and `orderBy()` makes the expected order
explicit because Spark does not promise row order without it.

The shared `spark` fixture uses `local[1]`, disables the Spark UI, fixes the
shuffle partition count and session time zone, and starts only once per pytest
process. The `temporary_view` fixture gives each test its own view name and drops
the view at teardown. The session is stopped after the suite.

## Project files

- `pyproject.toml` declares project and development-tool metadata.
- `uv.lock` pins the full test environment, including PySpark and Py4J.
- `mise.toml` pins Python, Java, and uv and provides common tasks.
- `.github/workflows/tests.yml` runs the Spark suite on both supported Python
  versions; the separate license workflow also checks release tags.

The repository's MIT license covers original examples and documentation. The
Python `.gitignore` template remains CC0-1.0; see [PROVENANCE.md](PROVENANCE.md)
and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

## License

Original source and documentation in this repository are licensed under the MIT License; see [LICENSE](LICENSE). The GitHub Python ignore template in .gitignore retains its separate CC0-1.0 provenance. See [PROVENANCE.md](PROVENANCE.md) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) for scope details.
