# Third-party notices

## GitHub Python ignore template

The existing .gitignore contains material from the Python template in [github/gitignore](https://github.com/github/gitignore). That repository identifies the templates as CC0-1.0. This separate dedication is preserved; .gitignore is outside this repository's MIT license scope. The exact copied upstream revision is unknown.

## Locked development and test dependencies

The environment in `uv.lock` installs [PySpark 3.5.8](https://pypi.org/project/pyspark/3.5.8/) under Apache License 2.0, including [Py4J 0.10.9.9](https://github.com/py4j/py4j/blob/0.10.9.9/LICENSE.txt) under its BSD 3-Clause license. It also installs [pytest 8.4.2](https://github.com/pytest-dev/pytest/blob/8.4.2/LICENSE) and [Ruff 0.14.14](https://pypi.org/project/ruff/0.14.14/), each under the MIT license.

These are separately installed development/test tools, not source or binary files vendored by this repository. Their distributions retain their upstream license files and notices. No third-party implementation source is copied into the Python examples.
