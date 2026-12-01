import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = {
    "LICENSE": ("MIT License", "Permission is hereby granted, free of charge"),
    "README.md": ("Original source and documentation", "[LICENSE](LICENSE)", "CC0-1.0"),
    "pyproject.toml": ('license = "MIT"', 'license-files = ["LICENSE"]'),
    "PROVENANCE.md": ("CC0-1.0", ".gitignore", "MIT grant", "LEARN-003"),
    "THIRD-PARTY-NOTICES.md": (
        "CC0-1.0",
        "github/gitignore",
        ".gitignore",
        "PySpark 3.5.8",
        "Apache License 2.0",
        "Py4J 0.10.9.9",
        "BSD 3-Clause",
        "pytest 8.4.2",
        "Ruff 0.14.14",
    ),
}

failures = []
for name, phrases in REQUIRED.items():
    path = ROOT / name
    if not path.is_file():
        failures.append(f"missing required file: {name}")
        continue
    content = path.read_text(encoding="utf-8")
    for phrase in phrases:
        if phrase not in content:
            failures.append(f"{name} is missing required license-scope text: {phrase}")

if failures:
    for failure in failures:
        print(f"ERROR: {failure}", file=sys.stderr)
    raise SystemExit(1)

print("MIT grant and CC0 third-party scope are documented consistently.")
