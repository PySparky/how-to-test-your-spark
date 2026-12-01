from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = {
    "LICENSE": ("MIT License", "Permission is hereby granted, free of charge"),
    "README.md": ("Original source and documentation", "[LICENSE](LICENSE)", "CC0-1.0"),
    "PROVENANCE.md": ("CC0-1.0", ".gitignore", "MIT grant"),
    "THIRD-PARTY-NOTICES.md": ("CC0-1.0", "github/gitignore", ".gitignore"),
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
