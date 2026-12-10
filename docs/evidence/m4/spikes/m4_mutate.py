"""Apply one mutation per new M4 suite, run that suite, record the outcome, restore the file."""

import subprocess
import sys
from pathlib import Path

MUTATIONS = [
    ("tests/unit/test_stats.py", "may_match ignores nulls (no all-null skip)",
     "src/lakelog/stats.py",
     "    if type(n) is int and nulls == n:",
     "    if False:"),
    ("tests/property/test_stats_property.py", "_upper truncates the string max without incrementing it",
     "src/lakelog/stats.py",
     "    return head[:-1] + chr(0xE000 if last == 0xD7FF else last + 1)",
     "    return s[:PREFIX]"),
    ("tests/test_schema_evolution.py", "_read maps an old file's columns by name, not by field id",
     "src/lakelog/table.py",
     "    found = {_field_id(f): (f, a) for f, a in zip(fields, arrays, strict=True)}\n"
     "    by_id = {_field_id(t): t for t in targets}",
     "    found = {f.name: (f, a) for f, a in zip(fields, arrays, strict=True)}\n"
     "    by_id = {t.name: t for t in targets}"),
    ("tests/test_pruning.py", "delete_where keeps every live file in its read set, not only the survivors",
     "src/lakelog/table.py",
     "                frozenset(survivors),",
     "                frozenset(read.files),"),
    ("tests/integration/test_minio_pruning.py", "scan reads every live file (no pruning)",
     "src/lakelog/table.py",
     "if terms is None or may_match(snap.files[p].stats, terms)]",
     "if terms is None or True or may_match(snap.files[p].stats, terms)]"),
]
if len(sys.argv) > 1:
    MUTATIONS = [m for m in MUTATIONS if m[0] in sys.argv[1:]]

for suite, what, path, old, new in MUTATIONS:
    source = Path(path)
    original = source.read_text()
    assert original.count(old) == 1, (path, old)
    source.write_text(original.replace(old, new))
    try:
        run = subprocess.run(
            ["uv", "run", "pytest", "-q", "-p", "no:cacheprovider", "--tb=no", "-rf", "-m", "", suite],
            capture_output=True, text=True,
        )
    finally:
        source.write_text(original)
    lines = [l for l in run.stdout.splitlines() if l.startswith("FAILED") or " passed" in l or " failed" in l]
    print(f"## {what}\n$ {path}: {old.strip()!r} -> {new.strip()!r}\n$ uv run pytest -q {suite}")
    print("\n".join(lines[:6] + (["..."] if len(lines) > 7 else []) + lines[-1:]))
    print(f"RESULT: {'KILLED' if run.returncode else 'SURVIVED'} (exit {run.returncode}); restored\n", flush=True)
