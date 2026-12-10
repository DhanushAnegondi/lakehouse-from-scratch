"""Apply one mutation per M3 suite, run that suite, record the outcome, restore the file."""

import subprocess
import sys
from pathlib import Path

MUTATIONS = [
    ("tests/unit/test_checkpoint_codec.py", "decode skips the header count check",
     "src/lakelog/checkpoint.py",
     "if not len(kept[column]) == len(found[column]) == header[count]:",
     "if not len(kept[column]) == len(found[column]):"),
    ("tests/property/test_checkpoint_property.py", "decode drops the Txn cursor",
     "src/lakelog/checkpoint.py",
     'Txn(**_non_null(r))',
     'Txn(**_non_null(r) | {"cursor": None})'),
    ("tests/test_checkpoint_read.py", "latest trusts a regressed or frozen pointer (returns at the first cut)",
     "src/lakelog/log.py",
     "        if len(winners) < STALE:\n            return snap",
     "        if len(winners) <= STALE:\n            return snap"),
    ("tests/test_checkpoint_write.py", "the hook always rebuilds from txn.read, even far behind",
     "src/lakelog/table.py",
     "        if version - base.version > INTERVAL:",
     "        if False:"),
    ("tests/test_time_travel.py", "version_at uses < instead of <= (as_of off by one)",
     "src/lakelog/log.py",
     "(mid, hi) if stamp <= as_of else (lo, mid)",
     "(mid, hi) if stamp < as_of else (lo, mid)"),
    ("tests/test_checkpoint_perf.py", "a pinned load skips c1 and anchors from a LIST",
     "src/lakelog/log.py",
     "        base = read_checkpoint(store, root, Version(version - version % INTERVAL))\n        if base is None:",
     "        if base is None:"),
    ("tests/test_checkpoint_equivalence.py", "scan iterates snapshot files unsorted",
     "src/lakelog/table.py",
     "parts = [self._read(p) for p in sorted(snap.files)]",
     "parts = [self._read(p) for p in snap.files]"),
    ("tests/unit/test_actions_arrow_safe.py", "the int64 bound in the action constructors is dropped",
     "src/lakelog/actions.py",
     "i >= 2**63 for i in ints",
     "i >= 2**64 for i in ints"),
    ("tests/integration/test_minio_checkpoints.py", "write_checkpoint never moves the pointer",
     "src/lakelog/log.py",
     "    store.put(pointer_key(root), json.dumps(",
     "    0 and store.put(pointer_key(root), json.dumps("),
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
