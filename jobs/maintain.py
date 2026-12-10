import argparse
import logging
import sys
from collections.abc import Callable, Sequence
from typing import Any

from jobs.common import setup_logging, store_at
from lakelog.errors import Conflict
from lakelog.store import LocalStore
from lakelog.table import HOUR_MS, SMALL, TARGET, Table, picks

logger = logging.getLogger("lakelog.maintain")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="jobs.maintain")
    parser.add_argument("--table", default="data/wikimedia")
    parser.add_argument("--retention-hours", type=float, default=168.0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    setup_logging()
    store, root = store_at(args.table)
    retention_ms, dry = round(args.retention_hours * HOUR_MS), args.dry_run
    try:
        table = Table.open(store, root)
    except Exception as e:
        logger.exception("maintain failed: %r", e, extra={"lakelog": {"step": "open", "outcome": "failed"}})
        return 1

    def vacuum() -> object:
        found = table.vacuum(retention_ms, dry_run=dry)
        if isinstance(store, LocalStore):  # 01-log crash table: a torn put's temp file
            return found, store.sweep_temp(table.clock() - retention_ms, dry_run=dry)
        return found

    steps: list[tuple[str, Callable[[], object]]] = [
        ("compact", lambda: picks(table.snapshot(), SMALL, TARGET) if dry else table.compact()),
        ("checkpoint", lambda: "skipped: dry run" if dry else table.checkpoint()),
        ("vacuum", vacuum),
    ]
    failed = False
    for step, run in steps:  # every step runs even after one fails (05-pipeline section 5)
        record: dict[str, Any] = {"step": step, "dry_run": dry}
        try:
            record.update(outcome="done", result=run())
            logger.info("%s done", step, extra={"lakelog": record})
        except Conflict as e:  # a rival removed a picked file first; the next run re-picks
            record.update(outcome="conflict", error=repr(e))
            logger.warning("%s lost a conflict: %s", step, e.kind, extra={"lakelog": record})
        except Exception as e:
            failed = True
            record.update(outcome="failed", error=repr(e))
            logger.exception("%s failed: %r", step, e, extra={"lakelog": record})
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
