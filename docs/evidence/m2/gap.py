"""Does a directory LIST taken while writers link new commit files ever show version k+1 without k?
Writers publish with os.link (LocalStore's primitive) but skip fsync so the run is short."""
import os, sys, tempfile, threading, time
from pathlib import Path
from lakelog.store import LocalStore
from lakelog.log import COMMIT_NAME, commit_key, list_versions

mode, pre, total, readers = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
store = LocalStore(Path(tempfile.mkdtemp(dir=sys.argv[5])))
logdir = store.root / "t" / "_log"
logdir.mkdir(parents=True)
src = store.root / "src"; src.write_bytes(b"x")
for v in range(pre):
    os.link(src, store.root / commit_key("t", v))
done = threading.Event()
gaps, lists = [], [0]

def writer():
    for v in range(pre, pre + total):
        os.link(src, store.root / commit_key("t", v))
        if v % 50 == 0: time.sleep(0.001)
    done.set()

def reader():
    floor = f"{pre - 1:020d}.json"
    while not done.is_set():
        if mode == "listdir":
            found = sorted(int(n[:20]) for n in os.listdir(logdir) if COMMIT_NAME.fullmatch(n) and n > floor)
        else:
            found = [v for v in list_versions(store, "t") if v >= pre]
        lists[0] += 1
        if found and found != list(range(pre, found[-1] + 1)):
            gaps.append((sorted(set(range(pre, found[-1] + 1)) - set(found))[:3], found[-1]))

ts = [threading.Thread(target=writer)] + [threading.Thread(target=reader) for _ in range(readers)]
t0 = time.perf_counter()
[t.start() for t in ts]; [t.join() for t in ts]
print(f"{mode}: pre={pre} +{total} commits, {lists[0]} lists, {len(gaps)} lists with a gap, wall {time.perf_counter()-t0:.1f}s; first (missing, max seen): {gaps[:3]}")
