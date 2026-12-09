import os, sys, uuid, threading, multiprocessing as mp, tempfile, time

class VersionExists(Exception): pass

def put_if_absent(root, key, data):
    tmpdir = os.path.join(root, ".lakelog-tmp"); os.makedirs(tmpdir, exist_ok=True)
    final = os.path.join(root, key); os.makedirs(os.path.dirname(final), exist_ok=True)
    tmp = os.path.join(tmpdir, uuid.uuid4().hex)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        os.write(fd, data); os.fsync(fd)
    finally:
        os.close(fd)
    try:
        os.link(tmp, final)
    except FileExistsError:
        raise VersionExists(key) from None
    finally:
        os.unlink(tmp)
    dfd = os.open(os.path.dirname(final), os.O_RDONLY); os.fsync(dfd); os.close(dfd)

KEY = "t/_log/00000000000000000001.json"
SIZE = 4 << 20   # 4 MB payload so a torn read would be visible

def payload(i): return (f"{i:04d}".encode() * (SIZE // 4))

def attempt(root, i):
    try: put_if_absent(root, KEY, payload(i)); return i
    except VersionExists: return None

def reader(root, stop, bad):
    p = os.path.join(root, KEY)
    while not stop.is_set():
        try: b = open(p, "rb").read()
        except FileNotFoundError: continue
        if len(b) != SIZE or b != b[:4] * (SIZE // 4): bad.append(len(b))

def run_threads(rounds):
    winners_ok = torn = leftovers = 0
    for _ in range(rounds):
        root = tempfile.mkdtemp(dir=".")
        stop, bad = threading.Event(), []
        rs = [threading.Thread(target=reader, args=(root, stop, bad)) for _ in range(4)]
        [r.start() for r in rs]
        res = []; barrier = threading.Barrier(16)
        def go(i):
            barrier.wait(); res.append(attempt(root, i))
        ts = [threading.Thread(target=go, args=(i,)) for i in range(16)]
        [t.start() for t in ts]; [t.join() for t in ts]
        stop.set(); [r.join() for r in rs]
        w = [r for r in res if r is not None]
        winners_ok += len(w) == 1 and open(os.path.join(root, KEY), "rb").read() == payload(w[0])
        torn += len(bad); leftovers += len(os.listdir(os.path.join(root, ".lakelog-tmp")))
    return winners_ok, torn, leftovers

def proc_go(args):
    root, i, ev = args
    ev.wait(); return attempt(root, i)

def run_procs(rounds):
    winners_ok = torn = leftovers = 0
    ctx = mp.get_context("spawn")
    with ctx.Manager() as m:
        for _ in range(rounds):
            root = tempfile.mkdtemp(dir=".")
            stop, bad = threading.Event(), []
            rs = [threading.Thread(target=reader, args=(root, stop, bad)) for _ in range(4)]
            [r.start() for r in rs]
            ev = m.Event()
            with ctx.Pool(16) as pool:
                ar = pool.map_async(proc_go, [(root, i, ev) for i in range(16)])
                time.sleep(0.3); ev.set(); res = ar.get()
            stop.set(); [r.join() for r in rs]
            w = [r for r in res if r is not None]
            winners_ok += len(w) == 1 and open(os.path.join(root, KEY), "rb").read() == payload(w[0])
            torn += len(bad); leftovers += len(os.listdir(os.path.join(root, ".lakelog-tmp")))
    return winners_ok, torn, leftovers

if __name__ == "__main__":
    print("threads 16x200 rounds: exactly-one-winner rounds=%d torn_reads=%d temp_left=%d" % run_threads(200))
    print("procs   16x30 rounds:  exactly-one-winner rounds=%d torn_reads=%d temp_left=%d" % run_procs(30))
