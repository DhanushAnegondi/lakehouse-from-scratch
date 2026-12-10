import json, time
from sse_probe_lib import read

def rewind(sse_id, ms):
    return json.dumps([{**e, "timestamp": e["timestamp"] - ms} if "timestamp" in e else e for e in json.loads(sse_id)], separators=(",", ":"))

first = read(900)
pairs = [i for i in range(len(first) - 1) if first[i][0] == first[i + 1][0]]
print("run 1:", len(first), "events; adjacent pairs sharing one SSE id:", len(pairs))
for i in pairs[:3]:
    cut = first[i]
    after = [e[1] for e in first[i + 1 : i + 1 + 150]]
    for ms in (0, 1):
        time.sleep(2)
        got = read(1500, last_id=rewind(cut[0], ms))
        ids = {e[1] for e in got}
        missing = [k for k, a in enumerate(after) if a not in ids]
        redelivered = sum(1 for e in first[: i + 1] if e[1] in ids)
        print(f"cut after index {i}, cursor rewound {ms} ms: missing {len(missing)} of next {len(after)}; redelivered from before the cut: {redelivered}")

now = int(time.time() * 1000)
for days in (5, 20, 45, 400):
    old = json.dumps([{"topic": t, "partition": 0, "timestamp": now - days * 86400_000} for t in ("eqiad.mediawiki.recentchange", "codfw.mediawiki.recentchange")])
    try:
        got = read(3, last_id=old, secs=20)
        print(f"Last-Event-ID {days} d old -> first event dt {got[0][2]} (now {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())})")
    except Exception as e:
        print(f"Last-Event-ID {days} d old -> {e!r}")
    time.sleep(2)
