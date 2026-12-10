import json, sys, time, urllib.request
URL = "https://stream.wikimedia.org/v2/stream/recentchange"
UA = "sse-resume-probe/0.1 (design review prototype) python-urllib/3"

def read(n, last_id=None, secs=40):
    h = {"User-Agent": UA, "Accept": "text/event-stream"}
    if last_id:
        h["Last-Event-ID"] = last_id
    out, cur, t0 = [], None, time.time()
    with urllib.request.urlopen(urllib.request.Request(URL, headers=h), timeout=30) as r:
        for raw in r:
            line = raw.decode().rstrip("\n")
            if line.startswith("id: "):
                cur = line[4:]
            elif line.startswith("data: "):
                ev = json.loads(line[6:])
                m = ev.get("meta", {})
                if m.get("domain") == "canary":
                    continue
                out.append((cur, m.get("id"), m.get("dt"), m.get("topic"), m.get("offset")))
                if len(out) >= n or time.time() - t0 > secs:
                    break
    return out

first = read(600)
print("first run", len(first), first[0][2], first[-1][2])
pairs = [i for i in range(len(first) - 1) if first[i][0] == first[i + 1][0]]
print("adjacent pairs sharing one SSE id:", len(pairs), "of", len(first) - 1)
lost_total = 0
for i in pairs[:4]:
    cut = first[i]
    after = [e[1] for e in first[i + 1 : i + 1 + 150]]
    time.sleep(2)
    got = read(1500, last_id=cut[0])
    ids = {e[1] for e in got}
    missing = [k for k, a in enumerate(after) if a not in ids]
    redelivered = sum(1 for e in first[: i + 1] if e[1] in ids)
    lost_total += len(missing)
    print(f"cut after index {i} (dt {cut[2]}, topic {cut[3]}): resumed first dt {got[0][2]}; "
          f"of the next {len(after)} events of run 1, missing on resume: {len(missing)} at positions {missing[:10]}; "
          f"sibling (same SSE id, position 0) delivered: {after[0] in ids}; redelivered from before the cut: {redelivered}")
print("TOTAL events lost across cuts:", lost_total)
