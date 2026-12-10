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

