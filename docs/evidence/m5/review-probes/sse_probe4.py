import json, time, datetime
from sse_probe_lib import read
from sse_probe2_lib import rewind
ms_of = lambda s: int(datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000 + 0.5)
first = read(2500, secs=90)
late, hi = [], 0
for e in first:
    t = ms_of(e[2]); late.append(max(0, hi - t)); hi = max(hi, t)
print("run 1:", len(first), "events; events with dt behind an earlier event:", sum(1 for x in late if x), "max lateness ms:", max(late), sorted(late)[-8:])
pairs = [i for i in range(len(first) - 1) if first[i][0] == first[i + 1][0]][:7]
for i in pairs:
    cut, after = first[i], first[i + 1 : i + 1 + 200]
    for ms in (1, 100):
        time.sleep(1.5)
        got = read(4000, last_id=rewind(cut[0], ms), secs=60)
        ids = {e[1] for e in got}
        missing = [(k, a[2], a[4]) for k, a in enumerate(after) if a[1] not in ids]
        print(f"cut idx {i} dt {cut[2]} off {cut[4]} prev dt {first[i-1][2]}; rewind {ms} ms: missing {len(missing)}/{len(after)} {missing[:3]}; resumed first {got[0][2]} off {got[0][4]}; read {len(got)}")
