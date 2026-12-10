import json, time
from sse_probe_lib import read
from sse_probe2_lib import rewind

first = read(1200)
pairs = [i for i in range(len(first) - 1) if first[i][0] == first[i + 1][0]]
print("run 1:", len(first), "events; pairs sharing one SSE id:", len(pairs))
print("per-topic dt going backward within run 1:", {t: sum(1 for a, b in zip(x, x[1:]) if b < a) for t in {e[3] for e in first} for x in [[e[2] for e in first if e[3] == t]]})
print("per-topic offsets contiguous:", {t: all(b - a == 1 for a, b in zip(x, x[1:])) for t in {e[3] for e in first} for x in [[e[4] for e in first if e[3] == t]]})
tested = 0
for i in pairs:
    if tested == 3: break
    tested += 1
    cut = first[i]
    after = first[i + 1 : i + 1 + 200]
    for ms in (0, 1, 1000, 5000):
        time.sleep(2)
        got = read(2500, last_id=rewind(cut[0], ms))
        ids = {e[1] for e in got}
        missing = [(k, a[2], a[3].split(".")[0], a[4]) for k, a in enumerate(after) if a[1] not in ids]
        redelivered = sum(1 for e in first[: i + 1] if e[1] in ids)
        print(f"cut idx {i} dt {cut[2]} {cut[3].split('.')[0]} off {cut[4]} id {cut[0]}; rewind {ms} ms: missing {len(missing)}/{len(after)} {missing[:4]}; redelivered {redelivered}; resumed first {got[0][2:5]}")
