import json, sys, datetime
rows = [json.loads(l) for l in open(sys.argv[1])]
ms = [int(datetime.datetime.fromisoformat(r["meta"]["dt"].replace("Z", "+00:00")).timestamp() * 1000 + 0.5) for r in rows]
cur = [max(e["timestamp"] for e in json.loads(r["_cursor"]) if "timestamp" in e and e["topic"].startswith("codfw")) for r in rows]
print("pairs sharing one SSE id:", [i for i in range(299) if rows[i]["_cursor"] == rows[i + 1]["_cursor"]])
for rewind in (0, 1, 1000):
    lost, cuts, redelivered = 0, [], 0
    for i in range(299):  # cut after line i; measured server rule: resume at the first event with dt >= id timestamp
        start = next((j for j in range(300) if ms[j] >= cur[i] - rewind), 300)
        if start > i + 1:
            lost += start - i - 1; cuts.append(i)
        redelivered += max(0, i + 1 - start)
    print(f"rewind {rewind} ms: cut points that lose events {len(cuts)}/299 {cuts[:20]}, events lost {lost}, mean redelivered {redelivered/299:.1f}")
