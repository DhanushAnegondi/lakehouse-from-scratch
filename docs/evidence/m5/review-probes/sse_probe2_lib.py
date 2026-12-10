import json
def rewind(sse_id, ms):
    return json.dumps([{**e, "timestamp": e["timestamp"] - ms} if "timestamp" in e else e for e in json.loads(sse_id)], separators=(",", ":"))

