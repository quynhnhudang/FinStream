"""Check the engine's output streams after a live run: seq numbers across
"trades" + "order_events", once duplicates are dropped, must be exactly
1..max with no gaps, and every duplicate must equal its original. Also
reports how far each consumer group has acknowledged.

  python scripts/stream_check.py REDIS_PORT
"""
import json
import sys

import redis

r = redis.Redis(port=int(sys.argv[1]), decode_responses=True)
# One MULTI/EXEC so both streams are read at the same instant: the engine
# may still be writing, and reading them one after the other would show
# false gaps.
pipe = r.pipeline(transaction=True)
pipe.xrange("trades")
pipe.xrange("order_events")
snapshot = pipe.execute()
by_seq, dups, mismatched = {}, 0, 0
for entries in snapshot:
    for _, fields in entries:
        ev = json.loads(fields["data"])
        if ev["seq"] in by_seq:
            dups += 1
            mismatched += by_seq[ev["seq"]] != ev
        by_seq[ev["seq"]] = ev
top = max(by_seq, default=0)
gaps = top - len(by_seq)
groups = {}
for stream in ("orders", "trades", "order_events"):
    for g in r.xinfo_groups(stream):
        groups[f"{stream}/{g['name']}"] = {"pending": g["pending"], "lag": g.get("lag")}
ok = gaps == 0 and mismatched == 0 and top > 0
print(json.dumps({"events": len(by_seq), "max_seq": top, "gaps": gaps, "duplicates": dups,
                  "mismatched_duplicates": mismatched, "groups": groups, "ok": ok}))
sys.exit(0 if ok else 1)
