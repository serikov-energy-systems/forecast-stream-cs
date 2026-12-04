"""Inject known defects into a clean JSON Lines file; prints how many of each were injected."""
import json
import random
import sys
from collections import Counter

lines = open(sys.argv[1], "rb").read().splitlines()
rng = random.Random(1)
events = [json.loads(x) for x in lines]
groups = {}
for i, e in enumerate(events):
    groups.setdefault((e["run_id"], e["tech"]), []).append(i)
used, n, extra = set(), Counter(), []

# a stuck feed: eight consecutive hours with one value, in three onshore series
for key in [k for k in groups if k[1] == "onshore"][:3]:
    block = sorted(groups[key], key=lambda i: events[i]["ts_utc"])[4:12]
    value = events[block[0]]["forecast_mw"]
    for i in block:
        events[i]["forecast_mw"] = value
        lines[i] = json.dumps(events[i], sort_keys=True).encode()
    used.update(block)
    n["frozen"] += len(block)

free = [i for i in range(len(lines)) if i not in used]
rng.shuffle(free)


def take(count):
    chosen = free[:count]
    del free[:count]
    return chosen


def change(reason, count, **fields):
    for i in take(count):
        e = dict(events[i], **fields)
        lines[i] = json.dumps({k: v for k, v in e.items() if v != "DROP"}, sort_keys=True).encode()
        n[reason] += 1


for i in take(5):
    lines[i] = lines[i][:40]
    n["not_json"] += 1
change("schema", 5, schema="forecast.v2")
change("field", 5, forecast_mw="DROP")
change("field", 5, capacity_mw="many")
change("tech", 5, tech="hydro")
change("range", 5, forecast_mw=-5.0)
change("range", 5, forecast_mw=1e9)
change("time", 5, delivery_date="2000-01-01")
removed = set(take(5))  # hours that never arrive
for i in take(10):
    extra.append(lines[i])
    n["duplicate"] += 1
for i in take(10):
    extra.append(json.dumps(dict(events[i], forecast_mw=events[i]["forecast_mw"] / 2 + 1), sort_keys=True).encode())
    n["conflicting_duplicate"] += 1
with open(sys.argv[2], "wb") as out:
    out.write(b"".join(x + b"\n" for x in [y for i, y in enumerate(lines) if i not in removed] + extra))
print(dict(n), "defective messages", sum(n.values()), "removed hours", len(removed))
