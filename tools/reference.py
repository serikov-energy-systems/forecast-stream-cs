"""The same rules written independently in Python, and the comparison with the C# result.

1. Contract rules: the decode() of de-weather-to-power, if installed, must reject the same messages as the
   contract part of the C# service.
2. All rules: accepted rows, their values and the rejection count per reason must be identical.
"""
import csv
import json
import math
import sys
from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo

FIELDS = ("run_id", "run_created_at", "delivery_date", "status", "ts_utc", "tech")
CONTRACT = {"not_json", "schema", "field", "tech", "range"}


def number(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def no_constant(name):
    raise ValueError(name)


def parse(value):
    try:
        e = json.loads(value, parse_constant=no_constant)
    except ValueError:
        return None, "not_json"
    if not isinstance(e, dict) or e.get("schema") != "forecast.v1":
        return None, "schema"
    if not all(isinstance(e.get(f), str) for f in FIELDS) or not all(number(e.get(f)) for f in ("forecast_mw", "capacity_mw")):
        return None, "field"
    if e["tech"] not in ("onshore", "offshore", "solar"):
        return None, "tech"
    if not 0 <= e["forecast_mw"] <= e["capacity_mw"]:
        return None, "range"
    try:
        ts, created = datetime.fromisoformat(e["ts_utc"]), datetime.fromisoformat(e["run_created_at"])
        local = ts.astimezone(ZoneInfo("Europe/Berlin")).date().isoformat()
    except ValueError:
        return None, "time"
    if ts.tzinfo is None or created.tzinfo is None or ts.minute or ts.second or local != e["delivery_date"]:
        return None, "time"
    return dict(e, ts=ts, created=created), None


def validate(values):
    reasons, first = Counter(), {}
    contract_rejected = set()
    for i, value in enumerate(values):
        e, reason = parse(value)
        if reason:
            reasons[reason] += 1
            if reason in CONTRACT:
                contract_rejected.add(i)
            continue
        key = (e["run_id"], e["tech"], e["ts"])
        if key in first:
            same = all(first[key][f] == e[f] for f in ("forecast_mw", "capacity_mw", "status", "delivery_date", "created"))
            reasons["duplicate" if same else "conflicting_duplicate"] += 1
        else:
            first[key] = e
    series = {}
    for (run, tech, ts), e in first.items():
        series.setdefault((run, tech), []).append(e)
    accepted = {}
    for rows in series.values():
        rows.sort(key=lambda e: e["ts"])
        start = 0
        for end in range(1, len(rows) + 1):
            if end < len(rows) and rows[end]["forecast_mw"] == rows[start]["forecast_mw"] \
                    and (rows[end]["ts"] - rows[end - 1]["ts"]).total_seconds() == 3600:
                continue
            block = rows[start:end]
            if len(block) >= 6 and 0 < block[0]["forecast_mw"] < block[0]["capacity_mw"]:
                reasons["frozen"] += len(block)
            else:
                for e in block:
                    accepted[e["run_id"], e["tech"], e["ts"].strftime("%Y-%m-%dT%H:%M:%S")] = \
                        (float(e["forecast_mw"]), float(e["capacity_mw"]))
            start = end
    return accepted, reasons, contract_rejected


if __name__ == "__main__":
    values = open(sys.argv[1], "rb").read().splitlines()
    accepted, reasons, contract_rejected = validate(values)
    with open(sys.argv[2], newline="") as f:
        service = {(r["run_id"], r["tech"], r["ts_utc"]): (float(r["forecast_mw"]), float(r["capacity_mw"]))
                   for r in csv.DictReader(f)}
    expected = Counter(dict(json.loads(open(sys.argv[3]).read())))
    print("python accepted", len(accepted), "c# accepted", len(service))
    print("python reasons", dict(sorted(reasons.items())))
    print("c#     reasons", dict(sorted(expected.items())))
    ok = accepted == service and reasons == expected
    try:
        from wxpower.ops.stream import decode
    except ImportError:
        print("de-weather-to-power not installed: original decode() not compared")
    else:
        original = set()
        for i, value in enumerate(values):
            try:
                decode(value)
            except (ValueError, TypeError):
                original.add(i)
        print("original decode() rejects", len(original), "c# contract rules reject", len(contract_rejected))
        ok = ok and original == contract_rejected
    print("PARITY OK" if ok else "PARITY FAILED")
    sys.exit(0 if ok else 1)
