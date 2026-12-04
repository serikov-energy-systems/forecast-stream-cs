"""Write the events of every published run of a de-weather-to-power store to a JSON Lines file."""
import sys

from wxpower.ops.store import Store
from wxpower.ops.stream import encode, events

store = Store(sys.argv[1])
runs = store.query("SELECT run_id FROM runs WHERE status <> 'rejected' ORDER BY created_at, run_id")["run_id"]
with open(sys.argv[2], "wb") as out:
    for run_id in runs:
        for event in events(store, run_id):
            out.write(encode(event)[1] + b"\n")
