import json
from datetime import datetime, timezone
from pathlib import Path
import socket
import time


def cpu():
    lines = (line.split() for line in Path("/proc/stat").read_text().splitlines())
    return {fields[0]: [int(i) for i in fields[1:9]] for fields in lines
            if fields[0].startswith("cpu") and fields[0][3:].isdigit()}


previous = cpu()
while True:
    time.sleep(1)
    current = cpu()
    usage = {}
    for name, values in current.items():
        changes = [a - b for a, b in zip(values, previous[name])]
        total = sum(changes)
        usage[name] = 100 * (1 - (changes[3] + changes[4]) / total) if total else 0
    memory = {k.strip(":"): int(v) for k, v, *_ in
              (line.split() for line in Path("/proc/meminfo").read_text().splitlines())}
    print(json.dumps(dict(t=datetime.now(timezone.utc).isoformat(), host=socket.gethostname(),
                          cpu=usage, mem_total_kib=memory["MemTotal"],
                          mem_used_kib=memory["MemTotal"] - memory["MemAvailable"])), flush=True)
    previous = current
