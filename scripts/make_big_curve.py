#!/usr/bin/env python3
"""Print a large curve pair as JSON (used by the kill-mid-write demo)."""
import json
import sys

n = int(sys.argv[1]) if len(sys.argv) > 1 else 3000

loading = [
    {"setpoint_nm": round(i * 0.5, 3), "indicated_nm": round(i * 0.5 * 1.0004 + 0.11, 4)}
    for i in range(n)
]
unloading = list(reversed(loading))
json.dump({"loading": loading, "unloading": unloading}, sys.stdout)
