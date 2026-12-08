"""Scenario #2: "fix" #1 with a TTL cache, no lock around the refresh (owner: B).

Same load as #1. Every CACHE_TTL_S the entry expires and every reader arriving before the refresh finishes
runs its own count(*): the load comes in waves (thundering herd).

python3 scenarios/02-ttl-cache-stampede/run.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

if __name__ == "__main__":
    s.read_storm(os.path.dirname(os.path.abspath(__file__)), "ttl_cache", {"CACHE_TTL_S": 10})
