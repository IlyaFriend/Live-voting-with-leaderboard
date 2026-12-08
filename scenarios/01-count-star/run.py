"""Scenario #1: `count(*) GROUP BY` on every leaderboard request (owner: B).

2M votes already in the table, 2000 new votes/s, 300 leaderboard reads/s.
60 s with the snapshot leaderboard, 90 s with count(*) per request, 90 s back on the snapshot.

python3 scenarios/01-count-star/run.py          # run and render
python3 scenarios/01-count-star/run.py --render # re-render the last run
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../tools"))
import scenario_lib as s  # noqa: E402

if __name__ == "__main__":
    s.read_storm(os.path.dirname(os.path.abspath(__file__)), "count_star")
