"""Invariant checker (owner: B). Run after every scenario: python3 tools/check_invariants.py

0. wait until consumer lag is 0 (Prometheus: sum(kafka_consumer_lag) == 0)
1. every acked user (data/acks/*.log, lines `user_id,contestant_id`) is in votes (subset)    -> nothing lost
2. SUM(counters.n) == count(*) FROM votes                                                   -> nothing double-counted
3. GET /results/final per contestant == SELECT contestant_id, count(*) FROM votes GROUP BY 1

No dependencies: query Postgres with `docker compose exec -T postgres psql -U vote -At -c "..."` via subprocess.
Print ✅/❌ per invariant, exit 1 if any fails.
"""

# TODO(B)
