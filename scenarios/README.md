# Scenarios

One folder per scenario: `NN-name/run.sh` + `NN-name/README.md`. List, owners and priorities: [docs/PLAN.md](../docs/PLAN.md#scenarios).

## `run.sh` template

```bash
#!/usr/bin/env bash
# Scenario NN: <bad decision>. Owner: A|B.
set -euo pipefail
cd "$(dirname "$0")/../.."

docker compose up -d                                   # correct system
tools/annotate.sh "NN baseline"
docker compose run --rm k6 run -e PROFILE=steady -e RATE=... /load/vote.js

FLAG=value docker compose up -d <service>              # switch the anti-pattern on
tools/annotate.sh "NN <flag> ON"
docker compose run --rm k6 run -e PROFILE=... /load/vote.js

docker compose up -d <service>                         # back to defaults
tools/annotate.sh "NN <flag> OFF"
python3 tools/check_invariants.py
```

Reset state between runs: `docker compose down -v`, then delete `data/acks/`.

## `README.md` template

```markdown
# NN. <Bad decision>

Decision we made instead: ... Lecture: L?

## What breaks
<Mermaid diagram: base flow with the broken path in red>

## Recording
![](recording.gif)

## Numbers
| Metric | Correct | Anti-pattern |
|---|---|---|

## Invariants
✅/❌ output of check_invariants.py

## Why
Two or three sentences: the mechanism and what fixes it.
```

Red path in Mermaid: `linkStyle 2 stroke:red,stroke-width:3px;` and `style PG fill:#fdd,stroke:red;`.
