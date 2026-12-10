#!/usr/bin/env bash
# Run the dispatcher against an already-running mock, kill -9 it at random moments,
# restart it on the same database, and repeat until it finishes. Then diff with the provider.
#
#   tools/chaos_run.sh [kills=5] [workdir=chaos_run]
set -u
KILLS=${1:-5}
WORK=${2:-chaos_run}
SOLUTION="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$WORK" && rm -f "$WORK"/dispatcher.db* "$WORK"/final_state.csv
cd "$WORK"

# exec, so $! is the python process itself and kill -9 hits it (not a wrapper shell)
run() { PYTHONPATH="$SOLUTION" exec python3 -m dispatcher --db dispatcher.db --out final_state.csv >> dispatcher.log 2>&1; }

for i in $(seq 1 "$KILLS"); do
  ( run ) & pid=$!
  delay=$(python3 -c "import random; print(round(random.uniform(1, 20), 2))")
  sleep "$delay"
  if kill -0 "$pid" 2>/dev/null; then
    kill -9 "$pid"; wait "$pid" 2>/dev/null
    echo "kill -9 #$i after ${delay}s"
    echo "===== KILLED (-9) after ${delay}s =====" >> dispatcher.log
  else
    wait "$pid"; echo "finished before kill #$i"; break
  fi
  # stay down for a moment sometimes, so webhooks fail and calls end while we're dead
  sleep "$(python3 -c "import random; print(random.choice([0, 0.2, 1, 3]))")"
done

[ -f final_state.csv ] || ( run )
python3 "$SOLUTION/tools/compare.py" final_state.csv
