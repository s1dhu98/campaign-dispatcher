#!/usr/bin/env bash
# Runs dispatchers against an already-running mock, kills one with kill -9 at random moments,
# restarts it on the same database, and repeats until every lead is final. Then compares the
# result with the provider.
#
#   tools/chaos_run.sh [kills=5] [workdir=chaos_run] [workers=1]
#
# With workers > 1, that many dispatchers share one database (ports 8200, 8201, ...).
set -u
KILLS=${1:-5}
WORK=${2:-chaos_run}
WORKERS=${3:-1}
SOLUTION="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$WORK" && rm -f "$WORK"/dispatcher.db* "$WORK"/final_state*.csv
cd "$WORK"

# exec, so $! is the python process itself and kill -9 hits it, not a wrapper shell
start() {
  local i=$1
  ( PYTHONPATH="$SOLUTION" exec python3 -m dispatcher --db dispatcher.db --port $((8200 + i)) \
      --out "final_state_$i.csv" >> "dispatcher_$i.log" 2>&1 ) &
  PIDS[$i]=$!
}
alive() { kill -0 "${PIDS[$1]}" 2>/dev/null; }

declare -a PIDS
for i in $(seq 0 $((WORKERS - 1))); do start "$i"; done

for k in $(seq 1 "$KILLS"); do
  sleep "$(python3 -c "import random; print(round(random.uniform(1, 15), 2))")"
  i=$((RANDOM % WORKERS))
  if alive "$i"; then
    kill -9 "${PIDS[$i]}"; wait "${PIDS[$i]}" 2>/dev/null
    echo "kill -9 #$k (worker $i)"
    # sometimes stay down for a while, so webhooks fail and calls end while it's dead
    sleep "$(python3 -c "import random; print(random.choice([0, 0.2, 1, 3]))")"
    start "$i"
  fi
done

for i in $(seq 0 $((WORKERS - 1))); do wait "${PIDS[$i]}" 2>/dev/null; done
python3 "$SOLUTION/tools/compare.py" final_state_0.csv
