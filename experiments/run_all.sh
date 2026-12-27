#!/usr/bin/env bash
# Full experiment suite for the paper. Requires InfluxDB + Redis running, ACLs set (tools/setup_redis_acl.sh),
# datasets loaded (synthetic1m/4m/16m/64m via tools/gen_synthetic.py).
# Usage: bash experiments/run_all.sh [E1 E2 ...]   (default: all)
set -uo pipefail
cd "$(dirname "$0")/.."
LOG="-Dlog4j2.configurationFile=tools/log4j2-quiet.xml"
BASE="java $LOG -Xmx16g -jar bin/baseline-4d88ace-m4fix.jar"
EXT="java $LOG -Xmx16g -cp bin/extension.jar seg2102.bench.SharedCacheBench"
OUT=results/final
REPS=${REPS:-5}
mkdir -p $OUT
SEL=" ${*:-E1 E2 E3 E4 E5 E6} "
has() { [[ "$SEL" == *" $1 "* ]]; }
note() { echo "[$(date +%H:%M:%S)] $*" | tee -a $OUT/progress.log; }

# E1: reproduction of the original paper's comparison with the authors' runner (MinMaxCache vs M4 vs raw)
if has E1; then
  for t in synthetic1m synthetic4m synthetic16m synthetic64m; do
    for m in minMax m4 raw; do
      note "E1 $t $m"
      timeout 1800 $BASE -c timeQueries -measureChange 0 -seqCount 50 -type influx -mode $m -measures 2 -zoomFactor 2 \
        -viewport 1000,600 -runs $REPS -out $OUT/e1 -minShift 0.1 -maxShift 0.5 -schema more -table $t \
        -timeFormat "yyyy-MM-dd[ HH:mm:ss.SSS]" -a 0.95 -q 0.1 -p 1 -agg 4 -reduction 4 > $OUT/e1_${t}_$m.log 2>&1 \
        || note "E1 $t $m exited $?"
    done
  done
fi

# Arms: original = upstream cache; gapfix = upstream + gap fix (no sharing); shared = gap fix + shared L2.
# Their order rotates with the repetition, so a warm database cache cannot favour one arm.
ARGS_original="mode=original gapFix=false"; ARGS_gapfix="mode=original"; ARGS_shared="mode=shared"
ARGS_nofix="mode=shared gapFix=false"; ARGS_private="mode=shared privateL2=true"
ARGS_readonly="mode=shared readOnlyUsers=8 prewarmUsers=2"
ARGS_none="mode=shared invalidation=none"; ARGS_flush="mode=shared invalidation=flush"; ARGS_interval="mode=shared invalidation=interval"
arms() {  # arms <experiment> <rep> "<arm list>" <bench args...>; label = experiment-arm-r<rep>
  local e=$1 r=$2 list=($3) i a v; shift 3
  for i in "${!list[@]}"; do
    a=${list[$(( (i + r) % ${#list[@]} ))]}; v=ARGS_$a
    [ "$e" = e5 ] && python -I tools/gen_synthetic.py 4000000 upd4m --reset > /dev/null
    note "$e rep=$r $a $*"
    $EXT ${!v} queries=50 seed=$((r*100)) out=$OUT/$e label=$e-$a-r$r "$@" 2>>$OUT/$e.err | tail -1
  done
}
MAIN="original gapfix shared"

# E2: concurrent users (session arrivals 1 s apart)
if has E2; then for r in $(seq 1 $REPS); do for u in 1 2 4 8 16; do
  arms e2 $r "$MAIN" table=synthetic16m users=$u staggerMs=1000
done; done; fi

# E3: new session after a previous session with a different exploration (L1 lost, L2 survives)
if has E3; then for r in $(seq 1 $REPS); do
  arms e3 $r "$MAIN" table=synthetic16m users=1 prewarmUsers=1
done; fi

# E4: dataset scale with 8 users (the 16M point is E2 with 8 users)
if has E4; then for r in $(seq 1 $REPS); do for t in synthetic1m synthetic4m synthetic64m; do
  arms e4 $r "$MAIN" table=$t users=8 staggerMs=1000
done; done; fi

# E5: updates during exploration (late-arriving spikes), invalidation strategies
if has E5; then for r in $(seq 1 $REPS); do
  arms e5 $r "original gapfix none flush interval" table=upd4m users=4 updates=25 updateEveryMs=100
done; fi

# E6: ablation, 8 users on 16M (original, gapfix and shared are E2 with 8 users)
if has E6; then for r in $(seq 1 $REPS); do
  arms e6 $r "nofix private readonly" table=synthetic16m users=8 staggerMs=1000
done; fi
note "done: $SEL"
