#!/usr/bin/env bash
# Clean, repeatable logsearch-vs-Quickwit run on the EC2 benchmark cluster, driven from a
# workstation over SSM (no SSH keys). One engine at a time; each run starts from an empty S3
# prefix, empty local caches and fresh metastore databases.
#
#   run.sh setup                 # upload node scripts, install logsearch on the load generator
#   run.sh logsearch <tag>       # reset → start → ingest → steady state → restart → 2 bench passes
#   run.sh quickwit  <tag>       # same for Quickwit
#   run.sh reset                 # stop both engines, wipe S3 prefixes, caches and metastores
#
# Required environment (nothing account-specific lives in the repo):
#   BUCKET        S3 bucket with tools/ (binaries, Quickwit tarball) and results/
#   NODE_IDS      3 engine instance IDs, space-separated, in partition order
#   PG_ID PG_IP   Postgres host (container obs-pg, user logsearch); PG_PASSWORD
#   LOADGEN_ID    load generator instance
# Optional: QW_VERSION (v0.9.3, as in the release tarball name) COUNT (50000000) SENDERS (48) SETTLE_MIN (30) TRACE_ID
set -euo pipefail
: "${BUCKET:?}" "${NODE_IDS:?}" "${PG_ID:?}" "${PG_IP:?}" "${PG_PASSWORD:?}" "${LOADGEN_ID:?}"
QW_VERSION=${QW_VERSION:-v0.9.3} COUNT=${COUNT:-50000000} SENDERS=${SENDERS:-48}
SETTLE_MIN=${SETTLE_MIN:-30} REGION=${AWS_REGION:-ap-south-1}
HERE=$(cd "$(dirname "$0")" && pwd)
read -ra NODES <<<"$NODE_IDS"
DSN_LS="postgres://logsearch:$PG_PASSWORD@$PG_IP:5432/logsearch?sslmode=disable"
DSN_QW="postgres://logsearch:$PG_PASSWORD@$PG_IP:5432/quickwit?sslmode=disable"

log() { echo "[$(date -u +%H:%M:%S)] $*" >&2; }

# on "<cmd>" id… : run a command on instances over SSM, print each instance's output.
on() {
  local cmd=$1; shift
  local p cid id s
  p=$(python3 -c 'import json,sys;print(json.dumps({"commands":[sys.argv[1]],"executionTimeout":["14400"]}))' "$cmd")
  cid=$(aws ssm send-command --region "$REGION" --document-name AWS-RunShellScript --instance-ids "$@" \
    --parameters "$p" --timeout-seconds 600 --query Command.CommandId --output text)
  for id in "$@"; do
    while :; do
      s=$(aws ssm get-command-invocation --region "$REGION" --command-id "$cid" --instance-id "$id" --query Status --output text 2>/dev/null || true)
      case $s in Success|Failed|Cancelled|TimedOut) break ;; esac; sleep 3
    done
    aws ssm get-command-invocation --region "$REGION" --command-id "$cid" --instance-id "$id" \
      --query '[StandardOutputContent,StandardErrorContent]' --output text
    [ "$s" = Success ] || { log "command failed on $id ($s)"; return 1; }
  done
}
ip_of() { aws ec2 describe-instances --region "$REGION" --instance-ids "$1" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text; }
psql_() { on "docker exec obs-pg psql -U logsearch -d logsearch -Atc \"$1\"" "$PG_ID"; }

NODE_IPS=(); for id in "${NODES[@]}"; do NODE_IPS+=("$(ip_of "$id")"); done
N1=${NODE_IPS[0]}

setup() {
  for f in node-start.sh qw-node-start.sh; do aws s3 cp --only-show-errors "$HERE/$f" "s3://$BUCKET/tools/$f"; done
  on "aws s3 cp --only-show-errors s3://$BUCKET/tools/logsearch /usr/local/bin/logsearch && chmod +x /usr/local/bin/logsearch && logsearch version" "$LOADGEN_ID"
}

reset() {
  log "reset: stop engines, wipe local data"
  on "systemctl stop logsearch quickwit 2>/dev/null; systemctl reset-failed logsearch quickwit 2>/dev/null; pkill -f vmstat; find /data -mindepth 1 -maxdepth 1 ! -name qw -exec rm -rf {} +; rm -rf /data/qw/data /data/qw/node.yaml; sync; echo 3 > /proc/sys/vm/drop_caches; echo wiped \$(hostname -I)" "${NODES[@]}"
  log "reset: S3 prefixes obs-bench/ qw-bench/"
  aws s3 rm "s3://$BUCKET/obs-bench/" --recursive --only-show-errors
  aws s3 rm "s3://$BUCKET/qw-bench/" --recursive --only-show-errors
  # (aws s3 ls exits 1 on an empty prefix)
  local left; left=$( { aws s3 ls "s3://$BUCKET/obs-bench/" --recursive || true; aws s3 ls "s3://$BUCKET/qw-bench/" --recursive || true; } | wc -l | tr -d '[:space:]')
  [ "$left" = 0 ] || { log "S3 not empty ($left objects left)"; exit 1; }
  log "reset: metastores"
  on "docker exec obs-pg psql -U logsearch -d postgres -c 'DROP DATABASE IF EXISTS quickwit WITH (FORCE)' -c 'DROP DATABASE IF EXISTS logsearch_tmp' -c 'CREATE DATABASE quickwit' && docker exec obs-pg psql -U logsearch -d logsearch -c 'DROP SCHEMA public CASCADE' -c 'CREATE SCHEMA public'" "$PG_ID"
}

start_engine() { # engine
  local i
  for i in 0 1 2; do
    if [ "$1" = logsearch ]; then
      on "bash -c 'aws s3 cp --only-show-errors s3://$BUCKET/tools/node-start.sh /tmp/ns.sh && bash /tmp/ns.sh $((i+1)) \"$DSN_LS\" $BUCKET'" "${NODES[$i]}"
    else
      on "bash -c 'aws s3 cp --only-show-errors s3://$BUCKET/tools/qw-node-start.sh /tmp/qs.sh && bash /tmp/qs.sh $((i+1)) \"$DSN_QW\" $BUCKET $QW_VERSION ${NODE_IPS[*]}'" "${NODES[$i]}"
    fi
  done
}

# count: exact number of searchable logs (from the load generator, through node 1).
count() {
  if [ "$1" = logsearch ]; then
    on "curl -sf 'http://$N1:7280/api/v1/default/search?q=*&start=now-20h&end=now&limit=1&count=true' | python3 -c 'import json,sys;print(json.load(sys.stdin)[\"num_hits\"])'" "$LOADGEN_ID" | tr -d '[:space:]'
  else
    on "curl -sf 'http://$N1:7380/api/v1/logs/search?query=*&max_hits=0' | python3 -c 'import json,sys;print(json.load(sys.stdin)[\"num_hits\"])'" "$LOADGEN_ID" | tr -d '[:space:]'
  fi
}

# fingerprint: changes while the engine is still sealing / folding / merging.
fingerprint() {
  if [ "$1" = logsearch ]; then
    psql_ "select count(*)||'/'||count(*) filter (where state<>'sealed')||'/'||coalesce(sum(sealed_version),0)||'/'||(select count(*) from folded) from windows" | tr -d '[:space:]'
  else
    on "curl -sf 'http://$N1:7380/api/v1/indexes/logs/splits?split_states=Published' | python3 -c 'import json,sys;d=json.load(sys.stdin);s=d.get(\"splits\",d);print(str(len(s))+\"/\"+str(sum(x[\"num_docs\"] for x in s)))'" "$LOADGEN_ID" | tr -d '[:space:]'
  fi
}

run_engine() { # engine tag
  local e=$1 tag=$2 out end t0 t1 port fp prev stable c bench_url extra
  out="$HERE/../results/$tag-$e"; mkdir -p "$out"
  reset
  start_engine "$e"
  on "mkdir -p /data/bench && (nohup vmstat -t 5 > /data/bench/vmstat.log 2>&1 &) ; echo vmstat started" "${NODES[@]}" >/dev/null
  port=7280; [ "$e" = quickwit ] && port=7380
  if [ "$e" = quickwit ]; then
    log "quickwit: create index, wait until every node sees it"
    aws s3 cp --only-show-errors "$HERE/../quickwit/logs-index.yaml" "s3://$BUCKET/tools/qw-logs-index.yaml"
    on "aws s3 cp --only-show-errors s3://$BUCKET/tools/qw-logs-index.yaml /tmp/idx.yaml && curl -sf -XPOST -H 'Content-Type: application/yaml' --data-binary @/tmp/idx.yaml http://$N1:7380/api/v1/indexes >/dev/null && for ip in ${NODE_IPS[*]}; do for i in \$(seq 60); do curl -sf http://\$ip:7380/api/v1/indexes/logs >/dev/null && break; sleep 1; done; curl -sf http://\$ip:7380/api/v1/indexes/logs >/dev/null || exit 1; done; sleep 30; echo index visible on all nodes" "$LOADGEN_ID"
  fi
  end=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  log "$e: ingest $COUNT logs ending at $end"
  local fmt="" urls
  urls=$(printf "http://%s:$port," "${NODE_IPS[@]}"); urls=${urls%,}
  [ "$e" = quickwit ] && fmt="-format quickwit -index logs"
  t0=$(date +%s)
  on "logsearch loggen $fmt -urls $urls -count $COUNT -backfill 14h -end $end -seed 42 -senders $SENDERS -batch 5000 -rate 10000000 2>&1 | tail -5" "$LOADGEN_ID" | tee "$out/ingest.txt"
  t1=$(date +%s); echo "ingest_seconds=$((t1-t0)) end=$end" | tee -a "$out/ingest.txt"

  log "$e: wait until all $COUNT are searchable (timeout 45 min), sampling every 30 s"
  : > "$out/searchable.csv"
  for i in $(seq 90); do
    c=$(count "$e" || echo -1); echo "$(( $(date +%s) - t1 )),$c,$(fingerprint "$e" || echo ?)" | tee -a "$out/searchable.csv"
    [ "$c" = "$COUNT" ] && break; sleep 30
  done

  log "$e: steady state: $SETTLE_MIN min after the data's end, and no change for 3 min"
  prev=""; stable=0
  while :; do
    fp=$(fingerprint "$e" || echo ?)
    if [ "$fp" = "$prev" ]; then stable=$((stable+1)); else stable=0; prev=$fp; fi
    [ $(( $(date +%s) - $(date -d "$end" +%s 2>/dev/null || date -j -u -f %Y-%m-%dT%H:%M:%SZ "$end" +%s) )) -ge $((SETTLE_MIN*60)) ] && [ $stable -ge 6 ] && break
    sleep 30
  done
  echo "steady fingerprint=$fp searchable=$(count "$e")" | tee "$out/steady.txt"

  log "$e: restart engine on all nodes (process restart, OS page cache dropped, local caches kept)"
  on "systemctl stop $e; sync; echo 3 > /proc/sys/vm/drop_caches" "${NODES[@]}" >/dev/null
  start_engine "$e" >/dev/null
  sleep 120 # same settle after restart for both engines (logsearch prewarms indexes here)

  local window_at; window_at=$(python3 -c "import datetime as d,sys;print((d.datetime.strptime(sys.argv[1],'%Y-%m-%dT%H:%M:%SZ')-d.timedelta(hours=8)).strftime('%Y-%m-%dT%H:%M:%SZ'))" "$end")
  # Trace IDs depend only on the seed, not on -end, so one ID found in the first logsearch run
  # is valid for every run. Pass it as TRACE_ID to the others.
  if [ -z "${TRACE_ID:-}" ] && [ "$e" = logsearch ]; then
    TRACE_ID=$(on "curl -sf 'http://$N1:7280/api/v1/default/search?q=*&start=$window_at&limit=1&sort=time' | python3 -c 'import json,sys;print(json.load(sys.stdin)[\"hits\"][0][\"trace_id\"])'" "$LOADGEN_ID" | tr -d '[:space:]')
  fi
  : "${TRACE_ID:?set TRACE_ID (the same for both engines)}"
  echo "trace_id=$TRACE_ID window_at=$window_at" | tee "$out/params.txt"
  bench_url="http://$N1:$port"; extra=""
  [ "$e" = quickwit ] && extra="-engine quickwit -logs-index logs"
  for pass in 1 2; do
    log "$e: bench pass $pass (window-at $window_at, trace $TRACE_ID)"
    on "logsearch bench -logs-only $extra -url $bench_url -start now-16h -window-at $window_at -trace-id $TRACE_ID -warm 5 2>&1" "$LOADGEN_ID" | tee "$out/bench-pass$pass.txt"
  done

  log "$e: collect: S3 bytes, vmstat, engine journal"
  { echo "obs-bench:"; aws s3 ls "s3://$BUCKET/obs-bench/" --recursive --summarize | tail -2 || true
    echo "qw-bench:"; aws s3 ls "s3://$BUCKET/qw-bench/" --recursive --summarize | tail -2 || true; } | tee "$out/s3.txt"
  local since; since=$(date -u -d "@$((t0-300))" '+%Y-%m-%d %H:%M:%S' 2>/dev/null || date -u -r $((t0-300)) '+%Y-%m-%d %H:%M:%S')
  for i in 0 1 2; do
    on "pkill -f vmstat; journalctl --no-pager -u $e --since '$since UTC' | sed 's/\x1b\[[0-9;]*m//g' > /data/bench/journal.log; echo unit_starts=\$(journalctl --no-pager --since '$since UTC' | grep -c 'Started $e'); echo systemd_restarts=\$(systemctl show $e -p NRestarts --value); echo journal_lines=\$(wc -l < /data/bench/journal.log); echo pipelines_spawned=\$(grep -c 'spawning indexing pipeline index_id=\"logs\"' /data/bench/journal.log); echo actors_killed=\$(grep -c 'exit_status=Killed' /data/bench/journal.log); echo no_open_shard=\$(grep -c 'no open shard' /data/bench/journal.log); echo no_indexing_capacity=\$(grep -c 'no indexing capacity available' /data/bench/journal.log); echo errors=\$(grep -cE ' ERROR |level=ERROR' /data/bench/journal.log); aws s3 cp --only-show-errors /data/bench/journal.log s3://$BUCKET/results/$tag-$e/journal-node$((i+1)).log; aws s3 cp --only-show-errors /data/bench/vmstat.log s3://$BUCKET/results/$tag-$e/vmstat-node$((i+1)).log" "${NODES[$i]}" | tee "$out/node$((i+1)).txt"
  done
  log "$e: done → $out"
}

case ${1:-} in
  setup) setup ;;
  reset) reset ;;
  logsearch|quickwit) run_engine "$1" "${2:?tag}" ;;
  *) sed -n '2,16p' "$0"; exit 2 ;;
esac
