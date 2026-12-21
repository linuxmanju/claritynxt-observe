#!/usr/bin/env bash
# qw-node-start.sh <node-index> <metastore-dsn> <bucket> <version> <peer ips…>: (re)starts Quickwit
# as a systemd unit. Runs on each engine node. Tarball: s3://<bucket>/tools/quickwit-<version>-aarch64-linux.tar.gz;
# index root: s3://<bucket>/qw-bench/indexes. Caches match logsearch's disk and index caches.
set -e
N=$1; DSN=$2; B=$3; V=$4; shift 4
IP=$(hostname -I | awk '{print $1}')
if [ ! -x "/data/qw/quickwit-$V/quickwit" ]; then
  mkdir -p /data/qw && aws s3 cp "s3://$B/tools/quickwit-$V-aarch64-linux.tar.gz" /data/qw/qw.tgz --only-show-errors
  tar -xzf /data/qw/qw.tgz -C /data/qw && rm /data/qw/qw.tgz
fi
mkdir -p /data/qw/data
SEEDS=$(for p in "$@"; do [ "$p" != "$IP" ] && echo -n "\"$p:7380\", "; done | sed 's/, $//')
cat > /data/qw/node.yaml <<YAML
version: 0.8
cluster_id: bench
node_id: qw-$N
listen_address: 0.0.0.0
advertise_address: $IP
rest:
  listen_port: 7380
peer_seeds: [$SEEDS]
data_dir: /data/qw/data
metastore_uri: $DSN
default_index_root_uri: s3://$B/qw-bench/indexes
searcher:
  fast_field_cache_capacity: 8G
  split_footer_cache_capacity: 1G
  split_cache:
    max_num_bytes: 29G
    max_num_splits: 10000
    num_concurrent_downloads: 4
YAML
systemctl stop quickwit 2>/dev/null || true
systemctl reset-failed quickwit 2>/dev/null || true
systemd-run --unit=quickwit --property=LimitNOFILE=1048576 --setenv=HOME=/root --setenv=QW_DISABLE_TELEMETRY=1 \
  --setenv=AWS_REGION=ap-south-1 --working-directory=/data/qw "/data/qw/quickwit-$V/quickwit" run --config /data/qw/node.yaml
for i in $(seq 1 90); do curl -sf localhost:7380/health/readyz >/dev/null && break; sleep 1; done
curl -sf localhost:7380/health/readyz >/dev/null && echo "quickwit $V ready as qw-$N" || { echo "quickwit NOT ready"; exit 1; }
