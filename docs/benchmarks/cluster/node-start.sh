#!/usr/bin/env bash
# node-start.sh <partition> <metastore-dsn> <bucket>: (re)starts logsearch as a systemd unit.
# Runs on each engine node. Binary: s3://<bucket>/tools/logsearch; data: s3://<bucket>/obs-bench.
set -e
P=$1; DSN=$2; B=$3
mkdir -p /data
aws s3 cp "s3://$B/tools/logsearch" /usr/local/bin/logsearch --only-show-errors
chmod +x /usr/local/bin/logsearch
systemctl stop logsearch 2>/dev/null || true
systemctl reset-failed logsearch 2>/dev/null || true
systemd-run --unit=logsearch --property=Restart=on-failure --property=LimitNOFILE=1048576 \
  --setenv=HOME=/root --setenv=LOGSEARCH_DATA_DIR=/data --setenv=LOGSEARCH_LISTEN=:7280 \
  --setenv=LOGSEARCH_STORAGE_ROOT="s3://$B/obs-bench" \
  --setenv=LOGSEARCH_METASTORE="$DSN" --setenv=LOGSEARCH_PARTITION="$P" \
  --setenv=LOGSEARCH_ADVERTISE="$(hostname -I | awk '{print $1}'):7280" \
  --setenv=LOGSEARCH_CLUSTER_SECRET="$(cat /etc/logsearch-cluster-secret 2>/dev/null)" \
  --setenv=LOGSEARCH_SEAL_GRACE=1m --setenv=LOGSEARCH_SEAL_INTERVAL=15s --setenv=LOGSEARCH_LOG_LEVEL=info \
  /usr/local/bin/logsearch serve
for i in $(seq 1 60); do curl -sf localhost:7280/health/readyz >/dev/null && break; sleep 1; done
curl -sf localhost:7280/health/readyz >/dev/null && echo "logsearch ready on partition $P" || { echo "logsearch NOT ready"; exit 1; }
