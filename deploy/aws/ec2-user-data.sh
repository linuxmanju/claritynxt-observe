#!/usr/bin/env bash
# EC2 user data for one ClarityNxt Observe node (Amazon Linux 2023). See docs/deploy/aws-ec2.md.
# Replace the four __PLACEHOLDERS__ before launching; give every node a distinct, stable PARTITION.
set -euo pipefail
PARTITION=__PARTITION__          # 1, 2, 3, … (never reuse a partition for a different node)
REGION=__REGION__                # e.g. ap-south-1
BUCKET=__BUCKET__                # S3 bucket name
PREFIX=__PREFIX__                # e.g. observe (data goes to s3://BUCKET/PREFIX)

# Secrets come from SSM Parameter Store, not from user data (which is readable by anyone with
# ec2:DescribeInstanceAttribute).
param() { aws ssm get-parameter --region "$REGION" --name "$1" --with-decryption --query Parameter.Value --output text; }
DSN=$(param /observe/metastore-dsn)
SECRET=$(param /observe/cluster-secret)

# Binary
aws s3 cp --region "$REGION" "s3://$BUCKET/releases/logsearch" /usr/local/bin/logsearch --only-show-errors
chmod 755 /usr/local/bin/logsearch

# Service user and local state (disk cache and hot tail: a cache only, S3 is the durable copy)
id observe >/dev/null 2>&1 || useradd --system --home-dir /var/lib/observe --shell /sbin/nologin observe
install -d -o observe -g observe -m 750 /var/lib/observe

IP=$(hostname -I | awk '{print $1}')
install -m 640 -o root -g observe /dev/null /etc/observe.env
cat > /etc/observe.env <<EOF
LOGSEARCH_LISTEN=:7280
LOGSEARCH_DATA_DIR=/var/lib/observe
LOGSEARCH_STORAGE_ROOT=s3://$BUCKET/$PREFIX
AWS_REGION=$REGION
LOGSEARCH_METASTORE=$DSN
LOGSEARCH_PARTITION=$PARTITION
LOGSEARCH_ADVERTISE=$IP:7280
LOGSEARCH_CLUSTER_SECRET=$SECRET
EOF

cat > /etc/systemd/system/observe.service <<'EOF'
[Unit]
Description=ClarityNxt Observe
Wants=network-online.target
After=network-online.target

[Service]
User=observe
Environment=HOME=/var/lib/observe
EnvironmentFile=/etc/observe.env
ExecStart=/usr/local/bin/logsearch serve
Restart=on-failure
RestartSec=5
LimitNOFILE=1048576
# Buffered records are flushed on shutdown; give it time.
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now observe
