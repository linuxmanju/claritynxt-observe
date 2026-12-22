> **Deploying with an AI agent?** Give it [aws-deploy-skills.md](aws-deploy-skills.md) (or install it as a Claude Code skill): it runs this guide step by step, with checks and confirmations.

# Simple AWS deployment (EC2, no Kubernetes)

A 3-node ClarityNxt Observe cluster on plain EC2 instances, with data on S3 and a small RDS
PostgreSQL. It's the same layout as the [benchmark](../benchmarks/BENCHMARK.md) setup. If you
run Kubernetes, use the [EKS + Helm guide](production.md) instead.

```
   OTel Collectors / apps / Grafana
                 │  :7280
       internal Network Load Balancer
         ┌───────┼───────┐
     node 1   node 2   node 3      EC2 m7g.2xlarge, systemd service, partition 1/2/3
         └───┬───┴───┬───┘          (local disk = cache only)
             ▼       ▼
        S3 bucket   RDS PostgreSQL  (the only durable state)
```

**What it costs:** about **$1,400 a month at 1 TB of logs a day kept 30 days** (ap-south-1,
on-demand): three m7g.2xlarge nodes, a db.t4g.medium and S3. See [Cost](../../README.md#cost).

**Time:** about 30 minutes, most of it waiting for RDS.

## 0. Before you start

- An AWS account, the AWS CLI v2, Go 1.26+ and `git` on your workstation.
- A VPC with **private subnets** in at least two Availability Zones. RDS needs two.
- The API has **no built-in authentication or TLS**. Keep the nodes and the load balancer
  private, reachable only from your VPC or VPN, and put TLS in front if you need it.

Set these once; every command below uses them:

```sh
REGION=ap-south-1
BUCKET=my-observe-bucket          # must be globally unique
PREFIX=observe
VPC_ID=vpc-...
SUBNETS="subnet-aaa subnet-bbb"   # private subnets, two or more AZs
RTB_ID=rtb-...                    # route table of those subnets
CLIENT_CIDR=10.0.0.0/16           # who may send and query (e.g. the VPC CIDR)
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
```

## 1. S3 bucket (your data)

```sh
aws s3api create-bucket --bucket $BUCKET --region $REGION \
  --create-bucket-configuration LocationConstraint=$REGION
aws s3api put-public-access-block --bucket $BUCKET --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# Free S3 gateway endpoint. Without it, S3 traffic goes through the NAT gateway at $0.045/GB,
# which can cost more than everything else.
aws ec2 create-vpc-endpoint --region $REGION --vpc-id $VPC_ID \
  --service-name com.amazonaws.$REGION.s3 --route-table-ids $RTB_ID
```

## 2. Security groups

```sh
NODE_SG=$(aws ec2 create-security-group --region $REGION --vpc-id $VPC_ID \
  --group-name observe-nodes --description "ClarityNxt Observe nodes" --query GroupId --output text)
# Node-to-node queries, plus clients and the load balancer's health checks.
aws ec2 authorize-security-group-ingress --region $REGION --group-id $NODE_SG \
  --protocol tcp --port 7280 --source-group $NODE_SG
aws ec2 authorize-security-group-ingress --region $REGION --group-id $NODE_SG \
  --protocol tcp --port 7280 --cidr $CLIENT_CIDR

DB_SG=$(aws ec2 create-security-group --region $REGION --vpc-id $VPC_ID \
  --group-name observe-db --description "ClarityNxt Observe metastore" --query GroupId --output text)
aws ec2 authorize-security-group-ingress --region $REGION --group-id $DB_SG \
  --protocol tcp --port 5432 --source-group $NODE_SG
```

## 3. PostgreSQL metastore (RDS)

The metastore holds the catalog of datasets, rollups and cluster membership. It's small:
db.t4g.medium is plenty for tens of nodes. The schema is created on first start.

```sh
DB_PASSWORD=$(openssl rand -hex 16)
aws rds create-db-subnet-group --region $REGION --db-subnet-group-name observe \
  --db-subnet-group-description "ClarityNxt Observe" --subnet-ids $SUBNETS
aws rds create-db-instance --region $REGION --db-instance-identifier observe-meta \
  --engine postgres --db-instance-class db.t4g.medium --allocated-storage 20 --storage-type gp3 \
  --db-name observe --master-username observe --master-user-password "$DB_PASSWORD" \
  --vpc-security-group-ids $DB_SG --db-subnet-group-name observe --no-publicly-accessible \
  --backup-retention-period 7          # add --multi-az for production
aws rds wait db-instance-available --region $REGION --db-instance-identifier observe-meta
DB_HOST=$(aws rds describe-db-instances --region $REGION --db-instance-identifier observe-meta \
  --query 'DBInstances[0].Endpoint.Address' --output text)
```

Store the connection string and a node-to-node secret in Parameter Store, so they never appear
in user data:

```sh
aws ssm put-parameter --region $REGION --name /observe/metastore-dsn --type SecureString \
  --value "postgres://observe:$DB_PASSWORD@$DB_HOST:5432/observe?sslmode=require"
aws ssm put-parameter --region $REGION --name /observe/cluster-secret --type SecureString \
  --value "$(openssl rand -hex 32)"
```

## 4. IAM role for the nodes

The nodes need read and write access to the data prefix, read access to the binary, the two
parameters, and SSM Session Manager for shell access (no SSH keys).

```sh
cat > /tmp/observe-trust.json <<'EOF'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}
EOF
cat > /tmp/observe-node.json <<EOF
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::$BUCKET",
  "Condition":{"StringLike":{"s3:prefix":["$PREFIX","$PREFIX/*"]}}},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload"],
  "Resource":"arn:aws:s3:::$BUCKET/$PREFIX/*"},
 {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::$BUCKET/releases/*"},
 {"Effect":"Allow","Action":"ssm:GetParameter","Resource":"arn:aws:ssm:$REGION:$ACCOUNT:parameter/observe/*"}
]}
EOF
aws iam create-role --role-name observe-node --assume-role-policy-document file:///tmp/observe-trust.json
aws iam put-role-policy --role-name observe-node --policy-name observe --policy-document file:///tmp/observe-node.json
aws iam attach-role-policy --role-name observe-node \
  --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam create-instance-profile --instance-profile-name observe-node
aws iam add-role-to-instance-profile --instance-profile-name observe-node --role-name observe-node
```

This is the same S3 access as [`deploy/aws/iam-policy-nodes.json`](../../deploy/aws/iam-policy-nodes.json),
plus the binary and parameters.

## 5. Build and upload the binary

The server is a single Go binary with no other dependencies (it needs only glibc, which Amazon
Linux has). Build it for Graviton (arm64):

```sh
git clone https://github.com/linuxmanju/claritynxt-observe && cd claritynxt-observe
GOOS=linux GOARCH=arm64 make build
aws s3 cp bin/logsearch s3://$BUCKET/releases/logsearch
```

(For x86 instances, use `GOARCH=amd64` and an x86 instance type such as m7i.2xlarge.)

## 6. Launch three nodes

[`deploy/aws/ec2-user-data.sh`](../../deploy/aws/ec2-user-data.sh) installs the binary, reads
the two parameters and starts a systemd service called `observe`. Each node gets its own
**partition** number, which must be distinct and must stay with that node.

```sh
AMI=$(aws ssm get-parameter --region $REGION \
  --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 \
  --query Parameter.Value --output text)
read -ra SUBNET_LIST <<<"$SUBNETS"
for P in 1 2 3; do
  sed -e "s/__PARTITION__/$P/" -e "s/__REGION__/$REGION/" -e "s/__BUCKET__/$BUCKET/" \
      -e "s/__PREFIX__/$PREFIX/" deploy/aws/ec2-user-data.sh > /tmp/observe-ud-$P.sh
  aws ec2 run-instances --region $REGION --image-id $AMI --instance-type m7g.2xlarge \
    --subnet-id ${SUBNET_LIST[$(( (P-1) % ${#SUBNET_LIST[@]} ))]} --security-group-ids $NODE_SG \
    --iam-instance-profile Name=observe-node --user-data file:///tmp/observe-ud-$P.sh \
    --metadata-options HttpTokens=required \
    --block-device-mappings 'DeviceName=/dev/xvda,Ebs={VolumeSize=200,VolumeType=gp3}' \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=observe-node-$P},{Key=observe-partition,Value=$P}]" \
    --query 'Instances[0].InstanceId' --output text
done
```

If `create-instance-profile` was run seconds ago, `run-instances` can fail with "Invalid IAM
Instance Profile". Wait 10 seconds and retry.

The 200 GB disk is a cache: about a day of the node's share of sealed data plus the hour being
written, enough for ~1 TB/day on 3 nodes. Spreading nodes over AZs adds a little cross-AZ
traffic for node-to-node queries; one AZ is cheaper, and two or more survive the loss of an AZ.

## 7. Load balancer

One internal endpoint for ingest, queries and Grafana. Any node accepts any request.

```sh
LB_ARN=$(aws elbv2 create-load-balancer --region $REGION --name observe --type network \
  --scheme internal --subnets $SUBNETS --query 'LoadBalancers[0].LoadBalancerArn' --output text)
TG_ARN=$(aws elbv2 create-target-group --region $REGION --name observe --protocol TCP --port 7280 \
  --vpc-id $VPC_ID --target-type instance --health-check-protocol HTTP \
  --health-check-path /health/readyz --query 'TargetGroups[0].TargetGroupArn' --output text)
IDS=$(aws ec2 describe-instances --region $REGION \
  --filters Name=tag-key,Values=observe-partition Name=instance-state-name,Values=pending,running \
  --query 'Reservations[].Instances[].InstanceId' --output text)
aws elbv2 register-targets --region $REGION --target-group-arn $TG_ARN \
  --targets $(for i in $IDS; do echo -n "Id=$i "; done)
aws elbv2 create-listener --region $REGION --load-balancer-arn $LB_ARN --protocol TCP --port 7280 \
  --default-actions Type=forward,TargetGroupArn=$TG_ARN
OBSERVE=http://$(aws elbv2 describe-load-balancers --region $REGION --load-balancer-arns $LB_ARN \
  --query 'LoadBalancers[0].DNSName' --output text):7280
echo $OBSERVE
```

## 8. Check it

From a host inside the VPC (or a node: `aws ssm start-session --target <instance-id>`):

```sh
curl $OBSERVE/health/readyz
curl $OBSERVE/api/v1/version

# Send a test log and find it again
echo '{"service":"checkout","level":"error","message":"card declined: timeout"}' |
  curl -X POST $OBSERVE/api/v1/default/ingest --data-binary @-
curl "$OBSERVE/api/v1/default/search?q=timeout&start=now-15m&count=true"
```

On a node, `journalctl -u observe | grep "cluster membership"` should list all three nodes.

## 9. Send your data

Point OpenTelemetry Collectors or SDKs at the load balancer (OTLP/HTTP):

```yaml
exporters:
  otlphttp/observe:
    endpoint: http://<load-balancer-dns>:7280
    headers: {X-Tenant: default}
service:
  pipelines:
    logs:   {exporters: [otlphttp/observe]}
    traces: {exporters: [otlphttp/observe]}
```

Vector, Fluent Bit, Logstash and plain NDJSON work too: see [ingest.md](../ingest.md). A write
is acknowledged once it's committed to S3, and it's searchable from that moment.

## 10. Search: Grafana and the API

Search goes through the APIs; you don't need to touch the files.

- **Grafana:** add an *Elasticsearch* data source with URL `http://<load-balancer-dns>:7280/api/v1/_elastic`,
  index `default`, time field `ts`, message field `body`, level field `severity`. For traces,
  add a *Jaeger* data source at `http://<load-balancer-dns>:7280/api/v1/_jaeger/default`. Full
  settings and dashboards: [grafana.md](../grafana.md).
- **Your own tools:** the [search API](../api.md).
- **Optional, direct reads:** if the platform is down, or you need raw data for other systems
  (Spark, a data lake), read the Lance datasets in `s3://$BUCKET/$PREFIX` with DuckDB or pylance
  using a read-only role ([`iam-policy-readonly.json`](../../deploy/aws/iam-policy-readonly.json)).
  See [external-access.md](../external-access.md).

## 11. Day-2 operations

| Task | How |
|---|---|
| **Logs** | `journalctl -u observe`: look for `window sealed`, `window folded`, `cluster membership`; errors are `level=ERROR` |
| **Upgrade** | Upload the new binary to `s3://$BUCKET/releases/logsearch`, then on one node at a time: `aws s3 cp s3://$BUCKET/releases/logsearch /usr/local/bin/logsearch && systemctl restart observe`. Buffered records are flushed on shutdown; the other nodes serve queries meanwhile |
| **Add a node** | Launch it as in step 6 with the next unused partition (4, 5, …) and register it with the target group. It starts ingesting and takes a share of queries within seconds |
| **Remove a node** | Deregister it from the target group first, then wait an hour plus the seal grace (5 min) so its last hour is sealed before you terminate it. Its sealed data stays searchable through the others. Never reuse its partition for a new node |
| **Lose a node's disk** | Nothing is lost: it rebuilds its caches from S3 |
| **Lose the metastore** | Restore the RDS snapshot. The data on S3 is unaffected |
| **Stop everything** | `aws ec2 stop-instances` on the nodes, `aws rds stop-db-instance` (RDS restarts itself after 7 days). Data stays on S3 |

## Clean up (deletes everything, including your data)

```sh
aws elbv2 delete-load-balancer --region $REGION --load-balancer-arn $LB_ARN
aws ec2 terminate-instances --region $REGION --instance-ids $IDS
aws elbv2 delete-target-group --region $REGION --target-group-arn $TG_ARN   # after the LB is gone
aws rds delete-db-instance --region $REGION --db-instance-identifier observe-meta --skip-final-snapshot
aws ssm delete-parameters --region $REGION --names /observe/metastore-dsn /observe/cluster-secret
aws s3 rm s3://$BUCKET --recursive && aws s3api delete-bucket --bucket $BUCKET --region $REGION
# then the security groups, the DB subnet group, the instance profile and the role
```
