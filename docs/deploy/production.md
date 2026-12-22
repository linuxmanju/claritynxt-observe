# Production deployment (AWS, Kubernetes)

ClarityNxt Observe runs as a StatefulSet of identical nodes. Every node ingests, seals and
searches; each writes its own partition (its pod ordinal) and owns a share of the data for
queries. All durable state is in two places you already know how to operate: **S3** (the logs and
traces, as open Lance datasets) and **PostgreSQL** (the catalog of datasets). Node disks are
caches and can be lost.

Not on Kubernetes? See the simpler [EC2 deployment](aws-ec2.md).

```
        OTLP / NDJSON / Grafana / API
                    │
           ┌────────▼────────┐  Kubernetes Service (any node accepts ingest and queries)
           └────────┬────────┘
     ┌──────────────┼──────────────┐
  node-0         node-1         node-2      StatefulSet; partition = pod ordinal
  disk cache     disk cache     disk cache  (gp3 volume per pod: cache + hot tail)
     └──────┬───────┴──────┬───────┘
            ▼              ▼
     S3 bucket (Lance)   PostgreSQL (RDS): windows, rollups, membership
            ▲
   DuckDB / pylance / Spark read the same datasets directly (read-only IAM)
```

## 1. Prerequisites

| | Recommendation |
|---|---|
| Kubernetes | EKS 1.28+ (the chart uses the `apps.kubernetes.io/pod-index` label) |
| Nodes | One pod per node; m7g.2xlarge (Graviton, 8 vCPU, 32 GB) or larger |
| Image | Build and push it to your registry (below); arm64 for Graviton nodes, amd64 otherwise |
| Storage class | gp3 for the per-pod volume |
| S3 | One bucket in the same region. **Add an S3 gateway VPC endpoint** (free); without it, S3 traffic goes through the NAT gateway at $0.045/GB, which can cost more than everything else |
| PostgreSQL | RDS / Aurora PostgreSQL 14+, small (db.t4g.medium is plenty for tens of nodes). Back it up as usual |
| Network | Pods reach each other on TCP 7280 (node-to-node queries) |

## 2. AWS resources

```sh
REGION=ap-south-1 BUCKET=my-observe-bucket PREFIX=observe CLUSTER=my-eks NS=observe

aws s3api create-bucket --bucket $BUCKET --region $REGION \
  --create-bucket-configuration LocationConstraint=$REGION
aws s3api put-public-access-block --bucket $BUCKET \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# IAM role for the pods (IRSA): read/write on the prefix only.
sed "s/MY-BUCKET/$BUCKET/; s#observe/#$PREFIX/#g; s#\"observe\"#\"$PREFIX\"#" deploy/aws/iam-policy-nodes.json > /tmp/policy.json
aws iam create-policy --policy-name claritynxt-observe-nodes --policy-document file:///tmp/policy.json
eksctl create iamserviceaccount --cluster $CLUSTER --namespace $NS --name claritynxt-observe \
  --attach-policy-arn arn:aws:iam::<account>:policy/claritynxt-observe-nodes --role-only \
  --role-name claritynxt-observe --approve
```

Create the PostgreSQL database (`CREATE DATABASE observe;`) and a user; the schema is created
on first start.

## 3. Build the image

```sh
REGISTRY=<account>.dkr.ecr.$REGION.amazonaws.com/claritynxt-observe
aws ecr create-repository --repository-name claritynxt-observe --region $REGION
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin ${REGISTRY%/*}
docker buildx build --platform linux/arm64 --build-arg VERSION=0.2.0 -t $REGISTRY:0.2.0 --push .
```

## 4. Install

```sh
kubectl create namespace $NS
kubectl -n $NS create secret generic observe-metastore \
  --from-literal=dsn='postgres://observe:<password>@<rds-endpoint>:5432/observe?sslmode=require'

helm install observe deploy/helm/claritynxt-observe -n $NS \
  --set image.repository=$REGISTRY --set image.tag=0.2.0 \
  --set storage.root=s3://$BUCKET/$PREFIX \
  --set metastore.existingSecret=observe-metastore \
  --set serviceAccount.create=true --set serviceAccount.name=claritynxt-observe \
  --set serviceAccount.annotations."eks\.amazonaws\.com/role-arn"=arn:aws:iam::<account>:role/claritynxt-observe \
  --set persistence.storageClassName=gp3 \
  --set replicas=3
```

Or put the same settings in a values file (see `deploy/helm/claritynxt-observe/values.yaml` for
every option, each documented).

Check it:

```sh
kubectl -n $NS rollout status statefulset/observe-claritynxt-observe
kubectl -n $NS logs observe-claritynxt-observe-0 | grep "cluster membership"   # lists all nodes
kubectl -n $NS port-forward svc/observe-claritynxt-observe 7280:7280 &
curl 'http://localhost:7280/api/v1/default/search?q=*&start=now-15m&count=true'
```

## 5. Send data

Point OpenTelemetry Collectors (or SDKs) at the Service:

```yaml
exporters:
  otlphttp/observe:
    endpoint: http://observe-claritynxt-observe.observe.svc:7280
    headers: {X-Tenant: default}
service:
  pipelines:
    logs:   {exporters: [otlphttp/observe]}
    traces: {exporters: [otlphttp/observe]}
```

Each node writes what it receives to its own partition, so the Service's load balancing spreads
ingest over the nodes. A write is acknowledged once it is committed to S3 (and is searchable from
that moment).

## 6. Grafana

Install with `--set grafanaDatasources.enabled=true` and Grafana's sidecar (kube-prometheus-stack
or the Grafana chart with `sidecar.datasources.enabled`) picks up the **ClarityNxt Logs**
(Elasticsearch) and **ClarityNxt Traces** (Jaeger) data sources. Dashboards are in
`examples/grafana/dashboards`. See [grafana.md](../grafana.md).

## 7. Open access for analysts

Give analysts a read-only role on the same prefix (`deploy/aws/iam-policy-readonly.json`), and
they can query the stored data with DuckDB, pylance or Spark, no export and no running service.
The live datasets are listed in `s3://$BUCKET/$PREFIX/_catalog/`. See
[external-access.md](../external-access.md).

## 8. Operate

| Task | How |
|---|---|
| **Scale up** | `--set replicas=5`. New pods get new partitions, start ingesting, and take a share of the queries within seconds |
| **Scale down** | Only after the leaving pods stop receiving data for an hour plus the seal grace, so their last hours get sealed. Their sealed data stays searchable by the remaining pods. (Automatic handover of a removed node's partition is on the roadmap) |
| **Upgrade** | `helm upgrade`: pods restart one at a time (PodDisruptionBudget 1); buffered records are flushed on shutdown. During a pod's restart its share of queries is served by the others |
| **Lose a pod's disk** | Nothing is lost: it rebuilds its caches from S3 |
| **Lose the metastore** | Restore the RDS backup. The data on S3 is unaffected and remains readable through the catalog files |
| **Watch** | `kubectl logs`: `window sealed`, `window folded`, `cluster membership`; errors are `level=ERROR` |

## Sizing

From the [benchmark](../benchmarks/BENCHMARK.md) (3 × m7g.2xlarge, 50M logs, S3):

- **Ingest:** about 80k logs/s per node (≈ 1.4 TB/day of 200-byte logs across 3 nodes), with
  each write durable on S3 before it is acknowledged.
- **Storage:** about 0.4× the raw NDJSON size on S3 after compaction.
- **Disk per node:** a day of the node's share of data for the cache (sealed data is cached on its
  owner), plus the hour being written. 200 GB per node covers ~1 TB/day on 3 nodes.
- **Memory:** a quarter of it (from 8 GB nodes up) caches indexes, which take about 50 MB per
  million logs: a 32 GB node keeps the most recent hours of its share in memory, and older data is
  searched from its local disk cache.

Add nodes for more ingest or more queries; both scale out.
