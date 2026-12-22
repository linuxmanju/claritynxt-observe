---
name: claritynxt-observe-aws-deploy
description: Deploy ClarityNxt Observe to AWS on EC2 (3 nodes, S3, RDS PostgreSQL, internal NLB) by following docs/deploy/aws-ec2.md step by step, with preflight checks, user confirmation before creating billable resources, verification, and a record of everything created. Use when the user asks to install, deploy or set up ClarityNxt Observe on AWS.
---

# Skill: deploy ClarityNxt Observe to AWS (EC2)

Instructions for an AI coding agent (Claude Code, or any agent that can run shell commands)
installing ClarityNxt Observe into the user's AWS account. The commands are in
[aws-ec2.md](aws-ec2.md). This file says **how to run them safely**. Follow that guide's steps in
order; don't invent other resources.

**Install as a Claude Code skill:** copy this file to `.claude/skills/aws-deploy/SKILL.md` in the
repository (or `~/.claude/skills/aws-deploy/SKILL.md` for all projects), then ask *"deploy
ClarityNxt Observe to AWS"* or run `/aws-deploy`. Other agents: give them this file as
instructions.

## Rules

1. **Confirm before spending money.** Show the plan from step 3 below and get an explicit "yes"
   before creating anything. Ask again before anything destructive (terminate, delete, `s3 rm`).
2. **Never print or log secrets.** Generate the DB password and the cluster secret in the shell,
   store them only in SSM Parameter Store (guide step 3), and don't echo them back to the user.
3. **Keep it private.** The API has no authentication or TLS. Use private subnets and an
   *internal* load balancer only. Never open port 7280 or 5432 to `0.0.0.0/0`.
4. **Stop on the first error.** Report the failing command and its output, fix the cause, and
   resume from that step. Don't skip steps or work around IAM errors with broader permissions.
5. **Record what you create.** Append every resource ID to `observe-deploy-<region>.env` in the
   working directory as you go (bucket, SG IDs, RDS ID, role, instance IDs, target group and
   load balancer ARNs). Resuming and cleaning up both depend on it. Store no secrets in it.
6. **Don't reuse names blindly.** If a resource with the guide's name already exists (bucket,
   `observe-nodes` SG, `observe-meta` DB, `observe-node` role), ask whether to reuse it or pick a
   new name.

## Procedure

### 1. Gather inputs (ask the user; suggest defaults)

| Input | Default / how to find it |
|---|---|
| `REGION` | the user's usual region, or `aws configure get region` |
| `BUCKET` | `observe-<account-id>-<region>` (must be globally unique) |
| `PREFIX` | `observe` |
| `VPC_ID`, `SUBNETS` (private, two or more AZs), `RTB_ID` | `aws ec2 describe-subnets` / `describe-route-tables`; prefer subnets with no route to an internet gateway |
| `CLIENT_CIDR` | the VPC CIDR (`aws ec2 describe-vpcs`) |
| Node type and count | `m7g.2xlarge` × 3 (Graviton). Fewer than 3 works but loses redundancy |
| Multi-AZ RDS | off for trials, on for production (`--multi-az`) |

### 2. Preflight checks (read-only)

Run these and report the results before planning:

- `aws sts get-caller-identity`: the right account? Show the account ID and ask.
- Tools: `aws --version` (v2), `go version` (1.26+), `git`, `openssl`.
- The subnets are in the VPC and in two or more AZs; the route table belongs to those subnets.
- Whether an S3 gateway endpoint already exists for the VPC
  (`aws ec2 describe-vpc-endpoints --filters Name=vpc-id,Values=$VPC_ID Name=service-name,Values=com.amazonaws.$REGION.s3`).
  If it does, skip creating one.
- Name collisions (rule 6) and service quotas for the instance type (`aws service-quotas` or a
  dry run: `aws ec2 run-instances --dry-run …`).

### 3. Show the plan and the cost, then wait for "yes"

List what will be created: the S3 bucket and gateway endpoint, 2 security groups, a
db.t4g.medium RDS instance, 2 SSM parameters, an IAM role and instance profile, 3 EC2 instances
with 200 GB gp3 disks, and an internal NLB with a target group. Rough cost: about $1,000/month
for 3 × m7g.2xlarge on demand, about $60 for RDS, plus S3 storage (about $0.01 per GB of logs per
month retained). Ask: *"Create these resources in account <id>, region <region>?"*

### 4. Run the guide

Follow [aws-ec2.md](aws-ec2.md) steps 1 → 7 exactly, appending IDs to the env file (rule 5).
Notes per step:

- **Step 3 (RDS):** `aws rds wait db-instance-available` takes 5–15 minutes. Tell the user it's
  waiting, and don't time out early.
- **Step 4 (IAM):** IAM is eventually consistent. If step 6 fails with "Invalid IAM Instance
  Profile", wait 10–20 s and retry that launch only.
- **Step 5 (binary):** build from the repository the user has checked out (or clone it). Match
  `GOARCH` to the instance type: arm64 for `*g` types, amd64 otherwise.
- **Step 6 (nodes):** partitions are 1..N, one per node, never reused. Launch each node once:
  before retrying a launch, check whether the instance was in fact created (tag
  `observe-partition`).

### 5. Verify (all must pass before you report success)

1. All targets are healthy: `aws elbv2 describe-target-health --target-group-arn $TG_ARN`. This
   can take 1–2 minutes after boot.
2. From inside the VPC, run the checks in guide step 8 via Session Manager on one node
   (`aws ssm send-command` with `AWS-RunShellScript`, or `start-session`):
   - `curl -sf localhost:7280/health/readyz`
   - `journalctl -u observe | grep "cluster membership"` lists N nodes
   - ingest the test log and find it with the search API (`count` ≥ 1)
3. On each node, `systemctl is-active observe` is `active` and the journal has no `level=ERROR`
   lines.

If a check fails: `journalctl -u observe -n 100` on the node. Usual causes are the metastore
DSN or the RDS security group (connection refused or timeout), the IAM policy (S3 403), or a
missing S3 gateway endpoint (slow or failing S3 calls through NAT).

### 6. Hand over

Tell the user:

- The load balancer URL (`$OBSERVE`) and how to point OTel Collectors and Grafana at it (guide
  steps 9–10). Recommend the APIs and Grafana for search, and direct Lance reads only for raw
  data integrations.
- That the API is private and unauthenticated, and must stay that way.
- Where the resource record is (`observe-deploy-<region>.env`), and that cleanup (guide's last
  section) deletes all data.

## Cleanup (only when asked)

Use the IDs in `observe-deploy-<region>.env`, show the user the list, and confirm. Deleting the
bucket deletes every log. Then follow the guide's *Clean up* section in order: load balancer,
instances, target group, RDS, parameters, bucket, then the security groups, DB subnet group,
instance profile and role.
