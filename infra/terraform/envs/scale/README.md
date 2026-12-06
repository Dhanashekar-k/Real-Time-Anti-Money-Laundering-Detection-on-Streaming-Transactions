# infra/terraform/envs/scale

The EKS scale replay of M09 (Part B1 and the B2 IAM): a VPC, an EKS cluster with fixed-size managed node
groups, ECR repositories, the scale run's own S3 bucket, and EKS Pod Identity roles for Flink, the
replayer and the MLflow server. Helm releases (Strimzi, Flink operator, apps) are not here.
**Written and validated (`terraform fmt`, `init -backend=false`, `validate`, static tests). Not planned,
not applied, nothing has run on AWS. `cost-guard` reviewed commit 5d9d578; its findings are fixed here.**

## What it creates

| Resource | Notes |
|---|---|
| `aws_vpc.this` + 2 public subnets, internet gateway, route table | 2 AZs, **no NAT gateway**, no load balancers, **no security groups of its own** (nodes use the cluster security group EKS creates). Nodes get public IPs |
| `aws_vpc_endpoint.s3` | S3 **gateway** endpoint on the public route table (free, VPC docs) |
| `aws_eks_cluster.this` `stream-aml-scale` | Kubernetes `1.36` (variable; cert-manager 1.21 lists up to 1.36), auth mode `API`, control-plane logging **off**, `upgrade_policy STANDARD` (never enters billed extended support), public + private API endpoint |
| `aws_eks_access_entry.admin` + policy association | `AmazonEKSClusterAdminPolicy`, cluster scope, for `admin_principal_arn` (see "Who gets kubectl") |
| `aws_eks_addon` x5 | `vpc-cni`, `kube-proxy`, `eks-pod-identity-agent` (before the nodes), `coredns`, `aws-ebs-csi-driver` (after them) |
| `aws_eks_node_group.this` (4) | one per group of the profile, fixed size, AL2023, `ON_DEMAND`, label `group=<name>`, taints on kafka and flink |
| `aws_launch_template.node` | encrypted gp3 20 GiB root volume, IMDSv2, tags for instances, volumes and ENIs |
| `aws_iam_role` x6 | cluster, node, EBS CSI, and the Pod Identity roles `flink`, `replayer`, `mlflow` |
| `aws_eks_pod_identity_association.workload` (3) | namespace/ServiceAccount below |
| `aws_ecr_repository.image` (6) | `stream-aml/{replayer,connector,flink-features,scorer,alerts,mlflow}` |
| `aws_s3_bucket.scale` `stream-aml-scale-<account>` | private, SSE-S3, TLS-only, unversioned, `force_destroy` |

54 resource instances at `q16`, counting `count`/`for_each` instances and the S3 and ECR sub-resources
(counted by hand from the config; `terraform plan` is the real count and has not been run).

### Node profiles (`node_profile`, default `min12`; `none` = control plane only)

The table is `local.profiles` in `profiles.tf` and `NODE_PROFILES` in `ops/cloud_scale.py`; a unit test
compares them. Every instance is 2 vCPU (`m7i-flex.large` 8 GiB, `c7i-flex.large` 4 GiB). Only those two
types are allowed (CLAUDE.md rule 10): a precondition on every node group rejects anything else.

| Profile | system | kafka (taint `dedicated=kafka:NoSchedule`) | flink (taint `dedicated=flink:NoSchedule`) | apps | Nodes | vCPUs |
|---|---|---|---|---|---|---|
| `none` (the EKS probe: VPC + control plane, no node group, no add-on; about $0.10/h) | - | - | - | - | 0 | 0 |
| `q16` (Session B only) | 1 x m7i-flex | 3 x m7i-flex | 2 x m7i-flex | 2 x c7i-flex | 8 | 16 |
| `min12` | 1 x m7i-flex | 1 x m7i-flex | 2 x m7i-flex | 2 x c7i-flex | 6 | 12 |
| `full24` | 2 x m7i-flex | 3 x m7i-flex | 4 x m7i-flex | 3 x c7i-flex | 12 | 24 (needs a quota increase, not granted, D24) |

- `min = max = desired = count` and there is no autoscaler: the quota cannot be exceeded by surprise.
- **Quota guard:** a precondition fails the **plan** if the profile's vCPUs exceed `vcpu_quota` (default 16).
  It does not know what else is running in the shared account (D16); `make cloud-preflight` checks that.
  `q16` uses the whole quota.
- Helm must use `nodeSelector: {group: kafka|flink|apps|system}` and tolerate `dedicated=kafka` /
  `dedicated=flink` (`NoSchedule`). `system` and `apps` are untainted.
- `spot_for_flink_and_apps` (default `false`) switches the flink and apps groups to `SPOT`. The Spot quota
  is 32 but untested; the manual says to try it once.
- Root volume 20 GiB: the node holds only the OS and container images; Kafka data is on EBS PVCs.

### Pod Identity (names are variables, `service_accounts`)

| Workload | Namespace / ServiceAccount | Allowed |
|---|---|---|
| Flink | `aml` / `flink` | list the scale bucket; read, write, delete `checkpoints/*` |
| replayer | `aml` / `replayer` | list the Glue bucket; read `warehouse/*`; Glue `GetDatabase/GetTable/GetTables/GetPartitions` on `aml_hi_small`, `aml_hi_large` (and their tables) |
| case-draft worker (M14) | `aml` / `agent` | the replayer's policy: list the Glue bucket; read `warehouse/*`; Glue `Get*` on the same databases (the worker reads transactions around a case) |
| MLflow server | `aml` / `mlflow` | list the scale bucket; read, write, delete `models/*` (the scorer has no AWS role: it loads models through the server) |
| EBS CSI controller | `kube-system` / `ebs-csi-controller-sa` | `AmazonEBSCSIDriverPolicyV2` |

Trust policy: principal `pods.eks.amazonaws.com`, actions `sts:AssumeRole` and `sts:TagSession`, with the
documented condition pinning the namespace and ServiceAccount session tags. The Helm charts create the
ServiceAccounts with these exact names, and pods should set `AWS_REGION` (the SDKs need a region; not
checked what the pinned Flink/boto3 versions do without one). Nothing here can write to the Glue bucket
or read `landing/`.

### Why the scale bucket is separate from the Glue bucket

The Glue root's bucket has one whole-bucket lifecycle configuration, owned by that root: a second root
cannot add rules to it. It is also destroyed on its own by `make cloud-glue-down`. The scale cluster
must be destroyable without touching the warehouse and the warehouse without touching the cluster, so
`stream-aml-scale-<account>` holds only `checkpoints/` (expire after 3 days) and `models/` (no expiry),
aborts multipart uploads after 2 days and expires noncurrent versions (a no-op, versioning is off). The
replayer reads the warehouse in the Glue bucket by name; this root owns nothing of it.

### Tags

`default_tags` (`project=stream-aml`, `owner`, `ttl=session`, `stack=scale`) do **not** reach EC2 instances, node
volumes and the EBS volumes the CSI driver creates for PVCs. The launch template tags instances, volumes
and ENIs; the EBS CSI add-on gets `controller.extraVolumeTags` with the same four tags, so a tag-based
`make teardown-check` (CLEAN = nothing with `stack=scale` left; D84) finds them. The cluster security group and the cluster's own ENIs are created by
EKS and are removed with the cluster.

### Who gets kubectl

`authentication_mode = "API"`; the creator is **not** made admin implicitly (`bootstrap_cluster_creator_admin_permissions = false`),
the principal in `admin_principal_arn` is.

- **`admin_principal_arn` is required (no default).** It must be an IAM role or user ARN, **with its path**:
  `arn:aws:iam::<12 digits>:role/<path>/<name>`; for this account the role is
  `.../role/managed/AccountFullAccessRole`. A wrong value locks everybody out of kubectl; then Helm and the PVC
  cleanup cannot run, which orphans the three 100 GiB Kafka EBS volumes. A guessed default is exactly that
  failure, so there is none.
- **Paths:** EKS access entries accept a role ARN that includes its path; only the `aws-auth` ConfigMap
  cannot (the AWS docs for access entries say so), and this root does not use `aws-auth`. Do not strip the path.
  An SSO role's ARN (`role/aws-reserved/sso.amazonaws.com/<region>/AWSReservedSSO_<set>_<hash>`) works the same
  way. Whether the API takes the pathed ARN for THIS role is first exercised by the probe's apply
  (`terraform plan` cannot check it); the principal cannot be changed after the entry exists.
- **`endpoint_public_access_cidrs` is required (no default)**: put your own address, for example
  `["203.0.113.7/32"]` (a documentation address; use yours). A list containing `0.0.0.0/0` is refused unless
  `allow_open_api = true` (default `false`). Every API call is IAM-authenticated either way.

## Run it (you, in your own terminal; never raw terraform)

1. `cp infra/terraform/envs/scale/terraform.tfvars.example infra/terraform/envs/scale/terraform.tfvars`
   and fill in the account ID, `admin_principal_arn` and `endpoint_public_access_cidrs` (gitignored).
   `make cloud-bootstrap` must have been applied once.
2. `make cloud-preflight`: read-only quota check (the vCPU quota vs what is running now).
3. `make cloud-up`: init with the state bucket, shows the plan, waits for `yes`.
4. ... `cloud-images`, `cloud-deploy`, the replay ...
5. `make cloud-down`: uninstalls the Helm releases, waits for the PVC volumes to go, then shows the
   destroy plan and waits for `yes`. Then `make teardown-check`.

No `-auto-approve` anywhere. State: `s3://<bootstrap bucket>/scale/terraform.tfstate`, locked with `use_lockfile`.

**Backend config.** The `s3` backend is partial, and the provider's `profile` does not apply to it. `init` must
pass both: `terraform init -backend-config="bucket=<state bucket>" -backend-config="profile=stream-aml"`.
Without the second flag the backend uses the default credential chain, which may be another account.

### Never edit these on a live cluster

Never edit launch-template inputs (volume size, tags, metadata options), the AMI or the Kubernetes version on a
LIVE cluster: with q16 there is no vCPU headroom for the surge node (the managed-node-group update fails with
`VcpuLimitExceeded` while 8 nodes keep billing). Destroy and recreate (`make cloud-down`, `make cloud-up`).
`update_default_version` stays `true` on purpose: the node groups pin `default_version`, so `false` would make
a template edit silently do nothing. The node groups have 30 minute `create`/`update`/`delete` timeouts so a
stuck operation fails instead of billing.

If `apply` fails part-way, run `make cloud-down` straight away: the cluster bills ~$0.93/h.

`kubernetes_version` is validated against an allow-list of the versions in standard support
(`1.37`, `1.36`, `1.35`, as of 2026-12-03; 1.34's standard support ended 2026-12-02, and extended support costs
$0.60/h instead of $0.10/h). Update the list in `variables.tf` every session from
<https://docs.aws.amazon.com/eks/latest/userguide/kubernetes-versions.html>.

## Things to know

- **ECR is `IMMUTABLE`** (tag = git SHA). Pushing a tag that exists fails, so an image step that rebuilds
  the same commit must skip it. Last 10 images are kept; `force_delete = true` removes the repositories
  with images in them.
- **Ordering:** `bootstrap_self_managed_addons = false`, so Terraform owns the add-ons: `vpc-cni`,
  `kube-proxy` and the Pod Identity agent first, then the node groups, then `coredns` and the EBS CSI
  driver (Deployments need a node). Add-on versions are EKS's defaults, not pinned.
- **EBS CSI:** the V2 policy only lets the driver touch volumes tagged `ebs.csi.aws.com/cluster=true`
  (its own). If PVC provisioning is refused with `UnauthorizedOperation`, set
  `ebs_csi_policy = "AmazonEBSCSIDriverPolicy"` (broader). `node.tolerateAllTaints = true` is set so the
  node plugin runs on the tainted kafka nodes.
- **IMDS:** hop limit 2 (the managed-node-group default), IMDSv2 required. Pods can therefore reach the
  node role's credentials: the node role has only `AmazonEKSWorkerNodePolicy`,
  `AmazonEC2ContainerRegistryPullOnly` and `AmazonEKS_CNI_Policy`. The docs prefer the CNI policy on its
  own role; it stays on the node role so the CNI does not wait for the Pod Identity agent.
- **Leftovers on destroy:** a Kafka PVC volume or a Kubernetes-created ENI can block the VPC or leave a
  volume behind if Helm was not uninstalled first (`cloud-down` does that order).
- **Cost:** the EKS control plane is billed per hour while the cluster exists, plus 8 instances (q16) and
  their volumes. Figures belong to `make cloud-up`'s banner (`ops/cloud_scale.py cost-table`); none are
  stated here.

## Checked (read 2026-12-03) and not checked

Checked against AWS or Terraform provider documentation, or by `terraform validate` (the provider's
schema) in this session:

- EKS node IAM role: `AmazonEKSWorkerNodePolicy` (also carries the Pod Identity agent permission) and
  `AmazonEC2ContainerRegistryPullOnly`; `AmazonEKS_CNI_Policy` on the node role or on a separate role;
  trust principal `ec2.amazonaws.com` (EKS user guide, "Amazon EKS node IAM role").
- EKS cluster role: `AmazonEKSClusterPolicy`, principal `eks.amazonaws.com` (user guide, cluster IAM role).
- Pod Identity trust policy: `pods.eks.amazonaws.com`, `sts:AssumeRole` + `sts:TagSession`, namespace and
  ServiceAccount session-tag condition (user guide, "Create IAM role with trust policy required by EKS
  Pod Identity"); agent add-on name `eks-pod-identity-agent` and its node-role requirement.
- Access policy ARN `arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy`, cluster scope
  (user guide, "Associate access policies with access entries").
- `AL2023_x86_64_STANDARD` is a valid `amiType` (EKS API reference, `Nodegroup`) and is accepted by the
  provider (`terraform validate` rejects a wrong value with the full list); `capacityType` `ON_DEMAND` or
  `SPOT`; taint effects `NO_SCHEDULE` etc. (provider docs, `aws_eks_node_group`).
- `aws_eks_addon` `pod_identity_association { role_arn, service_account }` and `configuration_values`
  (provider docs).
- EBS CSI: AWS recommends Pod Identity; the docs now use `AmazonEBSCSIDriverPolicyV2`, whose policy text
  limits it to volumes tagged `ebs.csi.aws.com/cluster=true`; the controller ServiceAccount is
  `ebs-csi-controller-sa`; the Helm chart has `controller.extraVolumeTags` and `node.tolerateAllTaints`
  (default true) (EKS user guide, IAM managed-policy reference, chart `values.yaml`).
- S3 gateway endpoint: no additional charge, attached to route tables, same Region as the bucket (VPC docs).
- `terraform fmt -check`, `init -backend=false`, `validate`: pass. Profile arithmetic (16 / 12 / 24 vCPUs,
  8 / 6 / 12 nodes) evaluated with `terraform console` on the locals alone.

**NOT checked:**

- Anything against a real account: no `plan`, no `apply`. Whether the preconditions fire as intended in
  a plan is untested (only the arithmetic was).
- That the EBS CSI **add-on's** configuration schema accepts `controller.extraVolumeTags` and
  `node.tolerateAllTaints` (checked in the chart's `values.yaml`, not with `aws eks describe-addon-configuration`).
  A bad key fails the add-on at apply time.
- That the current add-on version tags new volumes with `ebs.csi.aws.com/cluster=true`, which the V2
  policy requires (the policy page says so; the driver version was not looked up).
- That Kubernetes `1.36` exists in `us-east-2` today (taken from the verified-facts brief, not
  re-read), and which EKS-default add-on versions come with it.
- That the AL2023 EKS AMI's root snapshot fits the 20 GiB volume (it is the EKS default size).
- That `bootstrap_self_managed_addons = false` with explicit add-ons reaches Ready nodes in this order,
  and that the Pod Identity agent add-on is `ACTIVE` with zero nodes.
- The Free plan's handling of EKS, ECR, Pod Identity associations and access entries (CLAUDE.md lists only EC2/EKS instance types).
- Pod Identity needs the SDK in each workload to be new enough and to know its region.
- Cost: no price has been looked up for this README.

## Residual risks, accepted for now

Not changed in the IAM; recorded so they are a decision, not a surprise.

- **Node role and IMDS.** The node role carries `AmazonEKS_CNI_Policy` (ENI actions on `*`) and the IMDS hop
  limit is 2, so **any pod can use the node role** in this shared account. AWS recommends a separate CNI role
  through Pod Identity. Not done because it cannot be verified without a cluster.
- **Pod Identity trust policies** pin the namespace and ServiceAccount but not the cluster: a same-named
  ServiceAccount in another cluster of this account could assume the same role.
- **Flink checkpoint cost.** S3 PUT requests are billed per request. At a 5 s checkpoint interval the number
  of PUTs is about 50-200 per checkpoint (an estimate, **not measured**). Use an interval of **30 s or more**
  for the ladder runs.
