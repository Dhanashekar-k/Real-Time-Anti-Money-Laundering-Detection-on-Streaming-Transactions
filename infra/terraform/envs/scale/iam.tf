# IAM for the cluster, the nodes and three workloads. Managed policies appear only where the EKS
# docs require them (cluster role, node role, EBS CSI role). The three workload roles are inline
# policies scoped to named prefixes; no admin policy anywhere.

# --- cluster role ----------------------------------------------------------------------------------
# EKS docs "Amazon EKS cluster IAM role": trust eks.amazonaws.com, policy AmazonEKSClusterPolicy.
data "aws_iam_policy_document" "eks_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["eks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "cluster" {
  name               = "${local.cluster_name}-cluster"
  assume_role_policy = data.aws_iam_policy_document.eks_assume.json
}

resource "aws_iam_role_policy_attachment" "cluster" {
  role       = aws_iam_role.cluster.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

# --- node role -------------------------------------------------------------------------------------
# EKS docs "Amazon EKS node IAM role": AmazonEKSWorkerNodePolicy (it also carries
# eks-auth:AssumeRoleForPodIdentity for the Pod Identity agent) and AmazonEC2ContainerRegistryPullOnly
# (the current docs name PullOnly, not ReadOnly: the nodes only pull). The docs would rather attach
# AmazonEKS_CNI_Policy to a separate role for the vpc-cni add-on; here it stays on the node role,
# which the same page lists as the valid alternative, so the CNI does not depend on the Pod Identity
# agent being up before the first node is Ready.
data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "node" {
  name               = "${local.cluster_name}-node"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

resource "aws_iam_role_policy_attachment" "node" {
  for_each = toset([
    "AmazonEKSWorkerNodePolicy",
    "AmazonEC2ContainerRegistryPullOnly",
    "AmazonEKS_CNI_Policy",
  ])

  role       = aws_iam_role.node.name
  policy_arn = "arn:aws:iam::aws:policy/${each.key}"
}

# --- EKS Pod Identity trust -----------------------------------------------------------------------
# EKS docs "Create IAM role with trust policy required by EKS Pod Identity": principal
# pods.eks.amazonaws.com, actions sts:AssumeRole and sts:TagSession. The documented condition on the
# session tags pins each role to one namespace and ServiceAccount.
locals {
  pod_identities = merge(
    { for k, v in var.service_accounts : k => { namespace = v.namespace, service_account = v.name } },
    { ebs-csi = { namespace = "kube-system", service_account = "ebs-csi-controller-sa" } },
  )
}

data "aws_iam_policy_document" "pod_identity_assume" {
  for_each = local.pod_identities

  statement {
    sid     = "AllowEksAuthToAssumeRoleForPodIdentity"
    actions = ["sts:AssumeRole", "sts:TagSession"]

    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/kubernetes-namespace"
      values   = [each.value.namespace]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/kubernetes-service-account"
      values   = [each.value.service_account]
    }
  }
}

resource "aws_iam_role" "pod" {
  for_each = local.pod_identities

  name               = "${local.cluster_name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.pod_identity_assume[each.key].json
}

# The EBS CSI association is made by the add-on itself (eks.tf, pod_identity_association); the
# three workloads are associated here. The ServiceAccounts are created by Helm, not by Terraform.
resource "aws_eks_pod_identity_association" "workload" {
  for_each = var.service_accounts

  cluster_name    = aws_eks_cluster.this.name
  namespace       = each.value.namespace
  service_account = each.value.name
  role_arn        = aws_iam_role.pod[each.key].arn

  depends_on = [aws_eks_addon.pod_identity_agent]
}

# --- EBS CSI driver ---------------------------------------------------------------------------------
resource "aws_iam_role_policy_attachment" "ebs_csi" {
  role       = aws_iam_role.pod["ebs-csi"].name
  policy_arn = "arn:aws:iam::aws:policy/${var.ebs_csi_policy}"
}

# --- Flink: checkpoints/ of the scale bucket, nothing else ------------------------------------------
# The listing is not prefix-scoped: Flink's S3 file systems probe the bucket root, and key names
# alone reveal nothing. Reads and writes are scoped to checkpoints/.
data "aws_iam_policy_document" "flink" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.scale.arn]
  }

  statement {
    sid = "ReadWriteCheckpoints"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.scale.arn}/checkpoints/*"]
  }
}

resource "aws_iam_role_policy" "flink" {
  name   = "checkpoints"
  role   = aws_iam_role.pod["flink"].id
  policy = data.aws_iam_policy_document.flink.json
}

# --- MLflow server: models/ of the scale bucket, read and write ---------------------------------------
# The scorer never touches S3: it loads the model through the MLflow server (`--serve-artifacts`
# proxies the artifact store), and the publish tool writes through the same server. So the server's
# role is the only one with models/ access.
data "aws_iam_policy_document" "mlflow" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.scale.arn]
  }

  statement {
    sid       = "ReadWriteModels"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.scale.arn}/models/*"]
  }
}

resource "aws_iam_role_policy" "mlflow" {
  name   = "models"
  role   = aws_iam_role.pod["mlflow"].id
  policy = data.aws_iam_policy_document.mlflow.json
}

# --- replayer: warehouse/ of the GLUE bucket (read) and the Glue catalog (read) ---------------------
# The Glue bucket and the databases belong to infra/terraform/glue; they are named here, not owned.
# Nothing is read from landing/ (the raw CSVs) and nothing is written.
data "aws_iam_policy_document" "replayer" {
  statement {
    sid       = "ListWarehouse"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${local.glue_bucket}"]
  }

  statement {
    sid       = "ReadWarehouse"
    actions   = ["s3:GetObject"]
    resources = ["arn:aws:s3:::${local.glue_bucket}/warehouse/*"]
  }

  statement {
    sid = "GlueCatalogRead"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartitions",
    ]
    resources = concat(
      ["arn:aws:glue:${var.region}:${local.account_id}:catalog"],
      [for d in var.glue_databases : "arn:aws:glue:${var.region}:${local.account_id}:database/${d}"],
      [for d in var.glue_databases : "arn:aws:glue:${var.region}:${local.account_id}:table/${d}/*"],
    )
  }
}

resource "aws_iam_role_policy" "replayer" {
  name   = "warehouse-read"
  role   = aws_iam_role.pod["replayer"].id
  policy = data.aws_iam_policy_document.replayer.json
}

# --- case-draft worker (M14): the same read-only view of the warehouse as the replayer -----------------
# The worker reads the transactions around a case from `aml_<ds>.raw_transactions` (services/agent/
# evidence.py, AML_CATALOG=glue). Its own role and ServiceAccount (`agent`), the SAME policy document:
# S3 read of warehouse/*, Glue Get* on the named databases; no write, no landing/, no Claude key (that
# is a Kubernetes Secret, never an AWS permission).
resource "aws_iam_role_policy" "agent" {
  name   = "warehouse-read"
  role   = aws_iam_role.pod["agent"].id
  policy = data.aws_iam_policy_document.replayer.json
}
