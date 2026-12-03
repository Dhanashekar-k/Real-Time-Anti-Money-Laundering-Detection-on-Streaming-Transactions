resource "aws_eks_cluster" "this" {
  name     = local.cluster_name
  version  = var.kubernetes_version
  role_arn = aws_iam_role.cluster.arn

  # Control-plane logs OFF: CloudWatch Logs ingestion is billed and nothing here reads them.
  enabled_cluster_log_types = []

  # No self-managed vpc-cni/kube-proxy/coredns: every add-on is an explicit aws_eks_addon below,
  # so Terraform owns their versions and ordering. Cannot be changed after creation.
  bootstrap_self_managed_addons = false

  access_config {
    # Access entries only (no aws-auth ConfigMap). The creator is NOT made admin implicitly: the
    # principal in local.admin_principal_arn gets an explicit entry below.
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = false
  }

  # Extended support costs several times the standard hourly rate; STANDARD makes the cluster
  # upgrade automatically instead of ever entering it.
  upgrade_policy {
    support_type = "STANDARD"
  }

  vpc_config {
    subnet_ids = aws_subnet.public[*].id

    # The public endpoint is what kubectl on the owner's laptop uses (every call is IAM
    # authenticated; narrow it with endpoint_public_access_cidrs). The private endpoint keeps
    # node-to-API traffic inside the VPC. Security groups: the cluster security group EKS creates.
    endpoint_public_access  = true
    endpoint_private_access = true
    public_access_cidrs     = var.endpoint_public_access_cidrs
  }

  depends_on = [aws_iam_role_policy_attachment.cluster]
}

# --- kubectl access --------------------------------------------------------------------------------
resource "aws_eks_access_entry" "admin" {
  cluster_name  = aws_eks_cluster.this.name
  principal_arn = local.admin_principal_arn
  type          = "STANDARD"
}

resource "aws_eks_access_policy_association" "admin" {
  cluster_name  = aws_eks_cluster.this.name
  principal_arn = aws_eks_access_entry.admin.principal_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy"

  access_scope {
    type = "cluster"
  }
}

# --- add-ons -----------------------------------------------------------------------------------------
# No addon_version: EKS picks its default for the cluster version (not pinned, so not reproducible
# across months; the applied versions are readable with `aws eks describe-addon`).
#
# Before the first node: the CNI and kube-proxy (a node is not Ready without them) and the Pod
# Identity agent (a DaemonSet, so it is ACTIVE with zero nodes).
resource "aws_eks_addon" "vpc_cni" {
  count = local.has_nodes ? 1 : 0

  cluster_name = aws_eks_cluster.this.name
  addon_name   = "vpc-cni"
}

resource "aws_eks_addon" "kube_proxy" {
  count = local.has_nodes ? 1 : 0

  cluster_name = aws_eks_cluster.this.name
  addon_name   = "kube-proxy"
}

resource "aws_eks_addon" "pod_identity_agent" {
  count = local.has_nodes ? 1 : 0

  cluster_name = aws_eks_cluster.this.name
  addon_name   = "eks-pod-identity-agent"
}

# After the nodes: both are Deployments and stay unhealthy without a schedulable node.
resource "aws_eks_addon" "coredns" {
  count = local.has_nodes ? 1 : 0

  cluster_name = aws_eks_cluster.this.name
  addon_name   = "coredns"

  depends_on = [aws_eks_node_group.this]
}

resource "aws_eks_addon" "ebs_csi" {
  count = local.has_nodes ? 1 : 0

  cluster_name = aws_eks_cluster.this.name
  addon_name   = "aws-ebs-csi-driver"

  # Pod Identity (the EKS docs' recommendation for this driver) instead of IRSA: no OIDC provider.
  pod_identity_association {
    role_arn        = aws_iam_role.pod["ebs-csi"].arn
    service_account = "ebs-csi-controller-sa"
  }

  # Tags on every volume the driver creates for a PVC. default_tags cannot reach them, and
  # `make teardown-check` finds leftovers by tag. The node DaemonSet must run on the tainted kafka
  # nodes: the chart's default node.tolerateAllTaints is true (checked in values.yaml of
  # aws-ebs-csi-driver master; the add-on's own schema was NOT checked, see README).
  configuration_values = jsonencode({
    controller = {
      extraVolumeTags = local.tags
    }
    node = {
      tolerateAllTaints = true
    }
  })

  depends_on = [
    aws_eks_node_group.this,
    aws_eks_addon.pod_identity_agent,
    aws_iam_role_policy_attachment.ebs_csi,
  ]
}
