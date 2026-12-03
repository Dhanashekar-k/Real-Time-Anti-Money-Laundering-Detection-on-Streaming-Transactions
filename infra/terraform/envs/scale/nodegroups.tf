# One managed node group per group of the chosen profile (profiles.tf). Fixed size, no autoscaler.

# One launch template for all groups: encrypted gp3 root volume, IMDSv2, and the tags that the
# provider's default_tags cannot put on instances and volumes the node groups launch.
resource "aws_launch_template" "node" {
  name_prefix = "${local.cluster_name}-node-"
  # Stays true: the node groups below pin `default_version`. With false, a launch-template edit would
  # create a new version that no group picks up (default_version would not move), so the change would
  # be silently ignored instead of rolled out. See the README: never edit its inputs on a live cluster.
  update_default_version = true

  block_device_mappings {
    device_name = "/dev/xvda" # the root device of the Amazon Linux EKS AMIs

    ebs {
      volume_size           = var.node_volume_gib
      volume_type           = "gp3"
      encrypted             = true # the AWS-managed aws/ebs key: no KMS cost
      delete_on_termination = true
    }
  }

  metadata_options {
    http_endpoint = "enabled"
    http_tokens   = "required" # IMDSv2 only
    # 2 is the managed-node-group default on AL2023 (EKS docs, EBS CSI page); the EBS CSI node pods
    # need it unless node.hostNetwork is set. The cost: pods can reach the node role's credentials,
    # which are only the three managed policies of iam.tf.
    http_put_response_hop_limit = 2
  }

  tag_specifications {
    resource_type = "instance"
    tags          = merge(local.tags, { cluster = local.cluster_name })
  }

  tag_specifications {
    resource_type = "volume"
    tags          = merge(local.tags, { cluster = local.cluster_name })
  }

  tag_specifications {
    resource_type = "network-interface"
    tags          = merge(local.tags, { cluster = local.cluster_name })
  }
}

resource "aws_eks_node_group" "this" {
  for_each = local.node_groups

  cluster_name    = aws_eks_cluster.this.name
  node_group_name = "${local.cluster_name}-${each.key}"
  node_role_arn   = aws_iam_role.node.arn
  subnet_ids      = aws_subnet.public[*].id

  # AL2 AMIs are not published for Kubernetes 1.34 and later; AL2023 is.
  ami_type       = "AL2023_x86_64_STANDARD"
  instance_types = [each.value.instance_type]
  capacity_type  = local.capacity_type[each.key]

  # min = max = desired: no autoscaling, so the vCPU quota cannot be exceeded by surprise.
  scaling_config {
    desired_size = each.value.count
    min_size     = each.value.count
    max_size     = each.value.count
  }

  update_config {
    max_unavailable = 1
  }

  # A stuck create or update must fail instead of billing while it waits.
  timeouts {
    create = "30m"
    update = "30m"
    delete = "30m"
  }

  launch_template {
    id      = aws_launch_template.node.id
    version = aws_launch_template.node.default_version
  }

  # Matched by the Helm values: nodeSelector `group: <name>`.
  labels = {
    group = each.key
  }

  dynamic "taint" {
    for_each = local.group_taints[each.key]

    content {
      key    = taint.value.key
      value  = taint.value.value
      effect = taint.value.effect
    }
  }

  lifecycle {
    precondition {
      condition     = contains(local.allowed_instance_types, each.value.instance_type)
      error_message = "Instance type ${each.value.instance_type} is not allowed on the Free plan (D24). Only ${join(", ", local.allowed_instance_types)}."
    }

    precondition {
      condition     = local.node_vcpus <= var.vcpu_quota
      error_message = "Profile ${var.node_profile} needs ${local.node_vcpus} vCPUs but vcpu_quota is ${var.vcpu_quota}. Pick a smaller node_profile (min12 = 12 vCPUs) or raise the quota first."
    }
  }

  # The nodes need the CNI and kube-proxy before they can be Ready, and the node role's policies
  # before they can join.
  depends_on = [
    aws_iam_role_policy_attachment.node,
    aws_eks_addon.vpc_cni,
    aws_eks_addon.kube_proxy,
    aws_eks_addon.pod_identity_agent,
  ]
}
