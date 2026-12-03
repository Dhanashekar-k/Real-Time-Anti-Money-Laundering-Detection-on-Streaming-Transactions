data "aws_caller_identity" "current" {}

locals {
  account_id   = data.aws_caller_identity.current.account_id
  cluster_name = var.cluster_name

  # CLAUDE.md rule 10 / D24: the Free plan allows only these two node types here (2 vCPU each:
  # m7i-flex.large 8 GiB, c7i-flex.large 4 GiB). Enforced by a precondition on every node group.
  allowed_instance_types = ["m7i-flex.large", "c7i-flex.large"]
  vcpus_per_type = {
    "m7i-flex.large" = 2
    "c7i-flex.large" = 2
  }

  # Node profiles: group -> { count, instance_type }. The same table is NODE_PROFILES in
  # ops/cloud_scale.py (tests/unit/test_scale_stage.py compares them; keep them EXACT).
  # Fixed size on purpose: min = max = desired = count and no autoscaler, so the vCPU quota
  # cannot be exceeded by surprise.
  profiles = {
    # The EKS probe: control plane and VPC only. No node group, so no add-on that needs a node.
    none = {}
    q16 = {
      system = { count = 1, instance_type = "m7i-flex.large" }
      kafka  = { count = 3, instance_type = "m7i-flex.large" }
      flink  = { count = 2, instance_type = "m7i-flex.large" }
      apps   = { count = 2, instance_type = "c7i-flex.large" }
    }
    min12 = {
      system = { count = 1, instance_type = "m7i-flex.large" }
      kafka  = { count = 1, instance_type = "m7i-flex.large" }
      flink  = { count = 2, instance_type = "m7i-flex.large" }
      apps   = { count = 2, instance_type = "c7i-flex.large" }
    }
    full24 = {
      system = { count = 2, instance_type = "m7i-flex.large" }
      kafka  = { count = 3, instance_type = "m7i-flex.large" }
      flink  = { count = 4, instance_type = "m7i-flex.large" }
      apps   = { count = 3, instance_type = "c7i-flex.large" }
    }
  }

  node_groups = local.profiles[var.node_profile]
  # concat([0], ...) because sum([]) is an error: node_profile = "none" has no node group
  node_count = sum(concat([0], [for g in local.node_groups : g.count]))
  node_vcpus = sum(concat([0], [for g in local.node_groups : g.count * local.vcpus_per_type[g.instance_type]]))
  has_nodes  = local.node_count > 0

  # Taints keep Kafka and Flink pods off each other's nodes and keep everything else off both.
  # The Helm values use nodeSelector `group: <name>` and tolerate `dedicated=kafka|flink`
  # (effect NoSchedule). system and apps are untainted.
  group_taints = {
    system = []
    kafka  = [{ key = "dedicated", value = "kafka", effect = "NO_SCHEDULE" }]
    flink  = [{ key = "dedicated", value = "flink", effect = "NO_SCHEDULE" }]
    apps   = []
  }

  # Tags for what default_tags cannot reach (launch-template-created instances and volumes,
  # PVC volumes). Same four tags as the provider's default_tags: `make teardown-check` is tag-based
  # and judges stack=scale.
  tags = {
    project = "stream-aml"
    owner   = var.owner
    ttl     = "session"
    stack   = "scale"
  }

  # Spot only for the groups the variable names.
  capacity_type = {
    system = "ON_DEMAND"
    kafka  = "ON_DEMAND"
    flink  = var.spot_for_flink_and_apps ? "SPOT" : "ON_DEMAND"
    apps   = var.spot_for_flink_and_apps ? "SPOT" : "ON_DEMAND"
  }

  admin_principal_arn = var.admin_principal_arn
  glue_bucket         = "stream-aml-glue-${local.account_id}" # owned by ../../glue, referenced by name only
  scale_bucket        = "stream-aml-scale-${local.account_id}"
}
