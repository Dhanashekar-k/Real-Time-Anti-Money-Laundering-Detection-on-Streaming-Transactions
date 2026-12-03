# Offline plan of every node profile (no AWS call: the provider is a mock). Run by `make tf-check`.
#
# Asserts what the profile table promises: the number of nodes, the vCPUs (what counts against the
# On-Demand quota), which groups exist, and which add-ons exist (none without a node). The numbers are
# the same ones as NODE_PROFILES in ops/cloud_scale.py; tests/unit/test_scale_stage.py compares those.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
      arn        = "arn:aws:sts::123456789012:assumed-role/test/test"
      user_id    = "AIDATEST"
    }
  }

  mock_data "aws_availability_zones" {
    defaults = {
      names    = ["us-east-2a", "us-east-2b", "us-east-2c"]
      zone_ids = ["use2-az1", "use2-az2", "use2-az3"]
    }
  }

  # Values the mock would otherwise make up as random strings that an ARN check or a JSON policy rejects.
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
}

variables {
  expected_account_id          = "123456789012"
  admin_principal_arn          = "arn:aws:iam::123456789012:role/managed/AccountFullAccessRole"
  endpoint_public_access_cidrs = ["203.0.113.7/32"]
}

run "profile_none" {
  command = plan

  variables {
    node_profile = "none"
  }

  assert {
    condition     = sum(concat([0], [for g in aws_eks_node_group.this : g.scaling_config[0].desired_size])) == 0
    error_message = "none: expected 0 nodes"
  }

  assert {
    condition     = output.node_vcpus == 0
    error_message = "none: expected 0 vCPUs"
  }

  assert {
    condition     = jsonencode(sort(keys(aws_eks_node_group.this))) == jsonencode([])
    error_message = "none: unexpected node groups"
  }

  assert {
    condition     = length(aws_eks_addon.ebs_csi) + length(aws_eks_addon.vpc_cni) + length(aws_eks_addon.coredns) == 0
    error_message = "none: add-ons that need a node exist exactly when there are nodes"
  }

  assert {
    condition     = aws_eks_access_entry.admin.principal_arn == var.admin_principal_arn
    error_message = "none: the admin access entry must carry the principal ARN including its path"
  }
}

run "profile_min12" {
  command = plan

  variables {
    node_profile = "min12"
  }

  assert {
    condition     = sum(concat([0], [for g in aws_eks_node_group.this : g.scaling_config[0].desired_size])) == 6
    error_message = "min12: expected 6 nodes"
  }

  assert {
    condition     = output.node_vcpus == 12
    error_message = "min12: expected 12 vCPUs"
  }

  assert {
    condition     = jsonencode(sort(keys(aws_eks_node_group.this))) == jsonencode(["apps", "flink", "kafka", "system"])
    error_message = "min12: unexpected node groups"
  }

  assert {
    condition     = length(aws_eks_addon.ebs_csi) + length(aws_eks_addon.vpc_cni) + length(aws_eks_addon.coredns) == 3
    error_message = "min12: add-ons that need a node exist exactly when there are nodes"
  }

  assert {
    condition     = aws_eks_access_entry.admin.principal_arn == var.admin_principal_arn
    error_message = "min12: the admin access entry must carry the principal ARN including its path"
  }
}

run "profile_q16" {
  command = plan

  variables {
    node_profile = "q16"
  }

  assert {
    condition     = sum(concat([0], [for g in aws_eks_node_group.this : g.scaling_config[0].desired_size])) == 8
    error_message = "q16: expected 8 nodes"
  }

  assert {
    condition     = output.node_vcpus == 16
    error_message = "q16: expected 16 vCPUs"
  }

  assert {
    condition     = jsonencode(sort(keys(aws_eks_node_group.this))) == jsonencode(["apps", "flink", "kafka", "system"])
    error_message = "q16: unexpected node groups"
  }

  assert {
    condition     = length(aws_eks_addon.ebs_csi) + length(aws_eks_addon.vpc_cni) + length(aws_eks_addon.coredns) == 3
    error_message = "q16: add-ons that need a node exist exactly when there are nodes"
  }

  assert {
    condition     = aws_eks_access_entry.admin.principal_arn == var.admin_principal_arn
    error_message = "q16: the admin access entry must carry the principal ARN including its path"
  }
}

run "profile_full24" {
  command = plan

  variables {
    node_profile = "full24"
    vcpu_quota   = 24 # a raised quota; with the default 16 the plan is refused (the run below)
  }

  assert {
    condition     = sum(concat([0], [for g in aws_eks_node_group.this : g.scaling_config[0].desired_size])) == 12
    error_message = "full24: expected 12 nodes"
  }

  assert {
    condition     = output.node_vcpus == 24
    error_message = "full24: expected 24 vCPUs"
  }

  assert {
    condition     = jsonencode(sort(keys(aws_eks_node_group.this))) == jsonencode(["apps", "flink", "kafka", "system"])
    error_message = "full24: unexpected node groups"
  }

  assert {
    condition     = length(aws_eks_addon.ebs_csi) + length(aws_eks_addon.vpc_cni) + length(aws_eks_addon.coredns) == 3
    error_message = "full24: add-ons that need a node exist exactly when there are nodes"
  }

  assert {
    condition     = aws_eks_access_entry.admin.principal_arn == var.admin_principal_arn
    error_message = "full24: the admin access entry must carry the principal ARN including its path"
  }
}

run "full24_is_refused_under_the_16_vcpu_quota" {
  command = plan

  variables {
    node_profile = "full24"
  }

  expect_failures = [aws_eks_node_group.this]
}
