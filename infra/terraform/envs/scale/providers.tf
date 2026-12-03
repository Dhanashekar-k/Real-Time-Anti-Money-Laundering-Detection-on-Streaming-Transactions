provider "aws" {
  region  = var.region
  profile = var.aws_profile

  # Refuse to run against any other account. This machine has other AWS profiles, and the account
  # is shared with edgarqa (D16).
  allowed_account_ids = [var.expected_account_id]

  # default_tags reach what Terraform itself creates. They do NOT reach the EC2 instances and EBS
  # volumes the node groups launch, nor the volumes the EBS CSI driver creates for PVCs: those get
  # their tags from the launch template (nodegroups.tf) and the add-on (eks.tf).
  default_tags {
    tags = {
      project = "stream-aml"
      owner   = var.owner
      ttl     = "session" # everything in this root is meant to be destroyed (make cloud-down)
      stack   = "scale"   # which Terraform root made it: `make teardown-check` judges stack=scale
    }
  }
}
