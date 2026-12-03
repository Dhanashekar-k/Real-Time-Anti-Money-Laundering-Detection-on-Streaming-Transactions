provider "aws" {
  region  = var.region
  profile = var.aws_profile

  # Refuse to run against any other account. This machine has other AWS profiles, and the account
  # is shared with edgarqa (D16).
  allowed_account_ids = [var.expected_account_id]

  default_tags {
    tags = {
      project = "stream-aml"
      owner   = var.owner
      ttl     = "session" # everything in this root is meant to be destroyed (make cloud-glue-down)
      stack   = "glue"    # kept on purpose until the demo; `make teardown-check` lists it as kept, not as a leftover
    }
  }
}
