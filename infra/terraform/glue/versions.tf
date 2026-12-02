terraform {
  # use_lockfile (S3-native state locking, used by every other root) is GA from Terraform 1.11.
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.73"
    }
  }

  # Partial backend config: the bucket name contains the account ID, so it is passed at init time
  # (see ../bootstrap/README.md; `make cloud-glue-up` does it):
  #   terraform init -backend-config="bucket=<state bucket from bootstrap>"
  backend "s3" {
    key          = "glue/terraform.tfstate"
    region       = "us-east-2"
    encrypt      = true
    use_lockfile = true
  }
}
