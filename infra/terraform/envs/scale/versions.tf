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
  # (see ../../bootstrap/README.md; `make cloud-up` does it). init must pass BOTH:
  #   terraform init -backend-config="bucket=<state bucket from bootstrap>" -backend-config="profile=stream-aml"
  # The provider's `profile` (providers.tf) does not apply to the backend: without the second flag the
  # backend uses the default credential chain, i.e. possibly another account.
  backend "s3" {
    key          = "scale/terraform.tfstate"
    region       = "us-east-2"
    encrypt      = true
    use_lockfile = true
  }
}
