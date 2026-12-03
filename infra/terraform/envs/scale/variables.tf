variable "region" {
  description = "AWS region for everything in this project (D35)."
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "Named AWS CLI profile for the stream-aml account."
  type        = string
  default     = "stream-aml"
}

variable "expected_account_id" {
  description = "12-digit ID of the stream-aml AWS account. The provider refuses any other account."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "expected_account_id must be a 12-digit AWS account ID."
  }
}

variable "owner" {
  description = "Value of the `owner` tag."
  type        = string
  default     = "shekar"
}

variable "cluster_name" {
  description = "EKS cluster name, also the prefix of the IAM roles and node groups."
  type        = string
  default     = "stream-aml-scale"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,38}$", var.cluster_name))
    error_message = "cluster_name must be lower-case letters, digits and hyphens, 3 to 39 characters, starting with a letter."
  }
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version (default 1.36, the newest that cert-manager 1.21 lists, D81), one in STANDARD support (billed $0.10/h; extended support is $0.60/h, so the cluster also sets upgrade_policy to STANDARD). The allow-list below is what the AWS docs showed on 2026-12-03 (1.34's standard support ended 2026-12-02)."
  type        = string
  default     = "1.36"

  # UPDATE THIS LIST every session from https://docs.aws.amazon.com/eks/latest/userguide/kubernetes-versions.html
  # (versions in standard support only; drop a version the day its standard support ends).
  validation {
    condition     = contains(["1.37", "1.36", "1.35"], var.kubernetes_version)
    error_message = "kubernetes_version must be one of 1.37, 1.36, 1.35 (standard support on 2026-12-03). An older version is billed at the extended-support rate; if the docs list a newer one, update the allow-list in variables.tf."
  }
}

variable "node_profile" {
  description = "Node layout, a key of local.profiles (profiles.tf; ops/cloud_scale.py NODE_PROFILES is the same table). none = VPC and control plane only, no nodes, no add-ons (the EKS probe, about $0.10/h); min12 = 6 nodes / 12 vCPU (the default and Session A: Kafka without replication); q16 = 8 nodes / 16 vCPU (the whole quota, Session B only); full24 = 12 nodes / 24 vCPU (needs a vCPU quota increase to 24, not granted, D24)."
  type        = string
  default     = "min12"

  validation {
    condition     = contains(["none", "min12", "q16", "full24"], var.node_profile)
    error_message = "node_profile must be one of none, min12, q16, full24."
  }
}

variable "vcpu_quota" {
  description = "The account's Running On-Demand Standard vCPU quota (16 in us-east-2, shared with edgarqa, D16). The plan fails if the profile needs more vCPUs than this. It does not know what else is running: `make cloud-preflight` checks that."
  type        = number
  default     = 16

  validation {
    condition     = var.vcpu_quota >= 2 && var.vcpu_quota == floor(var.vcpu_quota)
    error_message = "vcpu_quota must be a whole number of at least 2."
  }
}

variable "spot_for_flink_and_apps" {
  description = "Run the flink and apps node groups as SPOT instead of ON_DEMAND. The Spot quota is 32 vCPUs but untested (D35); the manual says to try it once. A Spot interruption kills a TaskManager or a connector, so a clean ladder run wants false."
  type        = bool
  default     = false
}

variable "vpc_cidr" {
  description = "CIDR of the VPC. Two /24 public subnets are cut from it."
  type        = string
  default     = "10.42.0.0/16"

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0)) && tonumber(split("/", var.vpc_cidr)[1]) <= 22
    error_message = "vpc_cidr must be a valid CIDR no smaller than /22."
  }
}

variable "endpoint_public_access_cidrs" {
  description = "CIDRs allowed to reach the PUBLIC Kubernetes API endpoint. No default: set your own address, e.g. [\"203.0.113.7/32\"] (kubectl and Helm run from your machine). Exactly [\"0.0.0.0/0\"] (anywhere) is refused unless allow_open_api is true."
  type        = list(string)

  validation {
    condition     = length(var.endpoint_public_access_cidrs) > 0 && alltrue([for c in var.endpoint_public_access_cidrs : can(cidrhost(c, 0))])
    error_message = "endpoint_public_access_cidrs must be a non-empty list of valid CIDRs."
  }

  validation {
    condition     = var.allow_open_api || !contains(var.endpoint_public_access_cidrs, "0.0.0.0/0")
    error_message = "endpoint_public_access_cidrs contains 0.0.0.0/0. Use your own /32, or set allow_open_api = true to accept an API endpoint open to the internet (every call is still IAM-authenticated)."
  }
}

variable "allow_open_api" {
  description = "Allow 0.0.0.0/0 in endpoint_public_access_cidrs. Default false: the public API endpoint must be narrowed to your own address."
  type        = bool
  default     = false
}

variable "admin_principal_arn" {
  description = "REQUIRED, no default. IAM role or user that gets cluster-admin through an EKS access entry (authentication mode API; the creator is NOT made admin implicitly). A wrong value locks everybody out of kubectl, and then Helm and PVC cleanup cannot run, which orphans the three 100 GiB Kafka EBS volumes. Form: arn:aws:iam::<12 digits>:role/<name> (or :user/<name>). An SSO role's ARN contains the path aws-reserved/sso.amazonaws.com/ that access entries do not accept: give the same role WITHOUT that path segment (arn:aws:iam::<account>:role/AWSReservedSSO_<permission-set>_<hash>), which is refused here if it is present."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:(role|user)/.+$", var.admin_principal_arn))
    error_message = "admin_principal_arn must be an IAM role or user ARN: arn:aws:iam::<12 digits>:role/<name>."
  }

  validation {
    condition     = !strcontains(var.admin_principal_arn, "aws-reserved/sso.amazonaws.com")
    error_message = "admin_principal_arn contains the aws-reserved/sso.amazonaws.com/ path, which EKS access entries do not accept. Use the same role without that path segment: arn:aws:iam::<account>:role/AWSReservedSSO_<permission-set>_<hash>."
  }
}

variable "node_volume_gib" {
  description = "Root volume of every node, GiB (gp3, encrypted). 20 is the EKS managed-node-group default: the node only holds the OS, kubelet and container images; Kafka data lives on EBS PVCs, not here."
  type        = number
  default     = 20

  validation {
    condition     = var.node_volume_gib >= 20 && var.node_volume_gib <= 100
    error_message = "node_volume_gib must be between 20 and 100."
  }
}

variable "ebs_csi_policy" {
  description = "Managed policy for the EBS CSI driver role. V2 (the one the EKS docs now use) only lets the driver touch volumes tagged ebs.csi.aws.com/cluster=true, i.e. its own, so it cannot touch another project's volumes in this shared account. Fall back to AmazonEBSCSIDriverPolicy only if PVC provisioning is refused with UnauthorizedOperation."
  type        = string
  default     = "AmazonEBSCSIDriverPolicyV2"

  validation {
    condition     = contains(["AmazonEBSCSIDriverPolicyV2", "AmazonEBSCSIDriverPolicy"], var.ebs_csi_policy)
    error_message = "ebs_csi_policy must be AmazonEBSCSIDriverPolicyV2 or AmazonEBSCSIDriverPolicy."
  }
}

variable "service_accounts" {
  description = "Kubernetes namespace and ServiceAccount of the three workloads (Flink, the replayer, the MLflow server) that get an AWS role through EKS Pod Identity. The Helm charts must create ServiceAccounts with exactly these names."
  type = object({
    flink    = object({ namespace = string, name = string })
    replayer = object({ namespace = string, name = string })
    mlflow   = object({ namespace = string, name = string })
  })
  default = {
    flink    = { namespace = "aml", name = "flink" }
    replayer = { namespace = "aml", name = "replayer" }
    mlflow   = { namespace = "aml", name = "mlflow" }
  }
}

variable "glue_databases" {
  description = "Glue Data Catalog databases the replayer may read (they belong to the glue root)."
  type        = list(string)
  default     = ["aml_hi_small", "aml_hi_large"]
}

variable "image_retention_count" {
  description = "ECR lifecycle: keep this many images per repository."
  type        = number
  default     = 10

  validation {
    condition     = var.image_retention_count >= 1 && var.image_retention_count <= 100
    error_message = "image_retention_count must be between 1 and 100."
  }
}
