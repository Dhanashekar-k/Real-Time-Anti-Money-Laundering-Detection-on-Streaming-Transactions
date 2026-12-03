# The contract with ops/cloud_scale.py and the make targets. No secrets: nothing here is a credential.

output "cluster_name" {
  value = aws_eks_cluster.this.name
}

output "region" {
  value = var.region
}

output "node_profile" {
  value = var.node_profile
}

output "node_vcpus" {
  description = "vCPUs the profile runs (what counts against the On-Demand quota)."
  value       = local.node_vcpus
}

output "bucket" {
  description = "The scale bucket: checkpoints/ and models/."
  value       = aws_s3_bucket.scale.id
}

output "glue_bucket" {
  description = "Name of the Glue stage's bucket (owned by infra/terraform/glue, computed here, not checked to exist)."
  value       = local.glue_bucket
}

output "ecr_repositories" {
  description = "Short name -> repository URL."
  value       = { for k, r in aws_ecr_repository.image : k => r.repository_url }
}

output "pod_identity_service_accounts" {
  description = "Workload -> namespace, ServiceAccount and role that Pod Identity maps it to."
  value = {
    for k, a in aws_eks_pod_identity_association.workload : k => {
      namespace       = a.namespace
      service_account = a.service_account
      role_arn        = a.role_arn
    }
  }
}

output "vpc_id" {
  value = aws_vpc.this.id
}
