# One repository per image (built for linux/amd64, tag = git SHA). Names match infra/docker/<name>/.
locals {
  ecr_repositories = toset(["replayer", "connector", "flink-features", "scorer", "alerts", "mlflow", "agent", "api", "drift", "ui"])
}

resource "aws_ecr_repository" "image" {
  for_each = local.ecr_repositories

  name = "stream-aml/${each.key}"

  # The tag is the git SHA, so a tag must never point at different bytes: IMMUTABLE makes a second
  # push of the same tag fail instead of silently replacing what a running pod pulled. A rebuild of
  # the same commit cannot be pushed again: the image step must skip tags that already exist.
  image_tag_mutability = "IMMUTABLE"

  # ttl=session: `terraform destroy` must not stop at "repository not empty".
  force_delete = true

  image_scanning_configuration {
    scan_on_push = false # no scanning cost or noise for a short-lived portfolio cluster
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_ecr_lifecycle_policy" "image" {
  for_each = aws_ecr_repository.image

  repository = each.value.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last ${var.image_retention_count} images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = var.image_retention_count
      }
      action = { type = "expire" }
    }]
  })
}
