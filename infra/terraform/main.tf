data "aws_caller_identity" "current" {}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "emr" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "availability-zone"
    values = [var.availability_zone]
  }
}

locals {
  account_id = data.aws_caller_identity.current.account_id
  prefix     = "crisp-${var.name}"
  # Bucket names are global: the account id keeps both teammates' buckets unique.
  bucket        = "${local.prefix}-${local.account_id}"
  lab_role_arn  = "arn:aws:iam::${local.account_id}:role/${var.lab_role_name}"
  glue_database = replace("${local.prefix}_db", "-", "_")
  repo_root     = "${path.module}/../.."
}
