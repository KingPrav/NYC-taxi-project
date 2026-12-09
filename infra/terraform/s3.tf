# One bucket, laid out by prefix:
#   raw/<service>/<tlc file>     ingested by the Lambda
#   warehouse/                   Iceberg data and metadata (Glue catalog)
#   models/ scored/ results/     Spark job outputs
#   code/                        crisp.zip, run_job.py, bootstrap.sh, configs/
#   logs/emr/                    EMR step logs
#
# The bucket itself is created with the AWS CLI, not aws_s3_bucket: Learner Lab's
# organization policy denies s3:GetBucketObjectLockConfiguration, which the AWS
# provider reads on every refresh of an aws_s3_bucket, so that resource cannot work
# there. Everything on the bucket (access block, encryption, lifecycle, objects) is
# still managed by Terraform below. `terraform destroy` empties and deletes it.
resource "terraform_data" "bucket" {
  input = local.bucket

  provisioner "local-exec" {
    command = "aws s3api head-bucket --bucket ${self.input} 2>/dev/null || aws s3api create-bucket --bucket ${self.input} --region ${var.region} ${var.region == "us-east-1" ? "" : "--create-bucket-configuration LocationConstraint=${var.region}"}"
  }

  provisioner "local-exec" {
    when    = destroy
    command = "aws s3 rb s3://${self.input} --force"
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = terraform_data.bucket.output
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = terraform_data.bucket.output
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = terraform_data.bucket.output
  rule {
    id     = "expire-logs"
    status = "Enabled"
    filter {
      prefix = "logs/"
    }
    expiration {
      days = var.log_retention_days
    }
  }
  rule {
    id     = "abort-failed-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# ---- code the EMR steps run (build dist/crisp.zip with scripts/package.sh first)

resource "aws_s3_object" "package" {
  bucket = terraform_data.bucket.output
  key    = "code/crisp.zip"
  source = "${local.repo_root}/dist/crisp.zip"
  etag   = filemd5("${local.repo_root}/dist/crisp.zip")
}

resource "aws_s3_object" "run_job" {
  bucket = terraform_data.bucket.output
  key    = "code/run_job.py"
  source = "${local.repo_root}/emr/run_job.py"
  etag   = filemd5("${local.repo_root}/emr/run_job.py")
}

resource "aws_s3_object" "bootstrap" {
  bucket = terraform_data.bucket.output
  key    = "code/bootstrap.sh"
  source = "${local.repo_root}/emr/bootstrap.sh"
  etag   = filemd5("${local.repo_root}/emr/bootstrap.sh")
}

resource "aws_s3_object" "config_main" {
  bucket = terraform_data.bucket.output
  key    = "code/configs/emr.yaml"
  content = templatefile("${local.repo_root}/configs/emr.yaml", {
    bucket        = local.bucket
    glue_database = local.glue_database
  })
  content_type = "text/yaml"
}

# Variants (emr_placebo.yaml, emr_smoke.yaml, ...) extend emr.yaml and need no
# template values; every configs/emr_*.yaml is uploaded next to it.
resource "aws_s3_object" "config_variant" {
  for_each     = fileset("${local.repo_root}/configs", "emr_*.yaml")
  bucket       = terraform_data.bucket.output
  key          = "code/configs/${each.value}"
  source       = "${local.repo_root}/configs/${each.value}"
  etag         = filemd5("${local.repo_root}/configs/${each.value}")
  content_type = "text/yaml"
}

moved {
  from = aws_s3_object.config_placebo
  to   = aws_s3_object.config_variant["emr_placebo.yaml"]
}
