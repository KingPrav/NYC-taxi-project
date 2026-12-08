# One bucket, laid out by prefix:
#   raw/<service>/<tlc file>     ingested by the Lambda
#   warehouse/                   Iceberg data and metadata (Glue catalog)
#   models/ scored/ results/     Spark job outputs
#   code/                        crisp.zip, run_job.py, bootstrap.sh, configs/
#   logs/emr/                    EMR step logs
resource "aws_s3_bucket" "data" {
  bucket = local.bucket
  # `terraform destroy` at the end of the course empties the bucket too.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id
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
  bucket = aws_s3_bucket.data.id
  key    = "code/crisp.zip"
  source = "${local.repo_root}/dist/crisp.zip"
  etag   = filemd5("${local.repo_root}/dist/crisp.zip")
}

resource "aws_s3_object" "run_job" {
  bucket = aws_s3_bucket.data.id
  key    = "code/run_job.py"
  source = "${local.repo_root}/emr/run_job.py"
  etag   = filemd5("${local.repo_root}/emr/run_job.py")
}

resource "aws_s3_object" "bootstrap" {
  bucket = aws_s3_bucket.data.id
  key    = "code/bootstrap.sh"
  source = "${local.repo_root}/emr/bootstrap.sh"
  etag   = filemd5("${local.repo_root}/emr/bootstrap.sh")
}

resource "aws_s3_object" "config_main" {
  bucket = aws_s3_bucket.data.id
  key    = "code/configs/emr.yaml"
  content = templatefile("${local.repo_root}/configs/emr.yaml", {
    bucket        = local.bucket
    glue_database = local.glue_database
  })
  content_type = "text/yaml"
}

resource "aws_s3_object" "config_placebo" {
  bucket       = aws_s3_bucket.data.id
  key          = "code/configs/emr_placebo.yaml"
  source       = "${local.repo_root}/configs/emr_placebo.yaml"
  etag         = filemd5("${local.repo_root}/configs/emr_placebo.yaml")
  content_type = "text/yaml"
}
