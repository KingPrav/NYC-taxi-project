data "archive_file" "ingest" {
  type        = "zip"
  source_file = "${local.repo_root}/infra/lambda/ingest.py"
  output_path = "${path.module}/build/ingest.zip"
}

resource "aws_lambda_function" "ingest" {
  function_name    = "${local.prefix}-ingest"
  description      = "Plans pipeline runs and streams TLC trip files into S3"
  role             = local.lab_role_arn
  runtime          = "python3.12"
  handler          = "ingest.handler"
  filename         = data.archive_file.ingest.output_path
  source_code_hash = data.archive_file.ingest.output_base64sha256
  # A 0.5 GB file streams in about a minute inside AWS; 15 min is the Lambda maximum.
  timeout     = 900
  memory_size = 1024
  environment {
    variables = {
      BUCKET = terraform_data.bucket.output
      # Default EMR size; a run can override it with {"cluster": {...}}.
      EMR_CORE_COUNT    = tostring(var.emr_core_count)
      EMR_INSTANCE_TYPE = var.emr_instance_type
    }
  }
}

resource "aws_cloudwatch_log_group" "ingest" {
  name              = "/aws/lambda/${aws_lambda_function.ingest.function_name}"
  retention_in_days = var.log_retention_days
}
