output "bucket" {
  value = terraform_data.bucket.output
}

output "glue_database" {
  value = aws_glue_catalog_database.crisp.name
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.pipeline.arn
}

output "ingest_function" {
  value = aws_lambda_function.ingest.function_name
}

output "start_full_run" {
  description = "Backfill 2023-2025 and run every job plus the placebo."
  value       = "aws stepfunctions start-execution --state-machine-arn ${aws_sfn_state_machine.pipeline.arn} --input '{\"mode\":\"full\",\"months\":[\"2023-01..2025-12\"],\"placebo\":true}'"
}
