# Monthly run in "auto" mode: fetch months TLC has newly published, clean them,
# re-score and re-run the DiD. TLC posts data ~2 months late, so the 20th is safe.
# Disabled unless enable_monthly_schedule = true, so nothing runs unattended.
resource "aws_cloudwatch_event_rule" "monthly" {
  name                = "${local.prefix}-monthly"
  description         = "Monthly CRISP pipeline run (new TLC months only)"
  schedule_expression = "cron(0 14 20 * ? *)"
  state               = var.enable_monthly_schedule ? "ENABLED" : "DISABLED"
}

resource "aws_cloudwatch_event_target" "monthly" {
  rule     = aws_cloudwatch_event_rule.monthly.name
  arn      = aws_sfn_state_machine.pipeline.arn
  role_arn = local.lab_role_arn
  input    = jsonencode({ mode = "auto", lookback = 4 })
}
