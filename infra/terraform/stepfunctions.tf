# Pipeline state machine:
#
#   Plan (Lambda) -> Ingest (Map over files, Lambda, 6 at a time)
#     -> RunEmr? -> CreateCluster (.sync) -> RunSteps (Map, one EMR step at a time)
#     -> TerminateCluster -> Done
#   Any failure after the cluster exists -> TerminateAfterError -> Failed
#
# The Plan Lambda builds the list of EMR steps, so this definition stays generic.
# The cluster's own idle timeout is a second guard in case termination never runs.

locals {
  lambda_retry = [{
    ErrorEquals     = ["Lambda.ServiceException", "Lambda.AWSLambdaException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"]
    IntervalSeconds = 5
    MaxAttempts     = 3
    BackoffRate     = 2
  }]

  pipeline_definition = jsonencode({
    Comment = "CRISP: ingest TLC files, then clean / train / score / did on a transient EMR cluster"
    StartAt = "Plan"
    States = {
      Plan = {
        Type           = "Task"
        Resource       = "arn:aws:states:::lambda:invoke"
        Parameters     = { FunctionName = aws_lambda_function.ingest.arn, "Payload.$" = "$" }
        ResultSelector = { "items.$" = "$.Payload.items", "steps.$" = "$.Payload.steps", "run_emr.$" = "$.Payload.run_emr", "cluster.$" = "$.Payload.cluster" }
        ResultPath     = "$.plan"
        Retry          = local.lambda_retry
        Next           = "Ingest"
      }

      Ingest = {
        Type           = "Map"
        ItemsPath      = "$.plan.items"
        MaxConcurrency = 6
        ItemProcessor = {
          ProcessorConfig = { Mode = "INLINE" }
          StartAt         = "IngestFile"
          States = {
            IngestFile = {
              Type       = "Task"
              Resource   = "arn:aws:states:::lambda:invoke"
              Parameters = { FunctionName = aws_lambda_function.ingest.arn, "Payload.$" = "$" }
              OutputPath = "$.Payload"
              Retry = concat(local.lambda_retry, [{
                ErrorEquals     = ["States.TaskFailed"]
                IntervalSeconds = 30
                MaxAttempts     = 2
                BackoffRate     = 2
              }])
              End = true
            }
          }
        }
        ResultPath = "$.ingested"
        Next       = "RunEmr"
      }

      RunEmr = {
        Type    = "Choice"
        Choices = [{ Variable = "$.plan.run_emr", BooleanEquals = true, Next = "CreateCluster" }]
        Default = "Done"
      }

      CreateCluster = {
        Type     = "Task"
        Resource = "arn:aws:states:::elasticmapreduce:createCluster.sync"
        Parameters = {
          "Name.$"              = "States.Format('${local.prefix}-{}', $.plan.cluster.label)"
          ReleaseLabel          = var.emr_release
          Applications          = [{ Name = "Spark" }]
          ServiceRole           = var.emr_service_role
          JobFlowRole           = var.emr_instance_profile
          LogUri                = "s3://${local.bucket}/logs/emr/"
          VisibleToAllUsers     = true
          AutoTerminationPolicy = { IdleTimeout = var.emr_idle_timeout_seconds }
          BootstrapActions = [{
            Name                  = "python-deps"
            ScriptBootstrapAction = { Path = "s3://${local.bucket}/${aws_s3_object.bootstrap.key}" }
          }]
          Configurations = [
            { Classification = "iceberg-defaults", Properties = { "iceberg.enabled" = "true" } },
            { Classification = "spark", Properties = { maximizeResourceAllocation = "true" } },
          ]
          Instances = {
            KeepJobFlowAliveWhenNoSteps = true
            Ec2SubnetId                 = data.aws_subnets.emr.ids[0]
            InstanceGroups = [
              { Name = "primary", InstanceRole = "MASTER", "InstanceType.$" = "$.plan.cluster.instance_type", InstanceCount = 1 },
              { Name = "core", InstanceRole = "CORE", "InstanceType.$" = "$.plan.cluster.instance_type", "InstanceCount.$" = "$.plan.cluster.core_count" },
            ]
          }
          # crisp-run lets scripts/bench.py find each run's cluster for the cost report.
          Tags = [
            { Key = "project", Value = "crisp" },
            { Key = "owner", Value = var.name },
            { Key = "crisp-run", "Value.$" = "$.plan.cluster.label" },
          ]
        }
        ResultSelector = { "ClusterId.$" = "$.ClusterId" }
        ResultPath     = "$.cluster"
        Catch          = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "Failed" }]
        Next           = "RunSteps"
      }

      RunSteps = {
        Type           = "Map"
        ItemsPath      = "$.plan.steps"
        MaxConcurrency = 1 # in order: clean, train, score, did, then the placebo
        ItemSelector   = { "ClusterId.$" = "$.cluster.ClusterId", "step.$" = "$$.Map.Item.Value" }
        ItemProcessor = {
          ProcessorConfig = { Mode = "INLINE" }
          StartAt         = "SparkStep"
          States = {
            SparkStep = {
              Type     = "Task"
              Resource = "arn:aws:states:::elasticmapreduce:addStep.sync"
              Parameters = {
                "ClusterId.$" = "$.ClusterId"
                Step = {
                  "Name.$"        = "$.step.name"
                  ActionOnFailure = "CONTINUE"
                  HadoopJarStep   = { Jar = "command-runner.jar", "Args.$" = "$.step.args" }
                }
              }
              End = true
            }
          }
        }
        ResultPath = null
        Catch      = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "TerminateAfterError" }]
        Next       = "TerminateCluster"
      }

      TerminateCluster = {
        Type       = "Task"
        Resource   = "arn:aws:states:::elasticmapreduce:terminateCluster.sync"
        Parameters = { "ClusterId.$" = "$.cluster.ClusterId" }
        ResultPath = null
        Next       = "Done"
      }

      TerminateAfterError = {
        Type       = "Task"
        Resource   = "arn:aws:states:::elasticmapreduce:terminateCluster.sync"
        Parameters = { "ClusterId.$" = "$.cluster.ClusterId" }
        ResultPath = null
        Next       = "Failed"
      }

      Done   = { Type = "Succeed" }
      Failed = { Type = "Fail", Error = "PipelineFailed", Cause = "See the execution's error field and s3://${local.bucket}/logs/emr/" }
    }
  })
}

resource "aws_sfn_state_machine" "pipeline" {
  name       = "${local.prefix}-pipeline"
  role_arn   = local.lab_role_arn
  definition = local.pipeline_definition
}
