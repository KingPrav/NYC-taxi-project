terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }
}

# Credentials come from the Learner Lab "AWS Details" panel (aws configure, or the
# AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN variables).
# Each teammate applies this in their own account with their own state file.
provider "aws" {
  region = var.region
  default_tags {
    tags = {
      project = "crisp"
      owner   = var.name
    }
  }
}
