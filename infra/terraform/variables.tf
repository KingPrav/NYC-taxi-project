variable "name" {
  description = "Short owner tag, e.g. pe or as. Part of every resource name, so the two Learner Lab accounts never collide."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9-]{2,12}$", var.name))
    error_message = "Use 2-12 lowercase letters, digits or dashes."
  }
}

variable "region" {
  description = "Learner Lab supports us-east-1 and us-west-2."
  type        = string
  default     = "us-east-1"
}

variable "availability_zone" {
  description = "AZ for the EMR subnet. us-east-1e lacks m5 instances, so pin one that has them."
  type        = string
  default     = "us-east-1a"
}

# Learner Lab cannot create IAM roles; these already exist in every lab account.
variable "lab_role_name" {
  description = "Role used by Lambda, Step Functions and EventBridge."
  type        = string
  default     = "LabRole"
}

variable "emr_service_role" {
  type    = string
  default = "EMR_DefaultRole"
}

variable "emr_instance_profile" {
  type    = string
  default = "EMR_EC2_DefaultRole"
}

variable "emr_release" {
  description = "EMR 7.x: Spark 3.5 (matches the laptop) and Iceberg 1.6."
  type        = string
  default     = "emr-7.5.0"
}

variable "emr_instance_type" {
  description = "Default EMR instance type (m5.xlarge or m5.2xlarge; the Plan Lambda checks)."
  type        = string
  default     = "m5.xlarge"
}

variable "emr_core_count" {
  description = "Default core (worker) nodes; a run can override it. 2 keeps a run near $0.72/hour."
  type        = number
  default     = 2
}

variable "emr_idle_timeout_seconds" {
  description = "Budget guard: EMR shuts itself down after this long with no running step, even if Step Functions never gets to terminate it."
  type        = number
  default     = 1800
}

variable "enable_monthly_schedule" {
  description = "Run the auto (new months only) pipeline every month. Off by default so nothing spends credit unattended."
  type        = bool
  default     = false
}

variable "log_retention_days" {
  type    = number
  default = 14
}
