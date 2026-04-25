variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

variable "project_name" {
  type    = string
  default = "etl-prototype"
}

variable "environment" {
  type    = string
  default = "demo"
}

variable "storage_modes" {
  type    = list(string)
  default = ["iceberg", "parquet_projection"]
}

variable "enable_batch_cron" {
  type    = bool
  default = false
}

variable "batch_cron_expression" {
  type    = string
  default = "cron(0/15 * * * ? *)"
}

variable "glue_version" {
  type    = string
  default = "5.0"
}

variable "window_minutes" {
  type    = number
  default = 5
}

variable "z_threshold" {
  type    = number
  default = 3.0
}

variable "timeframes" {
  type    = string
  default = "1m,5m"
}

variable "s3_bucket_name" {
  description = "Existing S3 bucket name to reuse. Leave empty to create '<project_name>-<environment>-bucket' and manage it via Terraform."
  type        = string
  default     = ""
}
