locals {
  name_prefix            = "${var.project_name}-${var.environment}"
  name_prefix_underscore = replace(local.name_prefix, "-", "_")

  # When s3_bucket_name is empty, Terraform creates and manages the bucket;
  # when set, Terraform reuses the existing bucket and tf-destroy will not
  # touch it (state knows nothing about it).
  create_bucket  = var.s3_bucket_name == ""
  s3_bucket_name = var.s3_bucket_name != "" ? var.s3_bucket_name : "${local.name_prefix}-bucket"

  tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}
