locals {
  name_prefix            = "${var.project_name}-${var.environment}"
  name_prefix_underscore = replace(local.name_prefix, "-", "_")

  tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}
