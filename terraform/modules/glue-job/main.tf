resource "aws_glue_job" "this" {
  name              = var.name
  role_arn          = var.role_arn
  glue_version      = var.glue_version
  worker_type       = var.worker_type
  number_of_workers = var.number_of_workers
  max_retries       = var.max_retries
  timeout           = var.timeout

  command {
    name            = var.job_type
    python_version  = "3"
    script_location = var.script_s3_uri
  }

  default_arguments = merge(
    {
      "--additional-python-modules" = var.wheel_s3_uri
      "--job-language"              = "python"
      # Observability add-ons (commented): enable when moving out of PoC scope.
      # "--enable-continuous-cloudwatch-log" = "true"
      # "--enable-metrics"                   = "true"
    },
    var.default_arguments,
  )

  tags = var.tags
}
