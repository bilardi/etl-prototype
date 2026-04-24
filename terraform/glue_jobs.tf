# --- Build the wheel and upload to S3 ---

resource "null_resource" "glue_common_wheel" {
  triggers = {
    source_hash = sha256(join(",", [
      for f in fileset("${path.root}/../src/glue_common", "**/*.py") :
      filesha256("${path.root}/../src/glue_common/${f}")
    ]))
  }

  provisioner "local-exec" {
    working_dir = "${path.root}/.."
    command     = "make build-wheel"
  }
}

resource "aws_s3_object" "glue_common_wheel" {
  bucket = aws_s3_bucket.main.id
  key    = "artifacts/glue_common.whl"
  source = "${path.root}/../dist/glue_common.whl"
  etag   = null_resource.glue_common_wheel.triggers.source_hash

  depends_on = [null_resource.glue_common_wheel]
}

# --- Upload thin wrapper scripts ---

resource "aws_s3_object" "batch_script" {
  bucket = aws_s3_bucket.main.id
  key    = "scripts/batch_ohlc.py"
  source = "${path.root}/../src/glue_jobs/batch_ohlc.py"
  etag   = filemd5("${path.root}/../src/glue_jobs/batch_ohlc.py")
}

resource "aws_s3_object" "streaming_script" {
  bucket = aws_s3_bucket.main.id
  key    = "scripts/streaming_anomaly.py"
  source = "${path.root}/../src/glue_jobs/streaming_anomaly.py"
  etag   = filemd5("${path.root}/../src/glue_jobs/streaming_anomaly.py")
}

# --- Batch job ---

module "glue_batch" {
  source = "./modules/glue-job"

  name              = "${local.name_prefix}-glue-job-batch"
  role_arn          = aws_iam_role.glue.arn
  script_s3_uri     = "s3://${aws_s3_bucket.main.id}/${aws_s3_object.batch_script.key}"
  wheel_s3_uri      = "s3://${aws_s3_bucket.main.id}/${aws_s3_object.glue_common_wheel.key}"
  glue_version      = var.glue_version
  job_type          = "glueetl"
  timeout           = 30
  number_of_workers = 2

  default_arguments = {
    "--JOB_NAME"            = "${local.name_prefix}-glue-job-batch"
    "--LOAD_DATA_MODE"      = "parquet"
    "--SOURCE_DATABASE"     = aws_glue_catalog_database.per_mode["parquet_projection"].name
    "--SOURCE_TABLE"        = "raw"
    "--TARGET_DATABASES"    = join(",", [for k, v in aws_glue_catalog_database.per_mode : v.name])
    "--TARGET_TABLE_PREFIX" = "aggregated"
    "--TIMEFRAMES"          = var.timeframes
    "--BUCKET_NAME"         = aws_s3_bucket.main.id
  }

  tags = local.tags
}

# --- Streaming job ---

module "glue_streaming" {
  source = "./modules/glue-job"

  name              = "${local.name_prefix}-glue-stream-anomaly"
  role_arn          = aws_iam_role.glue.arn
  script_s3_uri     = "s3://${aws_s3_bucket.main.id}/${aws_s3_object.streaming_script.key}"
  wheel_s3_uri      = "s3://${aws_s3_bucket.main.id}/${aws_s3_object.glue_common_wheel.key}"
  glue_version      = var.glue_version
  job_type          = "gluestreaming"
  timeout           = 2880 # minutes; streaming runs indefinitely
  number_of_workers = 2

  default_arguments = {
    "--JOB_NAME"         = "${local.name_prefix}-glue-stream-anomaly"
    "--STREAM_NAME"      = aws_kinesis_stream.main.name
    "--TARGET_DATABASES" = join(",", [for k, v in aws_glue_catalog_database.per_mode : v.name])
    "--TARGET_TABLE"     = "anomalies"
    "--BUCKET_NAME"      = aws_s3_bucket.main.id
    "--WINDOW_MINUTES"   = tostring(var.window_minutes)
    "--Z_THRESHOLD"      = tostring(var.z_threshold)
  }

  tags = local.tags
}

# --- Optional batch cron trigger ---

resource "aws_glue_trigger" "batch_cron" {
  count    = var.enable_batch_cron ? 1 : 0
  name     = "${local.name_prefix}-batch-trigger"
  type     = "SCHEDULED"
  schedule = var.batch_cron_expression

  actions {
    job_name = module.glue_batch.job_name
  }

  tags = local.tags
}
