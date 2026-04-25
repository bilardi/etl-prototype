# --- Build the wheel and upload to S3 ---

locals {
  glue_common_package_name   = "glue_common"
  glue_common_init_path      = "${path.root}/../src/${local.glue_common_package_name}/__init__.py"
  glue_common_init_content   = file(local.glue_common_init_path)
  glue_common_version        = regex("__version__\\s*=\\s*\"([^\"]+)\"", local.glue_common_init_content)[0]
  glue_common_wheel_filename = "${local.glue_common_package_name}-${local.glue_common_version}-py3-none-any.whl"

  # Iceberg catalog backed by Glue Data Catalog: extensions + catalog registration.
  # Glue concatenates "--conf k1=v1 --conf k2=v2 ..." when the value contains " --conf ".
  iceberg_spark_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.glue_catalog.warehouse=s3://${data.aws_s3_bucket.main.id}/iceberg/",
    "spark.sql.defaultCatalog=glue_catalog",
  ])
}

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
  bucket = data.aws_s3_bucket.main.id
  key    = "artifacts/wheels/${local.glue_common_wheel_filename}"
  source = "${path.root}/../dist/${local.glue_common_wheel_filename}"
  etag   = null_resource.glue_common_wheel.triggers.source_hash

  depends_on = [null_resource.glue_common_wheel]
}

# --- Upload thin wrapper scripts ---

resource "aws_s3_object" "batch_script" {
  bucket = data.aws_s3_bucket.main.id
  key    = "scripts/batch_ohlc.py"
  source = "${path.root}/../src/glue_jobs/batch_ohlc.py"
  etag   = filemd5("${path.root}/../src/glue_jobs/batch_ohlc.py")
}

resource "aws_s3_object" "streaming_script" {
  bucket = data.aws_s3_bucket.main.id
  key    = "scripts/streaming_anomaly.py"
  source = "${path.root}/../src/glue_jobs/streaming_anomaly.py"
  etag   = filemd5("${path.root}/../src/glue_jobs/streaming_anomaly.py")
}

# --- Batch job ---

module "glue_batch" {
  source = "./modules/glue-job"

  name              = "${local.name_prefix}-glue-job-batch"
  role_arn          = aws_iam_role.glue.arn
  script_s3_uri     = "s3://${data.aws_s3_bucket.main.id}/${aws_s3_object.batch_script.key}"
  wheel_s3_uri      = "s3://${data.aws_s3_bucket.main.id}/${aws_s3_object.glue_common_wheel.key}"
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
    "--BUCKET_NAME"         = data.aws_s3_bucket.main.id
    "--datalake-formats"    = "iceberg"
    "--conf"                = local.iceberg_spark_conf
  }

  tags = local.tags
}

# --- Streaming job ---

module "glue_streaming" {
  source = "./modules/glue-job"

  name              = "${local.name_prefix}-glue-stream-anomaly"
  role_arn          = aws_iam_role.glue.arn
  script_s3_uri     = "s3://${data.aws_s3_bucket.main.id}/${aws_s3_object.streaming_script.key}"
  wheel_s3_uri      = "s3://${data.aws_s3_bucket.main.id}/${aws_s3_object.glue_common_wheel.key}"
  glue_version      = var.glue_version
  job_type          = "gluestreaming"
  timeout           = 2880 # minutes; streaming runs indefinitely
  number_of_workers = 2

  default_arguments = {
    "--JOB_NAME"         = "${local.name_prefix}-glue-stream-anomaly"
    "--STREAM_NAME"      = aws_kinesis_stream.main.name
    "--TARGET_DATABASES" = join(",", [for k, v in aws_glue_catalog_database.per_mode : v.name])
    "--TARGET_TABLE"     = "anomalies"
    "--BUCKET_NAME"      = data.aws_s3_bucket.main.id
    "--WINDOW_MINUTES"   = tostring(var.window_minutes)
    "--Z_THRESHOLD"      = tostring(var.z_threshold)
    "--datalake-formats" = "iceberg"
    "--conf"             = local.iceberg_spark_conf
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
