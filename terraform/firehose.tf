resource "aws_cloudwatch_log_group" "firehose" {
  for_each          = toset(var.storage_modes)
  name              = "/aws/kinesisfirehose/${local.name_prefix}-firehose-${replace(each.key, "_", "-")}"
  retention_in_days = 7
  tags              = local.tags
}

resource "aws_cloudwatch_log_stream" "firehose" {
  for_each       = toset(var.storage_modes)
  name           = "delivery"
  log_group_name = aws_cloudwatch_log_group.firehose[each.key].name
}

# --- Iceberg Firehose ---
resource "aws_kinesis_firehose_delivery_stream" "iceberg" {
  count       = contains(var.storage_modes, "iceberg") ? 1 : 0
  name        = "${local.name_prefix}-firehose-iceberg"
  destination = "iceberg"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.main.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  iceberg_configuration {
    role_arn           = aws_iam_role.firehose.arn
    catalog_arn        = "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:catalog"
    buffering_size     = 1
    buffering_interval = 60

    destination_table_configuration {
      database_name = aws_glue_catalog_database.per_mode["iceberg"].name
      table_name    = "raw"
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose["iceberg"].name
      log_stream_name = aws_cloudwatch_log_stream.firehose["iceberg"].name
    }

    s3_configuration {
      role_arn   = aws_iam_role.firehose.arn
      bucket_arn = data.aws_s3_bucket.main.arn
      prefix     = "iceberg/_firehose_errors/"
    }
  }

  tags = local.tags

  depends_on = [aws_glue_catalog_table.iceberg]
}

# --- Parquet+projection Firehose ---
resource "aws_kinesis_firehose_delivery_stream" "parquet_projection" {
  count       = contains(var.storage_modes, "parquet_projection") ? 1 : 0
  name        = "${local.name_prefix}-firehose-parquet-projection"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.main.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose.arn
    bucket_arn          = data.aws_s3_bucket.main.arn
    prefix              = "parquet_projection/raw/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"
    error_output_prefix = "parquet_projection/_firehose_errors/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/!{firehose:error-output-type}/"
    # AWS constraint: buffering_size >= 64 MB when data_format_conversion is enabled.
    # Flush is driven by buffering_interval (60s) at PoC volumes.
    buffering_size     = 64
    buffering_interval = 60
    compression_format = "UNCOMPRESSED"

    data_format_conversion_configuration {
      enabled = true
      input_format_configuration {
        deserializer {
          open_x_json_ser_de {}
        }
      }
      output_format_configuration {
        serializer {
          parquet_ser_de {}
        }
      }
      schema_configuration {
        role_arn      = aws_iam_role.firehose.arn
        database_name = aws_glue_catalog_database.per_mode["parquet_projection"].name
        table_name    = "raw"
        region        = data.aws_region.current.name
      }
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose["parquet_projection"].name
      log_stream_name = aws_cloudwatch_log_stream.firehose["parquet_projection"].name
    }
  }

  tags = local.tags

  depends_on = [aws_glue_catalog_table.parquet_projection]
}
