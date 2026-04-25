locals {
  raw_columns = [
    { name = "ticker_symbol", type = "string" },
    { name = "sector", type = "string" },
    { name = "price", type = "double" },
    { name = "change", type = "double" },
    # event_timestamp is string (ISO 8601) because Firehose JSON->Parquet conversion
    # rejects ISO 8601 with T/timezone for Hive timestamp. Cast to timestamp in Spark.
    { name = "event_timestamp", type = "string" },
  ]
  aggregated_columns = [
    { name = "ticker_symbol", type = "string" },
    { name = "sector", type = "string" },
    { name = "window_start", type = "timestamp" },
    { name = "window_end", type = "timestamp" },
    { name = "open", type = "double" },
    { name = "high", type = "double" },
    { name = "low", type = "double" },
    { name = "close", type = "double" },
    { name = "volume", type = "bigint" },
  ]
  anomaly_columns = [
    { name = "ticker_symbol", type = "string" },
    { name = "sector", type = "string" },
    { name = "price", type = "double" },
    { name = "event_timestamp", type = "timestamp" },
    { name = "rolling_mean", type = "double" },
    { name = "rolling_stdev", type = "double" },
    { name = "z_score", type = "double" },
    { name = "window_start", type = "timestamp" },
    { name = "window_end", type = "timestamp" },
  ]

  projection_partition_keys = [
    { name = "year", type = "int" },
    { name = "month", type = "string" },
    { name = "day", type = "string" },
    { name = "hour", type = "string" },
  ]

  projection_params = {
    "classification"                = "parquet"
    "projection.enabled"            = "true"
    "projection.year.type"          = "date"
    "projection.year.range"         = "2026,NOW"
    "projection.year.interval.unit" = "YEARS"
    "projection.year.format"        = "yyyy"
    "projection.month.type"         = "integer"
    "projection.month.digits"       = "2"
    "projection.month.range"        = "01,12"
    "projection.day.type"           = "integer"
    "projection.day.digits"         = "2"
    "projection.day.range"          = "01,31"
    "projection.hour.type"          = "integer"
    "projection.hour.digits"        = "2"
    "projection.hour.range"         = "00,23"
  }

  table_definitions = {
    raw           = local.raw_columns
    aggregated_1m = local.aggregated_columns
    aggregated_5m = local.aggregated_columns
    anomalies     = local.anomaly_columns
  }

  table_combinations = {
    for pair in setproduct(var.storage_modes, keys(local.table_definitions)) :
    "${pair[0]}__${pair[1]}" => {
      storage_mode = pair[0]
      table_name   = pair[1]
    }
  }
}

resource "aws_glue_catalog_database" "per_mode" {
  for_each    = toset(var.storage_modes)
  name        = "${local.name_prefix_underscore}_${each.key}"
  description = "etl-prototype ${each.key} database"
}

resource "aws_glue_catalog_table" "iceberg" {
  for_each      = { for k, v in local.table_combinations : k => v if v.storage_mode == "iceberg" }
  database_name = aws_glue_catalog_database.per_mode["iceberg"].name
  catalog_id    = data.aws_caller_identity.current.account_id
  name          = each.value.table_name

  open_table_format_input {
    iceberg_input {
      metadata_operation = "CREATE"
      version            = "2"
    }
  }

  table_type = "EXTERNAL_TABLE"

  parameters = {
    format            = "parquet"
    write_compression = "zstd"
  }

  storage_descriptor {
    location = "s3://${data.aws_s3_bucket.main.id}/iceberg/${each.value.table_name}/"

    dynamic "columns" {
      for_each = local.table_definitions[each.value.table_name]
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

resource "aws_glue_catalog_table" "parquet_projection" {
  for_each      = { for k, v in local.table_combinations : k => v if v.storage_mode == "parquet_projection" }
  database_name = aws_glue_catalog_database.per_mode["parquet_projection"].name
  catalog_id    = data.aws_caller_identity.current.account_id
  name          = each.value.table_name

  table_type = "EXTERNAL_TABLE"

  parameters = merge(local.projection_params, {
    "storage.location.template" = "s3://${data.aws_s3_bucket.main.id}/parquet_projection/${each.value.table_name}/year=$${year}/month=$${month}/day=$${day}/hour=$${hour}/"
  })

  dynamic "partition_keys" {
    for_each = local.projection_partition_keys
    content {
      name = partition_keys.value.name
      type = partition_keys.value.type
    }
  }

  storage_descriptor {
    location      = "s3://${data.aws_s3_bucket.main.id}/parquet_projection/${each.value.table_name}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters = {
        "serialization.format" = "1"
      }
    }

    dynamic "columns" {
      for_each = local.table_definitions[each.value.table_name]
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}
