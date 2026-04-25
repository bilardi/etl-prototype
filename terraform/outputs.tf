output "bucket_name" {
  value = data.aws_s3_bucket.main.id
}

output "kinesis_stream_name" {
  value = aws_kinesis_stream.main.name
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.main.arn
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}

output "firehose_role_arn" {
  value = aws_iam_role.firehose.arn
}

output "glue_databases" {
  value = { for k, v in aws_glue_catalog_database.per_mode : k => v.name }
}

output "target_databases" {
  value = join(",", [for k, v in aws_glue_catalog_database.per_mode : v.name])
}

output "glue_batch_job_name" {
  value = module.glue_batch.job_name
}

output "glue_stream_job_name" {
  value = module.glue_streaming.job_name
}

output "athena_output_bucket" {
  value = data.aws_s3_bucket.main.id
}
