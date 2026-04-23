output "bucket_name" {
  value = aws_s3_bucket.main.id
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
