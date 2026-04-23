resource "aws_kinesis_stream" "main" {
  name             = "${local.name_prefix}-kinesis"
  retention_period = 24

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }

  tags = local.tags
}
