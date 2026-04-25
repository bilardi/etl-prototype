resource "aws_s3_bucket" "main" {
  count         = local.create_bucket ? 1 : 0
  bucket        = local.s3_bucket_name
  force_destroy = true
  tags          = local.tags
}

resource "aws_s3_bucket_versioning" "main" {
  count  = local.create_bucket ? 1 : 0
  bucket = local.s3_bucket_name
  versioning_configuration {
    status = "Enabled"
  }
  depends_on = [aws_s3_bucket.main]
}

resource "aws_s3_bucket_public_access_block" "main" {
  count                   = local.create_bucket ? 1 : 0
  bucket                  = local.s3_bucket_name
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
  depends_on              = [aws_s3_bucket.main]
}

# Single source of truth for the bucket attributes (id, arn, region, ...),
# used by every other module/resource. Resolves the bucket whether it has
# just been created (count > 0) or already exists (var.s3_bucket_name set).
data "aws_s3_bucket" "main" {
  bucket     = local.s3_bucket_name
  depends_on = [aws_s3_bucket.main]
}
