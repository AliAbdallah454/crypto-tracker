# The lake. Same folder layout as data/ on the laptop (see src/crypto_tracker/storage.py):
#   trades/        bronze  every trade from the stream (trade-writer), compacted daily
#   candles/       bronze  official Binance candles (backfill)
#   elon_posts/    bronze  Elon Musk's posts (import)
#   candles_live/  silver  candles built from the stream (candle-writer), compacted daily
#   raw/           landing files uploaded as they are, e.g. the posts CSVs

resource "aws_s3_bucket" "lake" {
  bucket        = "${var.project}-lake-${local.account_id}-${var.region}"
  force_destroy = var.lake_force_destroy
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "abort-unfinished-uploads"
    status = "Enabled"
    filter {}
    # A writer killed mid-upload leaves invisible parts behind that are still billed.
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}
