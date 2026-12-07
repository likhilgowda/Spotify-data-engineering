data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

locals {
  name_prefix = "${var.project_name}-${var.environment}"
  account_id  = data.aws_caller_identity.current.account_id
  region      = data.aws_region.current.name

  raw_bucket_name            = "${local.name_prefix}-raw-${local.account_id}"
  processed_bucket_name      = "${local.name_prefix}-processed-${local.account_id}"
  athena_results_bucket_name = "${local.name_prefix}-athena-results-${local.account_id}"

  lambda_function_name           = "${local.name_prefix}-extract"
  transform_lambda_function_name = "${local.name_prefix}-transform-lambda"
  glue_job_name                  = "${local.name_prefix}-transform"
  glue_crawler_name              = "${local.name_prefix}-processed-crawler"
  glue_database_name             = "spotify_analytics"
}

# =============================================================================
# S3 Buckets (Raw, Processed, Athena Query Results)
# =============================================================================

resource "aws_s3_bucket" "raw" {
  bucket = local.raw_bucket_name
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket = aws_s3_bucket.raw.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw_to_glacier" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "transition-raw-json-to-glacier"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    transition {
      days          = var.raw_glacier_transition_days
      storage_class = "GLACIER"
    }
  }
}

resource "aws_s3_bucket" "processed" {
  bucket = local.processed_bucket_name
}

resource "aws_s3_bucket_public_access_block" "processed" {
  bucket = aws_s3_bucket.processed.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "processed" {
  bucket = aws_s3_bucket.processed.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket" "athena_results" {
  bucket = local.athena_results_bucket_name
}

resource "aws_s3_bucket_public_access_block" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "athena_results_cleanup" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    id     = "expire-old-athena-results"
    status = "Enabled"

    filter {
      prefix = "results/"
    }

    expiration {
      days = 30
    }
  }
}

# =============================================================================
# IAM Role for Lambda Ingestion (Least Privilege)
# =============================================================================

data "aws_iam_policy_document" "lambda_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "lambda_extract" {
  name               = "${local.name_prefix}-lambda-extract-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

data "aws_iam_policy_document" "lambda_extract_policy" {
  statement {
    sid    = "WriteRawJsonToS3"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:AbortMultipartUpload",
    ]
    resources = ["${aws_s3_bucket.raw.arn}/raw/*"]
  }

  statement {
    sid    = "ListRawBucketPrefix"
    effect = "Allow"
    actions = [
      "s3:ListBucket",
    ]
    resources = [aws_s3_bucket.raw.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["raw/*"]
    }
  }

  statement {
    sid    = "WriteLambdaLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = [
      "${aws_cloudwatch_log_group.lambda_extract.arn}:*",
    ]
  }
}

resource "aws_iam_role_policy" "lambda_extract_inline" {
  name   = "${local.name_prefix}-lambda-extract-policy"
  role   = aws_iam_role.lambda_extract.id
  policy = data.aws_iam_policy_document.lambda_extract_policy.json
}

# =============================================================================
# Lambda Function & EventBridge Daily Trigger (1 AM UTC)
# =============================================================================

resource "aws_cloudwatch_log_group" "lambda_extract" {
  name              = "/aws/lambda/${local.lambda_function_name}"
  retention_in_days = 30
}

data "archive_file" "lambda_zip" {
  type        = "zip"
  source_dir  = var.lambda_source_dir
  output_path = "${path.module}/builds/spotify_extract.zip"
}

resource "aws_lambda_function" "spotify_extract" {
  function_name    = local.lambda_function_name
  description      = "Extracts Spotify Top 50 Global tracks, artists, and audio features to raw S3"
  role             = aws_iam_role.lambda_extract.arn
  runtime          = "python3.11"
  handler          = "spotify_extract.lambda_handler"
  filename         = data.archive_file.lambda_zip.output_path
  source_code_hash = data.archive_file.lambda_zip.output_base64sha256
  timeout          = 120
  memory_size      = 256

  environment {
    variables = {
      SPOTIFY_CLIENT_ID     = var.spotify_client_id
      SPOTIFY_CLIENT_SECRET = var.spotify_client_secret
      SPOTIFY_PLAYLIST_ID   = var.spotify_playlist_id
      RAW_S3_BUCKET         = aws_s3_bucket.raw.bucket
      RAW_S3_PREFIX         = "raw"
      LOG_LEVEL             = "INFO"
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda_extract,
    aws_iam_role_policy.lambda_extract_inline,
  ]
}

resource "aws_cloudwatch_event_rule" "daily_spotify_extract" {
  name                = "${local.name_prefix}-daily-1am"
  description         = "Trigger Spotify extraction Lambda daily at 1:00 AM UTC"
  schedule_expression = var.lambda_schedule_expression
}

resource "aws_cloudwatch_event_target" "lambda_target" {
  rule      = aws_cloudwatch_event_rule.daily_spotify_extract.name
  target_id = "SpotifyExtractLambda"
  arn       = aws_lambda_function.spotify_extract.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.spotify_extract.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.daily_spotify_extract.arn
}

# =============================================================================
# Lambda Transformer (Pandas/PyArrow S3 -> Parquet + Athena Partition Repair)
# =============================================================================

resource "aws_iam_role" "lambda_transform" {
  name               = "${local.name_prefix}-lambda-transform-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

resource "aws_cloudwatch_log_group" "lambda_transform" {
  name              = "/aws/lambda/${local.transform_lambda_function_name}"
  retention_in_days = 30
}

data "aws_iam_policy_document" "lambda_transform_policy" {
  statement {
    sid    = "ReadRawJsonFromS3"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.raw.arn,
      "${aws_s3_bucket.raw.arn}/raw/*",
    ]
  }

  statement {
    sid    = "ManageProcessedParquetInS3"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.processed.arn,
      "${aws_s3_bucket.processed.arn}/processed/*",
    ]
  }

  statement {
    sid    = "AthenaResultsBucketAccess"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:PutObject",
    ]
    resources = [
      aws_s3_bucket.athena_results.arn,
      "${aws_s3_bucket.athena_results.arn}/*",
    ]
  }

  statement {
    sid    = "RepairAthenaPartitions"
    effect = "Allow"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetPartitions",
      "glue:CreatePartition",
      "glue:BatchCreatePartition",
    ]
    resources = [
      "arn:aws:athena:${local.region}:${local.account_id}:workgroup/${aws_athena_workgroup.spotify_analytics.name}",
      "arn:aws:glue:${local.region}:${local.account_id}:catalog",
      aws_glue_catalog_database.spotify_analytics.arn,
      "arn:aws:glue:${local.region}:${local.account_id}:table/${local.glue_database_name}/*",
    ]
  }

  statement {
    sid    = "WriteTransformLambdaLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = [
      "${aws_cloudwatch_log_group.lambda_transform.arn}:*",
    ]
  }
}

resource "aws_iam_role_policy" "lambda_transform_inline" {
  name   = "${local.name_prefix}-lambda-transform-policy"
  role   = aws_iam_role.lambda_transform.id
  policy = data.aws_iam_policy_document.lambda_transform_policy.json
}

data "archive_file" "transform_lambda_zip" {
  type        = "zip"
  source_file = "${path.module}/../src/lambda/transform_lambda.py"
  output_path = "${path.module}/builds/transform_lambda.zip"
}

resource "aws_lambda_function" "spotify_transform" {
  function_name    = local.transform_lambda_function_name
  description      = "Transforms raw Spotify JSON in S3 into star-schema Parquet and repairs Athena partitions"
  role             = aws_iam_role.lambda_transform.arn
  runtime          = "python3.11"
  handler          = "transform_lambda.lambda_handler"
  filename         = data.archive_file.transform_lambda_zip.output_path
  source_code_hash = data.archive_file.transform_lambda_zip.output_base64sha256
  layers           = [var.aws_sdk_pandas_layer_arn]
  timeout          = 180
  memory_size      = 512

  environment {
    variables = {
      RAW_S3_BUCKET       = aws_s3_bucket.raw.bucket
      RAW_S3_PREFIX       = "raw"
      PROCESSED_S3_BUCKET = aws_s3_bucket.processed.bucket
      PROCESSED_S3_PREFIX = "processed"
      ATHENA_DATABASE     = aws_glue_catalog_database.spotify_analytics.name
      ATHENA_WORKGROUP    = aws_athena_workgroup.spotify_analytics.name
      LOG_LEVEL           = "INFO"
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda_transform,
    aws_iam_role_policy.lambda_transform_inline,
  ]
}

resource "aws_lambda_permission" "allow_s3_raw_trigger" {
  statement_id   = "AllowExecutionFromS3RawBucket"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.spotify_transform.function_name
  principal      = "s3.amazonaws.com"
  source_arn     = aws_s3_bucket.raw.arn
  source_account = local.account_id
}

resource "aws_s3_bucket_notification" "raw_to_transform_lambda" {
  bucket = aws_s3_bucket.raw.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.spotify_transform.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "raw/"
    filter_suffix       = "audio_features_raw.json"
  }

  depends_on = [aws_lambda_permission.allow_s3_raw_trigger]
}

resource "aws_cloudwatch_event_rule" "daily_spotify_transform" {
  name                = "${local.name_prefix}-daily-transform-0115"
  description         = "Backup daily trigger for Lambda Parquet transformer at 01:15 UTC"
  schedule_expression = "cron(15 1 * * ? *)"
}

resource "aws_cloudwatch_event_target" "transform_lambda_target" {
  rule      = aws_cloudwatch_event_rule.daily_spotify_transform.name
  target_id = "SpotifyTransformLambda"
  arn       = aws_lambda_function.spotify_transform.arn
}

resource "aws_lambda_permission" "allow_eventbridge_transform" {
  statement_id  = "AllowTransformExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.spotify_transform.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.daily_spotify_transform.arn
}

# =============================================================================
# IAM Role for AWS Glue Job & Crawler (Least Privilege)
# =============================================================================

data "aws_iam_policy_document" "glue_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "glue_etl" {
  name               = "${local.name_prefix}-glue-etl-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume_role.json
}

resource "aws_iam_role_policy_attachment" "glue_service_role" {
  role       = aws_iam_role.glue_etl.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_s3_access" {
  statement {
    sid    = "ReadRawBucketAndScripts"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.raw.arn,
      "${aws_s3_bucket.raw.arn}/*",
    ]
  }

  statement {
    sid    = "ReadWriteProcessedBucket"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.processed.arn,
      "${aws_s3_bucket.processed.arn}/*",
    ]
  }

  statement {
    sid    = "GlueCatalogSpotifyDatabase"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:CreatePartition",
      "glue:UpdatePartition",
      "glue:BatchCreatePartition",
      "glue:BatchDeletePartition",
    ]
    resources = [
      "arn:aws:glue:${local.region}:${local.account_id}:catalog",
      aws_glue_catalog_database.spotify_analytics.arn,
      "arn:aws:glue:${local.region}:${local.account_id}:table/${local.glue_database_name}/*",
    ]
  }
}

resource "aws_iam_role_policy" "glue_s3_access" {
  name   = "${local.name_prefix}-glue-s3-catalog-policy"
  role   = aws_iam_role.glue_etl.id
  policy = data.aws_iam_policy_document.glue_s3_access.json
}

# =============================================================================
# AWS Glue Catalog Database, Script Upload, ETL Job & Crawler
# =============================================================================

resource "aws_glue_catalog_database" "spotify_analytics" {
  name        = local.glue_database_name
  description = "Spotify Top 50 Global star schema analytics database"
}

resource "aws_s3_object" "glue_transform_script" {
  bucket = aws_s3_bucket.raw.id
  key    = "scripts/transform_spotify.py"
  source = "${path.module}/../src/glue/transform_spotify.py"
  etag   = filemd5("${path.module}/../src/glue/transform_spotify.py")
}

resource "aws_glue_job" "spotify_transform" {
  name              = local.glue_job_name
  description       = "PySpark ETL transforming raw Spotify JSON into Parquet star schema tables"
  role_arn          = aws_iam_role.glue_etl.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 30

  execution_property {
    max_concurrent_runs = 1
  }

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.raw.bucket}/${aws_s3_object.glue_transform_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--enable-spark-ui"                  = "false"
    "--TempDir"                          = "s3://${aws_s3_bucket.processed.bucket}/glue-temp/"
    "--RAW_S3_BUCKET"                    = aws_s3_bucket.raw.bucket
    "--PROCESSED_S3_BUCKET"              = aws_s3_bucket.processed.bucket
    "--DATABASE_NAME"                    = aws_glue_catalog_database.spotify_analytics.name
  }

  depends_on = [
    aws_s3_object.glue_transform_script,
    aws_iam_role_policy.glue_s3_access,
  ]
}

resource "aws_glue_crawler" "spotify_processed" {
  name          = local.glue_crawler_name
  description   = "Crawls Parquet star schema tables in processed S3 bucket into spotify_analytics"
  role          = aws_iam_role.glue_etl.arn
  database_name = aws_glue_catalog_database.spotify_analytics.name
  schedule      = var.crawler_schedule_expression

  s3_target {
    path = "s3://${aws_s3_bucket.processed.bucket}/processed/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
    CrawlerOutput = {
      Partitions = {
        AddOrUpdateBehavior = "InheritFromTable"
      }
    }
  })

  depends_on = [
    aws_iam_role_policy.glue_s3_access,
    aws_iam_role_policy_attachment.glue_service_role,
  ]
}

# =============================================================================
# Amazon Athena Workgroup
# =============================================================================

resource "aws_athena_workgroup" "spotify_analytics" {
  name        = "${local.name_prefix}-workgroup"
  description = "Athena workgroup for Spotify analytics queries"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
