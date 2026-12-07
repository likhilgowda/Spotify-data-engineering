output "raw_bucket_name" {
  description = "Name of the S3 bucket storing raw Spotify JSON payloads"
  value       = aws_s3_bucket.raw.bucket
}

output "raw_bucket_arn" {
  description = "ARN of the S3 bucket storing raw Spotify JSON payloads"
  value       = aws_s3_bucket.raw.arn
}

output "processed_bucket_name" {
  description = "Name of the S3 bucket storing transformed Parquet tables"
  value       = aws_s3_bucket.processed.bucket
}

output "processed_bucket_arn" {
  description = "ARN of the S3 bucket storing transformed Parquet tables"
  value       = aws_s3_bucket.processed.arn
}

output "athena_results_bucket_name" {
  description = "Name of the S3 bucket storing Athena query results"
  value       = aws_s3_bucket.athena_results.bucket
}

output "athena_results_bucket_arn" {
  description = "ARN of the S3 bucket storing Athena query results"
  value       = aws_s3_bucket.athena_results.arn
}

output "lambda_function_name" {
  description = "Name of the Spotify extraction Lambda function"
  value       = aws_lambda_function.spotify_extract.function_name
}

output "lambda_function_arn" {
  description = "ARN of the Spotify extraction Lambda function"
  value       = aws_lambda_function.spotify_extract.arn
}

output "lambda_role_arn" {
  description = "ARN of the least-privilege IAM role used by the Lambda extractor"
  value       = aws_iam_role.lambda_extract.arn
}

output "transform_lambda_function_name" {
  description = "Name of the daily S3-to-Parquet Lambda transformer function"
  value       = aws_lambda_function.spotify_transform.function_name
}

output "transform_lambda_function_arn" {
  description = "ARN of the daily S3-to-Parquet Lambda transformer function"
  value       = aws_lambda_function.spotify_transform.arn
}

output "eventbridge_rule_arn" {
  description = "ARN of the daily 1 AM UTC EventBridge schedule rule"
  value       = aws_cloudwatch_event_rule.daily_spotify_extract.arn
}

output "glue_database_name" {
  description = "Glue Data Catalog database name"
  value       = aws_glue_catalog_database.spotify_analytics.name
}

output "glue_database_arn" {
  description = "Glue Data Catalog database ARN"
  value       = aws_glue_catalog_database.spotify_analytics.arn
}

output "glue_job_name" {
  description = "Name of the Glue PySpark transformation job"
  value       = aws_glue_job.spotify_transform.name
}

output "glue_job_arn" {
  description = "ARN of the Glue PySpark transformation job"
  value       = aws_glue_job.spotify_transform.arn
}

output "glue_crawler_name" {
  description = "Name of the Glue Crawler for processed Parquet tables"
  value       = aws_glue_crawler.spotify_processed.name
}

output "glue_crawler_arn" {
  description = "ARN of the Glue Crawler for processed Parquet tables"
  value       = aws_glue_crawler.spotify_processed.arn
}

output "glue_role_arn" {
  description = "ARN of the least-privilege IAM role used by Glue job and crawler"
  value       = aws_iam_role.glue_etl.arn
}

output "athena_workgroup_name" {
  description = "Athena workgroup configured with S3 query output location"
  value       = aws_athena_workgroup.spotify_analytics.name
}
