variable "project_name" {
  description = "Project prefix used to name AWS resources"
  type        = string
  default     = "spotify-etl"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.project_name))
    error_message = "project_name must contain only lowercase letters, numbers, and hyphens."
  }
}

variable "environment" {
  description = "Deployment environment name (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region where all pipeline resources are provisioned"
  type        = string
  default     = "us-east-1"
}

variable "spotify_client_id" {
  description = "Spotify Web API Client ID from Spotify Developer Dashboard"
  type        = string
  sensitive   = true
}

variable "spotify_client_secret" {
  description = "Spotify Web API Client Secret from Spotify Developer Dashboard"
  type        = string
  sensitive   = true
}

variable "spotify_playlist_id" {
  description = "Spotify playlist ID to extract (default: Top 50 - Global)"
  type        = string
  default     = "37i9dQZEVXbMDoHDwVN2tF"
}

variable "lambda_schedule_expression" {
  description = "EventBridge schedule expression for daily extraction at 1 AM UTC"
  type        = string
  default     = "cron(0 1 * * ? *)"
}

variable "crawler_schedule_expression" {
  description = "Glue Crawler schedule expression (daily at 2 AM UTC)"
  type        = string
  default     = "cron(0 2 * * ? *)"
}

variable "raw_glacier_transition_days" {
  description = "Number of days after which raw JSON objects transition to S3 Glacier"
  type        = number
  default     = 90

  validation {
    condition     = var.raw_glacier_transition_days >= 1
    error_message = "raw_glacier_transition_days must be at least 1."
  }
}

variable "lambda_source_dir" {
  description = "Path to packaged Lambda source directory containing spotify_extract.py and dependencies"
  type        = string
  default     = "../src/lambda"
}

variable "aws_sdk_pandas_layer_arn" {
  description = "AWS managed AWSSDKPandas Python 3.11 Lambda layer ARN for Parquet transformation"
  type        = string
  default     = "arn:aws:lambda:us-east-1:336392948345:layer:AWSSDKPandas-Python311:35"
}
