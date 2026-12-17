# AWS deployment of the same lakehouse:
#   S3 (landing/bronze/silver/gold) -> EMR Serverless runs the PySpark jobs
#   -> Glue Data Catalog + crawler over gold -> Athena for SQL / BI.

data "aws_caller_identity" "me" {}
data "aws_region" "current" {}

locals {
  name   = "cairo-transit-${var.env}"
  bucket = "${local.name}-lake-${data.aws_caller_identity.me.account_id}"

  # Glue ARNs for this project's gold database only (no account-wide "*").
  glue_prefix  = "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.me.account_id}"
  glue_db_name = replace("${local.name}_gold", "-", "_")
}

# ---------------- S3 data lake ----------------
resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = var.env == "dev"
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
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "landing-to-ia"
    status = "Enabled"
    filter { prefix = "landing/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }
  rule {
    id     = "expire-quarantine"
    status = "Enabled"
    filter { prefix = "quarantine/" }
    expiration { days = 90 }
  }
  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
}

# ---------------- Spark on EMR Serverless ----------------
resource "aws_emrserverless_application" "spark" {
  name          = "${local.name}-spark"
  release_label = "emr-7.5.0"
  type          = "spark"

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 10 # pay only while jobs run
  }
  maximum_capacity {
    cpu    = "16 vCPU"
    memory = "64 GB"
  }
}

data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_job" {
  name               = "${local.name}-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

data "aws_iam_policy_document" "emr_job" {
  statement {
    sid       = "LakeReadWrite"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid = "GlueCatalog"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable",
    "glue:UpdateTable", "glue:GetPartitions", "glue:BatchCreatePartition"]
    # Glue authorises table actions against the catalog, the database and the table ARNs together.
    resources = [
      "${local.glue_prefix}:catalog",
      "${local.glue_prefix}:database/${local.glue_db_name}",
      "${local.glue_prefix}:table/${local.glue_db_name}/*",
    ]
  }
}

resource "aws_iam_role_policy" "emr_job" {
  role   = aws_iam_role.emr_job.id
  policy = data.aws_iam_policy_document.emr_job.json
}

# ---------------- Glue catalog + crawler over gold ----------------
resource "aws_glue_catalog_database" "gold" {
  name = local.glue_db_name
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "crawler" {
  name               = "${local.name}-glue-crawler"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

resource "aws_iam_role_policy_attachment" "crawler_service" {
  role       = aws_iam_role.crawler.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "crawler_s3" {
  role = aws_iam_role.crawler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:ListBucket"]
      Resource = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/gold/*"]
    }]
  })
}

resource "aws_glue_crawler" "gold" {
  name          = "${local.name}-gold"
  role          = aws_iam_role.crawler.arn
  database_name = aws_glue_catalog_database.gold.name
  schedule      = "cron(0 3 * * ? *)" # 05:00 Cairo, after the Spark gold job

  dynamic "s3_target" {
    for_each = ["fact_bookings", "fact_trip_performance", "dim_routes", "dim_stops"]
    content { path = "s3://${aws_s3_bucket.lake.bucket}/gold/${s3_target.value}/" }
  }
  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }
}

# ---------------- Athena ----------------
resource "aws_athena_workgroup" "analytics" {
  name = "${local.name}-analytics"
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 10737418240 # 10 GB guardrail
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}
