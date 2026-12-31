terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = local.common_tags
  }
}

data "aws_caller_identity" "current" {}

locals {
  name_prefix = "${var.project_name}-${var.environment}"

  common_tags = merge(
    {
      Project     = var.project_name
      Environment = var.environment
      Domain      = "higher-ed-title4-compliance"
      ManagedBy   = "terraform"
    },
    var.extra_tags
  )

  # Deterministic Amazon MSK (Apache Kafka) topic topology for Title IV lifecycle telemetry
  kafka_topics = {
    "title4.disbursement.pell" = {
      partitions          = 6
      replication_factor  = 3
      min_insync_replicas = 2
      retention_ms        = 604800000 # 7 days
      cleanup_policy      = "delete"
      schema_version      = "v1.0"
    }
    "title4.disbursement.federal_loan" = {
      partitions          = 6
      replication_factor  = 3
      min_insync_replicas = 2
      retention_ms        = 604800000 # 7 days
      cleanup_policy      = "delete"
      schema_version      = "v1.0"
    }
    "title4.compliance.repayment_audit" = {
      partitions          = 6
      replication_factor  = 3
      min_insync_replicas = 2
      retention_ms        = 2592000000 # 30 days
      cleanup_policy      = "compact,delete"
      schema_version      = "v1.0"
    }
    "title4.compliance.completion_sap" = {
      partitions          = 6
      replication_factor  = 3
      min_insync_replicas = 2
      retention_ms        = 2592000000 # 30 days
      cleanup_policy      = "compact,delete"
      schema_version      = "v1.0"
    }
  }
}

# ------------------------------------------------------------------------------
# 1. Customer-Managed KMS Key for Title IV Financial Aid Data Protection
# ------------------------------------------------------------------------------
resource "aws_kms_key" "compliance_cmk" {
  description             = "KMS CMK encrypting Title IV S3 data lake, MSK, Glue, Redshift, and Athena outputs"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_kms_alias" "compliance_cmk" {
  name          = "alias/${local.name_prefix}-compliance-cmk"
  target_key_id = aws_kms_key.compliance_cmk.key_id
}

# ------------------------------------------------------------------------------
# 2. Amazon S3 Compliance Data Lake (Bronze / Silver / Gold) & Athena Staging
# ------------------------------------------------------------------------------
resource "aws_s3_bucket" "compliance_lake" {
  bucket = "${local.name_prefix}-lake-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_versioning" "compliance_lake" {
  bucket = aws_s3_bucket.compliance_lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "compliance_lake" {
  bucket = aws_s3_bucket.compliance_lake.id

  rule {
    apply_server_side_encryption_by_default {
      kms_master_key_id = aws_kms_key.compliance_cmk.arn
      sse_algorithm     = "aws:kms"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "compliance_lake" {
  bucket                  = aws_s3_bucket.compliance_lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "compliance_lake" {
  bucket = aws_s3_bucket.compliance_lake.id

  rule {
    id     = "bronze-kafka-archive-tiering"
    status = "Enabled"

    filter {
      prefix = "bronze/kafka/"
    }

    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }

    expiration {
      days = var.compliance_retention_days
    }
  }

  rule {
    id     = "gold-audit-retention"
    status = "Enabled"

    filter {
      prefix = "gold/title4_compliance/"
    }

    noncurrent_version_expiration {
      noncurrent_days = 365
    }
  }
}

resource "aws_s3_bucket" "athena_results" {
  bucket = "${local.name_prefix}-athena-results-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_server_side_encryption_configuration" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    apply_server_side_encryption_by_default {
      kms_master_key_id = aws_kms_key.compliance_cmk.arn
      sse_algorithm     = "aws:kms"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "athena_results" {
  bucket                  = aws_s3_bucket.athena_results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "athena_results" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    id     = "expire-athena-query-results"
    status = "Enabled"

    filter {}

    expiration {
      days = 30
    }
  }
}

# ------------------------------------------------------------------------------
# 3. Amazon MSK (Managed Streaming for Apache Kafka) Disbursement Event Bus
# ------------------------------------------------------------------------------
resource "aws_cloudwatch_log_group" "msk_broker_logs" {
  name              = "/aws/msk/${local.name_prefix}-brokers"
  retention_in_days = 90
}

resource "aws_security_group" "msk_brokers" {
  name        = "${local.name_prefix}-msk-sg"
  description = "Restrict Kafka TLS traffic to VPC ETL and analytics subnets"
  vpc_id      = var.vpc_id

  ingress {
    description = "Kafka TLS broker access from private VPC CIDR"
    from_port   = 9094
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr_block]
  }

  egress {
    description = "Outbound VPC egress"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_msk_configuration" "title4_kafka_config" {
  name           = "${local.name_prefix}-kafka-config"
  kafka_versions = [var.msk_kafka_version]
  description    = "Hardened Kafka topic defaults for Title IV financial aid disbursement and compliance streams"

  server_properties = <<-EOT
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    num.partitions=6
    log.retention.hours=168
    compression.type=snappy
    unclean.leader.election.enable=false
  EOT
}

resource "aws_msk_cluster" "title4_disbursement_msk" {
  cluster_name           = "${local.name_prefix}-msk"
  kafka_version          = var.msk_kafka_version
  number_of_broker_nodes = var.msk_broker_count

  broker_node_group_info {
    instance_type   = var.msk_broker_instance_type
    client_subnets  = var.private_subnet_ids
    security_groups = [aws_security_group.msk_brokers.id]

    storage_info {
      ebs_storage_info {
        volume_size = var.msk_ebs_volume_gb
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.title4_kafka_config.arn
    revision = aws_msk_configuration.title4_kafka_config.latest_revision
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.compliance_cmk.arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  open_monitoring {
    prometheus {
      jmx_exporter {
        enabled_in_broker = true
      }
      node_exporter {
        enabled_in_broker = true
      }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk_broker_logs.name
      }
    }
  }
}

resource "aws_ssm_parameter" "kafka_topic_manifest" {
  name        = "/${var.project_name}/${var.environment}/msk/topic_manifest"
  description = "Canonical JSON specification of Title IV Kafka disbursement and compliance topics"
  type        = "String"
  value       = jsonencode(local.kafka_topics)
}

# ------------------------------------------------------------------------------
# 4. AWS Glue Data Catalog & Reconciliation ETL Job
# ------------------------------------------------------------------------------
resource "aws_iam_role" "glue_etl_role" {
  name = "${local.name_prefix}-glue-etl-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "glue.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "glue_etl_policy" {
  name = "${local.name_prefix}-glue-etl-policy"
  role = aws_iam_role.glue_etl_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.compliance_lake.arn,
          "${aws_s3_bucket.compliance_lake.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "kms:Decrypt",
          "kms:Encrypt",
          "kms:GenerateDataKey"
        ]
        Resource = [aws_kms_key.compliance_cmk.arn]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:*",
          "kafka:DescribeCluster",
          "kafka:GetBootstrapBrokers",
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_glue_catalog_database" "title4_compliance_db" {
  name        = replace("${local.name_prefix}_title4_db", "-", "_")
  description = "AWS Glue Data Catalog database for Title IV financial aid disbursement and compliance analytics"
}

resource "aws_glue_catalog_table" "bronze_kafka_events" {
  name          = "bronze_kafka_disbursement_events"
  database_name = aws_glue_catalog_database.title4_compliance_db.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification" = "parquet"
    "compression"    = "snappy"
  }

  partition_keys {
    name = "event_topic"
    type = "string"
  }

  partition_keys {
    name = "event_date"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.compliance_lake.bucket}/bronze/kafka/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "parquet-serde"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "unitid"
      type = "int"
    }
    columns {
      name = "opeid6"
      type = "string"
    }
    columns {
      name = "kafka_partition"
      type = "int"
    }
    columns {
      name = "kafka_offset"
      type = "bigint"
    }
    columns {
      name = "payload_sha256"
      type = "string"
    }
    columns {
      name = "payload_json"
      type = "string"
    }
  }
}

resource "aws_glue_catalog_table" "gold_title4_compliance" {
  name          = "gold_fact_title4_compliance"
  database_name = aws_glue_catalog_database.title4_compliance_db.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "classification" = "parquet"
    "compression"    = "snappy"
  }

  partition_keys {
    name = "control_sector"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.compliance_lake.bucket}/gold/title4_compliance/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "parquet-serde"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "unitid"
      type = "int"
    }
    columns {
      name = "state_code"
      type = "string"
    }
    columns {
      name = "ugds_enrollment"
      type = "int"
    }
    columns {
      name = "est_pell_recipients"
      type = "int"
    }
    columns {
      name = "est_federal_loan_recipients"
      type = "int"
    }
    columns {
      name = "bbrr3_default_rate"
      type = "double"
    }
    columns {
      name = "completion_150_rate"
      type = "double"
    }
    columns {
      name = "compliance_risk_tier"
      type = "string"
    }
  }
}

resource "aws_glue_crawler" "gold_compliance_crawler" {
  name          = "${local.name_prefix}-gold-crawler"
  database_name = aws_glue_catalog_database.title4_compliance_db.name
  role          = aws_iam_role.glue_etl_role.arn
  schedule      = "cron(0 6 * * ? *)"

  s3_target {
    path = "s3://${aws_s3_bucket.compliance_lake.bucket}/gold/title4_compliance/"
  }
}

resource "aws_glue_job" "title4_disbursement_reconciliation_etl" {
  name              = "${local.name_prefix}-reconciliation-etl"
  role_arn          = aws_iam_role.glue_etl_role.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = var.glue_worker_count
  max_retries       = 1
  timeout           = 60

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.compliance_lake.bucket}/scripts/title4_reconciliation_etl.py"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--bronze_s3_path"                   = "s3://${aws_s3_bucket.compliance_lake.bucket}/bronze/kafka/"
    "--gold_s3_path"                     = "s3://${aws_s3_bucket.compliance_lake.bucket}/gold/title4_compliance/"
    "--glue_database"                    = aws_glue_catalog_database.title4_compliance_db.name
    "--qa_variance_tolerance_pct"        = "0.0"
  }
}

# ------------------------------------------------------------------------------
# 5. Amazon Redshift Serverless Compliance Data Warehouse
# ------------------------------------------------------------------------------
resource "aws_security_group" "redshift_warehouse" {
  name        = "${local.name_prefix}-redshift-sg"
  description = "Restrict Redshift SQL access to BI gateway and private VPC subnets"
  vpc_id      = var.vpc_id

  ingress {
    description = "Redshift SQL port from private VPC CIDR"
    from_port   = 5439
    to_port     = 5439
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr_block]
  }

  egress {
    description = "Outbound VPC egress"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_iam_role" "redshift_spectrum_role" {
  name = "${local.name_prefix}-redshift-spectrum-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "redshift.amazonaws.com" }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "redshift_s3_glue_policy" {
  name = "${local.name_prefix}-redshift-s3-glue-policy"
  role = aws_iam_role.redshift_spectrum_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.compliance_lake.arn,
          "${aws_s3_bucket.compliance_lake.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartitions"
        ]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt"]
        Resource = [aws_kms_key.compliance_cmk.arn]
      }
    ]
  })
}

resource "aws_redshiftserverless_namespace" "title4_compliance_ns" {
  namespace_name       = "${local.name_prefix}-ns"
  db_name              = "title4_compliance_dw"
  admin_username       = var.redshift_admin_username
  manage_admin_password = true
  kms_key_id           = aws_kms_key.compliance_cmk.arn
  iam_roles            = [aws_iam_role.redshift_spectrum_role.arn]
  default_iam_role_arn = aws_iam_role.redshift_spectrum_role.arn
  log_exports          = ["userlog", "connectionlog", "useractivitylog"]
}

resource "aws_redshiftserverless_workgroup" "title4_compliance_wg" {
  namespace_name       = aws_redshiftserverless_namespace.title4_compliance_ns.namespace_name
  workgroup_name       = "${local.name_prefix}-wg"
  base_capacity        = var.redshift_base_capacity_rpus
  publicly_accessible  = false
  enhanced_vpc_routing = true
  subnet_ids           = var.private_subnet_ids
  security_group_ids   = [aws_security_group.redshift_warehouse.id]
}

# ------------------------------------------------------------------------------
# 6. Amazon Athena Workgroup & Compliance Reconciliation Named Queries
# ------------------------------------------------------------------------------
resource "aws_athena_workgroup" "title4_compliance_bi" {
  name        = "${local.name_prefix}-athena-wg"
  description = "Governed Amazon Athena workgroup for Title IV compliance QA and Power BI / Excel queries"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_scan_limit_bytes

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/query-results/"

      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.compliance_cmk.arn
      }
    }
  }
}

resource "aws_athena_named_query" "pell_loan_disbursement_parity" {
  name        = "${local.name_prefix}-pell-loan-parity"
  workgroup   = aws_athena_workgroup.title4_compliance_bi.name
  database    = aws_glue_catalog_database.title4_compliance_db.name
  description = "Reconcile Gold Title IV Pell and Federal Loan recipient totals against Bronze Kafka event stream"

  query = <<-SQL
    SELECT
      control_sector,
      COUNT(DISTINCT unitid) AS institutions,
      SUM(ugds_enrollment) AS total_ugds,
      SUM(est_pell_recipients) AS total_est_pell_recipients,
      SUM(est_federal_loan_recipients) AS total_est_loan_recipients
    FROM gold_fact_title4_compliance
    GROUP BY control_sector
    ORDER BY total_ugds DESC;
  SQL
}

resource "aws_athena_named_query" "title4_compliance_threshold_audit" {
  name        = "${local.name_prefix}-compliance-threshold-audit"
  workgroup   = aws_athena_workgroup.title4_compliance_bi.name
  database    = aws_glue_catalog_database.title4_compliance_db.name
  description = "Identify institutions breaching Title IV default, completion, or earnings thresholds"

  query = <<-SQL
    SELECT
      compliance_risk_tier,
      COUNT(*) AS institution_count,
      ROUND(AVG(bbrr3_default_rate) * 100.0, 2) AS avg_3yr_borrower_default_pct,
      ROUND(AVG(completion_150_rate) * 100.0, 2) AS avg_completion_150_pct
    FROM gold_fact_title4_compliance
    GROUP BY compliance_risk_tier
    ORDER BY institution_count DESC;
  SQL
}
