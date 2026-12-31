variable "project_name" {
  description = "Lowercase hyphenated identifier for the Title IV compliance platform"
  type        = string
  default     = "title4-finaid-bi"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.project_name))
    error_message = "project_name must contain only lowercase letters, digits, and hyphens."
  }
}

variable "environment" {
  description = "Deployment environment tier (dev, qa, prod)"
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "qa", "prod"], var.environment)
    error_message = "environment must be one of: dev, qa, prod."
  }
}

variable "aws_region" {
  description = "Primary AWS region for S3, Glue, Redshift, Athena, and MSK resources"
  type        = string
  default     = "us-west-2"
}

variable "vpc_id" {
  description = "Private VPC ID hosting Amazon MSK brokers and Amazon Redshift Serverless workgroup"
  type        = string
  default     = "vpc-0123456789abcdef0"
}

variable "vpc_cidr_block" {
  description = "CIDR block of the private analytics VPC permitted to reach MSK and Redshift"
  type        = string
  default     = "10.20.0.0/16"
}

variable "private_subnet_ids" {
  description = "Three private subnets across distinct availability zones for MSK and Redshift"
  type        = list(string)
  default = [
    "subnet-01111111111111111",
    "subnet-02222222222222222",
    "subnet-03333333333333333"
  ]

  validation {
    condition     = length(var.private_subnet_ids) >= 3
    error_message = "Provide at least 3 private subnets across availability zones."
  }
}

variable "msk_kafka_version" {
  description = "Apache Kafka version deployed on Amazon MSK"
  type        = string
  default     = "3.7.x"
}

variable "msk_broker_instance_type" {
  description = "EC2 instance type for Amazon MSK broker nodes"
  type        = string
  default     = "kafka.m7g.large"
}

variable "msk_broker_count" {
  description = "Total Amazon MSK broker nodes (must be a multiple of 3 for 3-AZ clusters)"
  type        = number
  default     = 3

  validation {
    condition     = var.msk_broker_count >= 3 && var.msk_broker_count % 3 == 0
    error_message = "msk_broker_count must be at least 3 and divisible by 3."
  }
}

variable "msk_ebs_volume_gb" {
  description = "Per-broker EBS gp3 volume size in GiB"
  type        = number
  default     = 200
}

variable "glue_worker_count" {
  description = "Number of AWS Glue G.1X DPU workers for reconciliation ETL"
  type        = number
  default     = 4

  validation {
    condition     = var.glue_worker_count >= 2
    error_message = "glue_worker_count must be at least 2."
  }
}

variable "redshift_admin_username" {
  description = "Admin username for Amazon Redshift Serverless (password managed in AWS Secrets Manager)"
  type        = string
  default     = "compliance_admin"
}

variable "redshift_base_capacity_rpus" {
  description = "Base Redshift Processing Units (RPUs) for compliance warehouse workgroup"
  type        = number
  default     = 32

  validation {
    condition     = var.redshift_base_capacity_rpus >= 8 && var.redshift_base_capacity_rpus % 8 == 0
    error_message = "redshift_base_capacity_rpus must be >= 8 and a multiple of 8."
  }
}

variable "athena_scan_limit_bytes" {
  description = "Per-query Amazon Athena scan ceiling in bytes (default 10 GiB)"
  type        = number
  default     = 10737418240
}

variable "compliance_retention_days" {
  description = "Federal Title IV audit retention window in days for Bronze S3 archive objects"
  type        = number
  default     = 2555 # 7-year federal Title IV audit retention window
}

variable "extra_tags" {
  description = "Additional organizational cost-allocation tags"
  type        = map(string)
  default     = {}
}
