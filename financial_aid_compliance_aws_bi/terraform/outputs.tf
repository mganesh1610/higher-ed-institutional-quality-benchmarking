output "compliance_lake_bucket_name" {
  description = "Amazon S3 bucket storing Bronze Kafka events, Silver cleansed tables, and Gold Title IV compliance marts"
  value       = aws_s3_bucket.compliance_lake.bucket
}

output "compliance_lake_bucket_arn" {
  description = "ARN of the S3 compliance data lake bucket"
  value       = aws_s3_bucket.compliance_lake.arn
}

output "compliance_kms_key_arn" {
  description = "ARN of the KMS CMK protecting Title IV compliance data at rest"
  value       = aws_kms_key.compliance_cmk.arn
}

output "glue_catalog_database_name" {
  description = "AWS Glue Data Catalog database name"
  value       = aws_glue_catalog_database.title4_compliance_db.name
}

output "glue_reconciliation_job_name" {
  description = "AWS Glue 4.0 PySpark ETL job name for Title IV reconciliation"
  value       = aws_glue_job.title4_disbursement_reconciliation_etl.name
}

output "redshift_workgroup_endpoint" {
  description = "Amazon Redshift Serverless SQL endpoint address for Power BI and Excel connections"
  value       = aws_redshiftserverless_workgroup.title4_compliance_wg.endpoint[0].address
}

output "redshift_namespace_arn" {
  description = "ARN of the Amazon Redshift Serverless compliance warehouse namespace"
  value       = aws_redshiftserverless_namespace.title4_compliance_ns.arn
}

output "athena_workgroup_name" {
  description = "Governed Amazon Athena workgroup name"
  value       = aws_athena_workgroup.title4_compliance_bi.name
}

output "athena_results_bucket_name" {
  description = "S3 bucket storing KMS-encrypted Amazon Athena query outputs"
  value       = aws_s3_bucket.athena_results.bucket
}

output "msk_cluster_arn" {
  description = "ARN of the Amazon MSK cluster streaming Title IV disbursement and compliance events"
  value       = aws_msk_cluster.title4_disbursement_msk.arn
}

output "msk_bootstrap_brokers_tls" {
  description = "TLS bootstrap broker endpoints for Kafka producers and Glue streaming consumers"
  value       = aws_msk_cluster.title4_disbursement_msk.bootstrap_brokers_tls
}

output "kafka_topic_topology" {
  description = "Canonical Title IV Kafka topic partition and retention manifest"
  value       = local.kafka_topics
}
