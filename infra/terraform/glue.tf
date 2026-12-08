# Glue Data Catalog database for the Iceberg tables. The Spark clean job creates the
# `trips` table (partitioned by service / year / month) on its first run, so its
# schema stays defined in one place: src/crisp/schema.py.
resource "aws_glue_catalog_database" "crisp" {
  name         = local.glue_database
  description  = "CRISP cleaned TLC trips (Iceberg)"
  location_uri = "s3://${local.bucket}/warehouse/${local.glue_database}.db"
}
