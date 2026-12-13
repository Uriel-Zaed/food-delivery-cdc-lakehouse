# One Glue database per medallion layer, named exactly like the namespaces in the local Iceberg
# REST catalog, so Spark jobs and dbt models keep the same `bronze.orders` / `gold.fct_orders`
# names on AWS.
#
# Terraform creates the databases (the containers) and NOT the Iceberg tables in them:
# - Spark and dbt own table schemas. They evolve with code (ALTER TABLE, new columns from data
#   contracts) and Iceberg commits a new metadata file on every write.
# - Glue stores a pointer to the current metadata file (`metadata_location`). It changes on every
#   commit, so a Terraform-managed table would show drift on every plan, and an `apply` could
#   point the table back at an old snapshot.
# See ADR 0020.

resource "aws_glue_catalog_database" "layer" {
  for_each = local.layers

  name         = each.key
  description  = "${title(each.key)} layer of the food delivery lakehouse (Iceberg tables, written by Spark and dbt)."
  location_uri = "s3://${module.lake_bucket.id}/${local.warehouse_prefix}/${each.key}"
}
