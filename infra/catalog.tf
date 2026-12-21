# The tables exist because they were deployed, not because a job created them.
# The load job calls GetTable and fails if one is missing, so a dropped table or a
# wrong --database surfaces as a red run in seconds instead of as a silent load
# into a table nobody reads.
#
# The column lists here repeat schemas.py on purpose, plus _corrupt_record and the
# load_date partition key. load_table.check_catalog compares the two on every run.
# The README's "Adding a table is two edits, and the fan-out follows" says why
# nothing generates one from the other.

locals {
  # Each table's name and its vendor columns, in header order. The catalog tables
  # and the table_locations output are built from this map, so a table is
  # declared here once.
  vendor_tables = {
    orders    = ["order_id", "customer_id", "order_date", "status", "total_amount"]
    customers = ["customer_id", "full_name", "email", "postal_code", "signup_date"]
    shipments = ["shipment_id", "order_id", "carrier", "shipped_at", "delivered_at"]
  }
}

resource "aws_glue_catalog_database" "raw" {
  name        = var.database_name
  description = "Vendor tables as delivered, one partition per load."
}

resource "aws_glue_catalog_table" "vendor" {
  for_each = local.vendor_tables

  name          = each.key
  database_name = aws_glue_catalog_database.raw.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL       = "TRUE"
    classification = "parquet"
  }

  partition_keys {
    name = "load_date"
    type = "string"
  }

  storage_descriptor {
    location      = "${local.lake_path}/${each.key}"
    input_format  = local.parquet_input_format
    output_format = local.parquet_output_format

    ser_de_info {
      serialization_library = local.parquet_serde
    }

    dynamic "columns" {
      for_each = each.value
      content {
        name = columns.value
        type = "string"
      }
    }
    columns {
      name    = "_corrupt_record"
      type    = "string"
      comment = "Raw text of a row that did not parse into the declared column count. Empty on a healthy load."
    }
  }
}

# State held under a per-table address moves to the matching for_each instance,
# so an apply keeps the tables and their partitions rather than replacing them.
moved {
  from = aws_glue_catalog_table.orders
  to   = aws_glue_catalog_table.vendor["orders"]
}

moved {
  from = aws_glue_catalog_table.customers
  to   = aws_glue_catalog_table.vendor["customers"]
}

moved {
  from = aws_glue_catalog_table.shipments
  to   = aws_glue_catalog_table.vendor["shipments"]
}
