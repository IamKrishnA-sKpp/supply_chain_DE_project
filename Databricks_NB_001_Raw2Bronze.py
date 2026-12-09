raw_root = "/Volumes/supplychain/ingestion/landing/raw_data"
state_root = "/Volumes/supplychain/ingestion/state"
tables = ["po_mtl_onhand_quantities", "inv_mtl_material_transactions", "ar_ra_customer_trx_all", "wsh_delivery_details"]

def load_bronze_table(table_name):
    state_path = f"{state_root}/{table_name}"

    rows = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{state_path}/schema")
        .load(f"{raw_root}/{table_name}")
    )

    query = (
        rows.writeStream
        .format("delta")
        .outputMode("append")
        .option("mergeSchema", "true")
        .option("checkpointLocation", f"{state_path}/checkpoint")
        .trigger(availableNow=True)
        .toTable(f"healthcare.bronze.{table_name}")
    )

    query.awaitTermination()

for table_name in tables:
    load_bronze_table(table_name)
