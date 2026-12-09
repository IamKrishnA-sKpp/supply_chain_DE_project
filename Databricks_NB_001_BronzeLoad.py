raw_root = "/Volumes/healthcare/ingestion/landing/raw_data"
state_root = "/Volumes/healthcare/ingestion/state"
tables = ["patients", "encounters", "claims"]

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
