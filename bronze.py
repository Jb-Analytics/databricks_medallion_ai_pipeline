import dlt
from pyspark.sql.functions import current_timestamp, lit

# Bronze Layer: Raw, append-only streaming tables from samples.tpch
# One table per source, all source columns preserved, plus audit columns

@dlt.table(name="customer_raw")
def customer_raw():
    return (
        spark.readStream
            .table("samples.tpch.customer")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.customer"))
    )

@dlt.table(name="orders_raw")
def orders_raw():
    return (
        spark.readStream
            .table("samples.tpch.orders")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.orders"))
    )

@dlt.table(name="lineitem_raw")
def lineitem_raw():
    return (
        spark.readStream
            .table("samples.tpch.lineitem")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.lineitem"))
    )

@dlt.table(name="part_raw")
def part_raw():
    return (
        spark.readStream
            .table("samples.tpch.part")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.part"))
    )

@dlt.table(name="supplier_raw")
def supplier_raw():
    return (
        spark.readStream
            .table("samples.tpch.supplier")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.supplier"))
    )

@dlt.table(name="partsupp_raw")
def partsupp_raw():
    return (
        spark.readStream
            .table("samples.tpch.partsupp")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.partsupp"))
    )

@dlt.table(name="nation_raw")
def nation_raw():
    return (
        spark.readStream
            .table("samples.tpch.nation")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.nation"))
    )

@dlt.table(name="region_raw")
def region_raw():
    return (
        spark.readStream
            .table("samples.tpch.region")
            .withColumn("_ingest_ts", current_timestamp())
            .withColumn("_source_table", lit("samples.tpch.region"))
    )
