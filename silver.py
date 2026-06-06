import dlt
from pyspark.sql.functions import trim, col

# Silver Layer: Clean, conformed copy of Bronze at detail grain
# Auto CDC for changing tables (customer, orders)
# Streaming with expectations for reference/detail tables

# ===== AUTO CDC TABLES (customer, orders) =====

@dlt.view(name="customer_source")
def customer_source():
    return (
        dlt.read_stream("workspace.bronze.customer_raw")
        .select(
            col("c_custkey"),
            trim(col("c_name")).alias("c_name"),
            trim(col("c_address")).alias("c_address"),
            col("c_nationkey"),
            trim(col("c_phone")).alias("c_phone"),
            col("c_acctbal"),
            trim(col("c_mktsegment")).alias("c_mktsegment"),
            trim(col("c_comment")).alias("c_comment"),
            col("_ingest_ts")
        )
    )

dlt.create_streaming_table(name="customer_clean")

dlt.apply_changes(
    target="customer_clean",
    source="customer_source",
    keys=["c_custkey"],
    sequence_by="_ingest_ts",
    stored_as_scd_type=1
)

@dlt.view(name="orders_source")
def orders_source():
    return (
        dlt.read_stream("workspace.bronze.orders_raw")
        .select(
            col("o_orderkey"),
            col("o_custkey"),
            trim(col("o_orderstatus")).alias("o_orderstatus"),
            col("o_totalprice"),
            col("o_orderdate"),
            trim(col("o_orderpriority")).alias("o_orderpriority"),
            trim(col("o_clerk")).alias("o_clerk"),
            col("o_shippriority"),
            trim(col("o_comment")).alias("o_comment"),
            col("_ingest_ts")
        )
    )

dlt.create_streaming_table(name="orders_clean")

dlt.apply_changes(
    target="orders_clean",
    source="orders_source",
    keys=["o_orderkey"],
    sequence_by="_ingest_ts",
    stored_as_scd_type=1
)

# ===== STREAMING TABLES WITH EXPECTATIONS =====

@dlt.table(name="lineitem_clean")
@dlt.expect_all_or_drop({
    "l_orderkey_not_null": "l_orderkey IS NOT NULL",
    "l_linenumber_not_null": "l_linenumber IS NOT NULL",
    "l_quantity_positive": "l_quantity > 0",
    "l_discount_valid": "l_discount BETWEEN 0 AND 1",
    "l_extendedprice_nonnegative": "l_extendedprice >= 0"
})
def lineitem_clean():
    return (
        dlt.read_stream("workspace.bronze.lineitem_raw")
        .select(
            col("l_orderkey"),
            col("l_partkey"),
            col("l_suppkey"),
            col("l_linenumber"),
            col("l_quantity"),
            col("l_extendedprice"),
            col("l_discount"),
            col("l_tax"),
            trim(col("l_returnflag")).alias("l_returnflag"),
            trim(col("l_linestatus")).alias("l_linestatus"),
            col("l_shipdate"),
            col("l_commitdate"),
            col("l_receiptdate"),
            trim(col("l_shipinstruct")).alias("l_shipinstruct"),
            trim(col("l_shipmode")).alias("l_shipmode"),
            trim(col("l_comment")).alias("l_comment")
        )
    )

@dlt.table(name="part_clean")
@dlt.expect_all_or_drop({
    "p_partkey_not_null": "p_partkey IS NOT NULL",
    "p_retailprice_nonnegative": "p_retailprice >= 0"
})
def part_clean():
    return (
        dlt.read_stream("workspace.bronze.part_raw")
        .select(
            col("p_partkey"),
            trim(col("p_name")).alias("p_name"),
            trim(col("p_mfgr")).alias("p_mfgr"),
            trim(col("p_brand")).alias("p_brand"),
            trim(col("p_type")).alias("p_type"),
            col("p_size"),
            trim(col("p_container")).alias("p_container"),
            col("p_retailprice"),
            trim(col("p_comment")).alias("p_comment")
        )
    )

@dlt.table(name="supplier_clean")
@dlt.expect_all_or_drop({
    "s_suppkey_not_null": "s_suppkey IS NOT NULL",
    "s_acctbal_nonnegative": "s_acctbal >= 0"
})
def supplier_clean():
    return (
        dlt.read_stream("workspace.bronze.supplier_raw")
        .select(
            col("s_suppkey"),
            trim(col("s_name")).alias("s_name"),
            trim(col("s_address")).alias("s_address"),
            col("s_nationkey"),
            trim(col("s_phone")).alias("s_phone"),
            col("s_acctbal"),
            trim(col("s_comment")).alias("s_comment")
        )
    )

@dlt.table(name="partsupp_clean")
@dlt.expect_all_or_drop({
    "ps_partkey_not_null": "ps_partkey IS NOT NULL",
    "ps_suppkey_not_null": "ps_suppkey IS NOT NULL",
    "ps_availqty_nonnegative": "ps_availqty >= 0",
    "ps_supplycost_nonnegative": "ps_supplycost >= 0"
})
def partsupp_clean():
    return (
        dlt.read_stream("workspace.bronze.partsupp_raw")
        .select(
            col("ps_partkey"),
            col("ps_suppkey"),
            col("ps_availqty"),
            col("ps_supplycost"),
            trim(col("ps_comment")).alias("ps_comment")
        )
    )

@dlt.table(name="nation_clean")
@dlt.expect_all_or_drop({
    "n_nationkey_not_null": "n_nationkey IS NOT NULL",
    "n_regionkey_not_null": "n_regionkey IS NOT NULL"
})
def nation_clean():
    return (
        dlt.read_stream("workspace.bronze.nation_raw")
        .select(
            col("n_nationkey"),
            trim(col("n_name")).alias("n_name"),
            col("n_regionkey"),
            trim(col("n_comment")).alias("n_comment")
        )
    )

@dlt.table(name="region_clean")
@dlt.expect_all_or_drop({
    "r_regionkey_not_null": "r_regionkey IS NOT NULL"
})
def region_clean():
    return (
        dlt.read_stream("workspace.bronze.region_raw")
        .select(
            col("r_regionkey"),
            trim(col("r_name")).alias("r_name"),
            trim(col("r_comment")).alias("r_comment")
        )
    )
