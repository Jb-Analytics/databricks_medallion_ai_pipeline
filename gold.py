import dlt
from pyspark.sql.functions import sum, count, col, year, month, min, max, rank, when, countDistinct
from pyspark.sql.window import Window

# Gold Layer: Business-ready tables, one per business question
# All tables read from workspace.silver only
# Revenue formula: sum(l_extendedprice * (1 - l_discount))

@dlt.table(
    comment="One row per region per month. Revenue by region and month."
)
def gold_monthly_revenue_by_region():
    # Join chain: lineitem -> orders -> customer -> nation -> region
    return (
        dlt.read("workspace.silver.lineitem_clean").alias("l")
        .join(
            dlt.read("workspace.silver.orders_clean").alias("o"),
            col("l.l_orderkey") == col("o.o_orderkey")
        )
        .join(
            dlt.read("workspace.silver.customer_clean").alias("c"),
            col("o.o_custkey") == col("c.c_custkey")
        )
        .join(
            dlt.read("workspace.silver.nation_clean").alias("n"),
            col("c.c_nationkey") == col("n.n_nationkey")
        )
        .join(
            dlt.read("workspace.silver.region_clean").alias("r"),
            col("n.n_regionkey") == col("r.r_regionkey")
        )
        .select(
            col("r.r_name").alias("region_name"),
            year(col("o.o_orderdate")).alias("order_year"),
            month(col("o.o_orderdate")).alias("order_month"),
            col("l.l_extendedprice"),
            col("l.l_discount")
        )
        .groupBy("region_name", "order_year", "order_month")
        .agg(
            sum(col("l_extendedprice") * (1 - col("l_discount"))).alias("total_revenue")
        )
        .orderBy("region_name", "order_year", "order_month")
    )

@dlt.table(
    comment="One row per customer. Customer lifetime value metrics including total orders, revenue, average order value, first and last order date, and value segment."
)
def gold_customer_lifetime_value():
    # Join: customer -> orders -> lineitem
    return (
        dlt.read("workspace.silver.customer_clean").alias("c")
        .join(
            dlt.read("workspace.silver.orders_clean").alias("o"),
            col("c.c_custkey") == col("o.o_custkey")
        )
        .join(
            dlt.read("workspace.silver.lineitem_clean").alias("l"),
            col("o.o_orderkey") == col("l.l_orderkey")
        )
        .select(
            col("c.c_custkey"),
            col("c.c_name"),
            col("o.o_orderkey"),
            col("o.o_orderdate"),
            col("l.l_extendedprice"),
            col("l.l_discount")
        )
        .groupBy("c_custkey", "c_name")
        .agg(
            countDistinct(col("o_orderkey")).alias("total_orders"),
            sum(col("l_extendedprice") * (1 - col("l_discount"))).alias("total_revenue"),
            min(col("o_orderdate")).alias("first_order_date"),
            max(col("o_orderdate")).alias("last_order_date")
        )
        .withColumn(
            "avg_order_value",
            col("total_revenue") / col("total_orders")
        )
        .withColumn(
            "value_segment",
            when(col("total_revenue") >= 100000, "High")
            .when(col("total_revenue") >= 50000, "Medium")
            .otherwise("Low")
        )
        .select(
            "c_custkey",
            "c_name",
            "total_orders",
            "total_revenue",
            "avg_order_value",
            "first_order_date",
            "last_order_date",
            "value_segment"
        )
        .orderBy(col("total_revenue").desc())
    )

@dlt.table(
    comment="One row per product. Product performance metrics with revenue ranking."
)
def gold_top_products():
    # Join: part -> lineitem
    product_metrics = (
        dlt.read("workspace.silver.part_clean").alias("p")
        .join(
            dlt.read("workspace.silver.lineitem_clean").alias("l"),
            col("p.p_partkey") == col("l.l_partkey")
        )
        .select(
            col("p.p_partkey"),
            col("p.p_name"),
            col("l.l_orderkey"),
            col("l.l_quantity"),
            col("l.l_extendedprice"),
            col("l.l_discount")
        )
        .groupBy("p_partkey", "p_name")
        .agg(
            sum(col("l_extendedprice") * (1 - col("l_discount"))).alias("total_revenue"),
            sum(col("l_quantity")).alias("total_quantity"),
            countDistinct(col("l_orderkey")).alias("order_count")
        )
    )
    
    # Add revenue rank
    window_spec = Window.orderBy(col("total_revenue").desc())
    
    return (
        product_metrics
        .withColumn("revenue_rank", rank().over(window_spec))
        .select(
            "p_partkey",
            "p_name",
            "total_revenue",
            "total_quantity",
            "order_count",
            "revenue_rank"
        )
        .orderBy("revenue_rank")
    )
