# Databricks notebook source

from pyspark.sql.functions import (
    sum, countDistinct, col, current_timestamp
)

# ==================================================
# 1. LOAD SILVER DATA
# ==================================================

sales = spark.table("ecommerce_dw.silver_sales")
customers = spark.table("ecommerce_dw.silver_customers")


# ==================================================
# 2. GOLD AGGREGATIONS
# ==================================================

# Customer aggregation
gold_customer_sales = (
    sales.join(customers, on="customer_id", how="inner")
    .groupBy("customer_id", "customer_name", "city")
    .agg(
        sum("sales_amount").alias("total_sales"),
        countDistinct("order_id").alias("total_orders")
    )
)

# City aggregation
gold_city_sales = (
    sales.join(customers, on="customer_id", how="inner")
    .groupBy("city")
    .agg(
        sum("sales_amount").alias("total_sales"),
        countDistinct("sales_id").alias("total_sales_records")
    )
)

# Product aggregation
gold_product_sales = (
    sales.groupBy("product_id")
    .agg(
        sum("quantity").alias("total_quantity"),
        sum("sales_amount").alias("total_sales"),
        countDistinct("sales_id").alias("total_sales_records")
    )
)


# ==================================================
# 3. GOLD DATA QUALITY CHECKS
# ==================================================

quality_results = {}

# NULL checks
quality_results["customer_nulls"] = (
    gold_customer_sales.filter(col("customer_id").isNull()).count()
)

quality_results["city_nulls"] = (
    gold_city_sales.filter(col("city").isNull()).count()
)

quality_results["product_nulls"] = (
    gold_product_sales.filter(col("product_id").isNull()).count()
)


# Duplicate key checks
quality_results["customer_duplicates"] = (
    gold_customer_sales
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

quality_results["city_duplicates"] = (
    gold_city_sales
    .groupBy("city")
    .count()
    .filter(col("count") > 1)
    .count()
)

quality_results["product_duplicates"] = (
    gold_product_sales
    .groupBy("product_id")
    .count()
    .filter(col("count") > 1)
    .count()
)


# Negative value checks
quality_results["customer_invalid_values"] = (
    gold_customer_sales.filter(
        (col("total_sales") < 0) |
        (col("total_orders") < 0)
    ).count()
)

quality_results["city_invalid_values"] = (
    gold_city_sales.filter(
        (col("total_sales") < 0) |
        (col("total_sales_records") < 0)
    ).count()
)

quality_results["product_invalid_values"] = (
    gold_product_sales.filter(
        (col("total_sales") < 0) |
        (col("total_quantity") < 0) |
        (col("total_sales_records") < 0)
    ).count()
)


# ==================================================
# 4. SILVER VS GOLD RECONCILIATION
# ==================================================

silver_total = sales.agg(
    sum("sales_amount").alias("total")
).first()["total"]

customer_gold_total = gold_customer_sales.agg(
    sum("total_sales").alias("total")
).first()["total"]

city_gold_total = gold_city_sales.agg(
    sum("total_sales").alias("total")
).first()["total"]

product_gold_total = gold_product_sales.agg(
    sum("total_sales").alias("total")
).first()["total"]


quality_results["customer_reconciliation"] = (
    0 if silver_total == customer_gold_total else 1
)

quality_results["city_reconciliation"] = (
    0 if silver_total == city_gold_total else 1
)

quality_results["product_reconciliation"] = (
    0 if silver_total == product_gold_total else 1
)


# ==================================================
# 5. PRINT DATA QUALITY RESULTS
# ==================================================

print("========== GOLD DATA QUALITY RESULTS ==========")

for check_name, failed_count in quality_results.items():
    status = "PASS" if failed_count == 0 else "FAIL"
    print(f"{check_name}: {failed_count} [{status}]")


# ==================================================
# 6. SAVE GOLD DATA QUALITY AUDIT
# ==================================================

audit_data = [
    (
        "ecommerce_medallion_pipeline",
        check_name,
        int(failed_count),
        "PASS" if failed_count == 0 else "FAIL"
    )
    for check_name, failed_count in quality_results.items()
]

gold_audit_df = spark.createDataFrame(
    audit_data,
    ["pipeline_name", "check_name", "failed_count", "status"]
).withColumn("run_time", current_timestamp())

gold_audit_df = gold_audit_df.select(
    "run_time",
    "pipeline_name",
    "check_name",
    "failed_count",
    "status"
)

(
    gold_audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("ecommerce_dw.data_quality_audit")
)

print("Gold Data Quality audit records saved successfully!")


# ==================================================
# 7. FAIL-FAST QUALITY GATE
# ==================================================

failed_checks = {
    name: count
    for name, count in quality_results.items()
    if count > 0
}

if failed_checks:
    raise ValueError(
        f"Gold Data Quality FAILED! "
        f"Pipeline blocked. Failed checks: {failed_checks}"
    )

print("All Gold Data Quality checks passed!")


# ==================================================
# 8. WRITE GOLD TABLES
# ==================================================

gold_customer_sales.write.format("delta").mode("overwrite").saveAsTable(
    "ecommerce_dw.gold_customer_sales"
)

gold_city_sales.write.format("delta").mode("overwrite").saveAsTable(
    "ecommerce_dw.gold_city_sales"
)

gold_product_sales.write.format("delta").mode("overwrite").saveAsTable(
    "ecommerce_dw.gold_product_sales"
)

print("Gold tables saved successfully!")
print("Gold Aggregate completed successfully!")


# COMMAND ----------

gold_customer = spark.table("ecommerce_dw.gold_customer_sales")
gold_city = spark.table("ecommerce_dw.gold_city_sales")
gold_product = spark.table("ecommerce_dw.gold_product_sales")

print("Customer rows:", gold_customer.count())
print("City rows:", gold_city.count())
print("Product rows:", gold_product.count())

display(gold_customer)
display(gold_city)
display(gold_product)

# COMMAND ----------

from pyspark.sql.functions import sum

tables = [
    "ecommerce_dw.fact_sales",
    "ecommerce_dw.bronze_sales",
    "ecommerce_dw.silver_sales"
]

for table_name in tables:
    total = (
        spark.table(table_name)
        .agg(sum("sales_amount").alias("total"))
        .first()["total"]
    )

    print(table_name, "=", total)

gold_total = (
    spark.table("ecommerce_dw.gold_customer_sales")
    .agg(sum("total_sales").alias("total"))
    .first()["total"]
)

print("Gold =", gold_total)

# COMMAND ----------

for table_name in [
    "ecommerce_dw.bronze_sales",
    "ecommerce_dw.silver_sales"
]:
    df = spark.table(table_name)

    print(
        table_name,
        "Total:", df.count(),
        "Unique IDs:", df.select("sales_id").distinct().count()
    )

# COMMAND ----------

from pyspark.sql.functions import col

gold_customer = spark.table("ecommerce_dw.gold_customer_sales")
gold_city = spark.table("ecommerce_dw.gold_city_sales")
gold_product = spark.table("ecommerce_dw.gold_product_sales")

# NULL checks
customer_nulls = gold_customer.filter(
    col("customer_id").isNull()
).count()

city_nulls = gold_city.filter(
    col("city").isNull()
).count()

product_nulls = gold_product.filter(
    col("product_id").isNull()
).count()

# Duplicate key checks
customer_duplicates = (
    gold_customer.groupBy("customer_id")
    .count().filter(col("count") > 1).count()
)

city_duplicates = (
    gold_city.groupBy("city")
    .count().filter(col("count") > 1).count()
)

product_duplicates = (
    gold_product.groupBy("product_id")
    .count().filter(col("count") > 1).count()
)

print("========== GOLD DATA QUALITY ==========")
print("Customer NULLs:", customer_nulls)
print("City NULLs:", city_nulls)
print("Product NULLs:", product_nulls)
print("Customer duplicates:", customer_duplicates)
print("City duplicates:", city_duplicates)
print("Product duplicates:", product_duplicates)

# COMMAND ----------

from pyspark.sql.functions import col

negative_customer = gold_customer.filter(
    (col("total_sales") < 0) |
    (col("total_orders") < 0)
).count()

negative_city = gold_city.filter(
    (col("total_sales") < 0) |
    (col("total_sales_records") < 0)
).count()

negative_product = gold_product.filter(
    (col("total_sales") < 0) |
    (col("total_quantity") < 0)
).count()

print("========== GOLD VALUE VALIDATION ==========")
print("Customer invalid rows:", negative_customer)
print("City invalid rows:", negative_city)
print("Product invalid rows:", negative_product)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     check_name,
# MAGIC     failed_count,
# MAGIC     status,
# MAGIC     run_time
# MAGIC FROM ecommerce_dw.data_quality_audit
# MAGIC WHERE pipeline_name = 'ecommerce_medallion_pipeline'
# MAGIC   AND check_name IN (
# MAGIC       'customer_nulls',
# MAGIC       'city_nulls',
# MAGIC       'product_nulls',
# MAGIC       'customer_duplicates',
# MAGIC       'city_duplicates',
# MAGIC       'product_duplicates',
# MAGIC       'customer_invalid_values',
# MAGIC       'city_invalid_values',
# MAGIC       'product_invalid_values',
# MAGIC       'customer_reconciliation',
# MAGIC       'city_reconciliation',
# MAGIC       'product_reconciliation'
# MAGIC   )
# MAGIC ORDER BY run_time DESC;

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, sum as spark_sum,
    round as spark_round
)

# Har bir audit vaqti bo'yicha KPI
quality_history = (
    audit
    .groupBy("run_time")
    .agg(
        count("*").alias("total_checks"),
        spark_sum(
            (col("status") == "PASS").cast("int")
        ).alias("passed_checks"),
        spark_sum(
            (col("status") == "FAIL").cast("int")
        ).alias("failed_checks")
    )
    .withColumn(
        "quality_score",
        spark_round(
            col("passed_checks") * 100.0 / col("total_checks"),
            2
        )
    )
    .orderBy("run_time")
)

display(quality_history)