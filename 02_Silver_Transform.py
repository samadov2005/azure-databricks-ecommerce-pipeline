# Databricks notebook source

from pyspark.sql.functions import col
from delta.tables import DeltaTable

# =====================================================
# 1. BRONZE TABLES
# =====================================================

bronze_sales = spark.table("ecommerce_dw.bronze_sales")
bronze_customers = spark.table("ecommerce_dw.bronze_customers")

dim_products = spark.table("ecommerce_dw.dim_product")

# =====================================================
# 2. DATA QUALITY CHECKS - SALES
# =====================================================

# Duplicate sales_id
duplicate_sales = (
    bronze_sales
    .groupBy("sales_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# NULL values in sales
null_sales = bronze_sales.filter(
    col("sales_id").isNull() |
    col("order_id").isNull() |
    col("customer_id").isNull() |
    col("product_id").isNull() |
    col("date_key").isNull() |
    col("quantity").isNull() |
    col("unit_price").isNull() |
    col("sales_amount").isNull()
).count()

# Invalid quantity, price or amount
invalid_sales = bronze_sales.filter(
    (col("quantity") <= 0) |
    (col("unit_price") <= 0) |
    (col("sales_amount") <= 0)
).count()

# Sales amount calculation mismatch
amount_mismatch = bronze_sales.filter(
    col("sales_amount") !=
    (col("quantity") * col("unit_price"))
).count()

# =====================================================
# 3. DATA QUALITY CHECKS - CUSTOMERS
# =====================================================

# Duplicate customer_id
duplicate_customers = (
    bronze_customers
    .groupBy("customer_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

# NULL customer_id
null_customers = bronze_customers.filter(
    col("customer_id").isNull()
).count()

# =====================================================
# 4. REFERENTIAL INTEGRITY
# =====================================================

# Sales customer_id must exist in Bronze Customers
orphan_customers = (
    bronze_sales
    .join(
        bronze_customers.select("customer_id").distinct(),
        on="customer_id",
        how="left_anti"
    )
    .count()
)

# Sales product_id must exist in Dim Product
orphan_products = (
    bronze_sales
    .join(
        dim_products.select("product_id").distinct(),
        on="product_id",
        how="left_anti"
    )
    .count()
)

# =====================================================
# 5. DATA QUALITY RESULTS
# =====================================================

print("========== DATA QUALITY RESULTS ==========")

print("Duplicate sales:", duplicate_sales)
print("NULL sales records:", null_sales)
print("Invalid sales:", invalid_sales)
print("Amount mismatch:", amount_mismatch)

print("Duplicate customers:", duplicate_customers)
print("NULL customer IDs:", null_customers)

print("Orphan customers:", orphan_customers)
print("Orphan products:", orphan_products)

# =====================================================
# 6. VALIDATION GATE
# =====================================================

quality_results = {
    "duplicate_sales": duplicate_sales,
    "null_sales": null_sales,
    "invalid_sales": invalid_sales,
    "amount_mismatch": amount_mismatch,
    "duplicate_customers": duplicate_customers,
    "null_customers": null_customers,
    "orphan_customers": orphan_customers,
    "orphan_products": orphan_products
}

failed_checks = {
    name: count
    for name, count in quality_results.items()
    if count > 0
}

if failed_checks:
    print("FAILED DATA QUALITY CHECKS:", failed_checks)
    raise ValueError("Data Quality validation failed!")

print("All Data Quality checks passed!")

# =====================================================
# 7. PREPARE SILVER DATA
# =====================================================

silver_sales = bronze_sales.dropDuplicates(["sales_id"])

silver_customers = bronze_customers.dropDuplicates(["customer_id"])

# =====================================================
# 8. SILVER SALES MERGE
# =====================================================

sales_target = DeltaTable.forName(
    spark,
    "ecommerce_dw.silver_sales"
)

(
    sales_target.alias("target")
    .merge(
        silver_sales.alias("source"),
        "target.sales_id = source.sales_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("Silver Sales MERGE completed!")

# =====================================================
# 9. SILVER CUSTOMERS MERGE
# =====================================================

customer_target = DeltaTable.forName(
    spark,
    "ecommerce_dw.silver_customers"
)

(
    customer_target.alias("target")
    .merge(
        silver_customers.alias("source"),
        "target.customer_id = source.customer_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
from pyspark.sql.functions import current_timestamp

audit_data = [
    (
        "ecommerce_medallion_pipeline",
        check_name,
        int(failed_count),
        "PASS" if failed_count == 0 else "FAIL"
    )
    for check_name, failed_count in quality_results.items()
]

audit_df = spark.createDataFrame(
    audit_data,
    [
        "pipeline_name",
        "check_name",
        "failed_count",
        "status"
    ]
).withColumn("run_time", current_timestamp())

audit_df = audit_df.select(
    "run_time",
    "pipeline_name",
    "check_name",
    "failed_count",
    "status"
)
(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("ecommerce_dw.data_quality_audit")
)

print("Data Quality audit records saved successfully!")

print("Audit records prepared:", audit_df.count())

print("Silver Customers MERGE completed!")

print("Silver Transform completed successfully!")


# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp

# Silver jadvalidagi eng katta sales_id
max_id = (
    spark.table("ecommerce_dw.silver_sales")
    .agg({"sales_id": "max"})
    .first()[0]
)

# Watermark jadvalini olish
watermark_table = DeltaTable.forName(
    spark,
    "ecommerce_dw.etl_watermark"
)

# Yangi watermark qiymati
watermark_source = spark.createDataFrame(
    [("ecommerce_medallion_pipeline", max_id)],
    ["pipeline_name", "last_loaded_id"]
).withColumn("updated_at", current_timestamp())

# Watermark MERGE
(
    watermark_table.alias("target")
    .merge(
        watermark_source.alias("source"),
        "target.pipeline_name = source.pipeline_name"
    )
    .whenMatchedUpdate(set={
        "last_loaded_id": "source.last_loaded_id",
        "updated_at": "source.updated_at"
    })
    .execute()
)

print("Watermark updated:", max_id)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     check_name,
# MAGIC     failed_count,
# MAGIC     status,
# MAGIC     run_time
# MAGIC FROM ecommerce_dw.data_quality_audit
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC     PARTITION BY check_name
# MAGIC     ORDER BY run_time DESC
# MAGIC ) = 1
# MAGIC ORDER BY check_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     pipeline_name,
# MAGIC     COUNT(*) AS total_checks,
# MAGIC     SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed,
# MAGIC     SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed
# MAGIC FROM ecommerce_dw.data_quality_audit
# MAGIC GROUP BY pipeline_name;