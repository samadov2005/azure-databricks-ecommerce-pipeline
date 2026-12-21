# Databricks notebook source
from pyspark.sql.functions import col, lit, current_timestamp
from delta.tables import DeltaTable

# 1. Source jadvalini o'qish
sales = spark.table("ecommerce_dw.fact_sales")

# 2. Watermark olish
watermark = spark.table("ecommerce_dw.etl_watermark")

last_id = (
    watermark
    .filter(
        col("pipeline_name") == "ecommerce_medallion_pipeline"
    )
    .select("last_loaded_id")
    .first()[0]
)

print("Last loaded ID:", last_id)

# 3. Yangi yozuvlarni aniqlash
new_sales = sales.filter(col("sales_id") > last_id)

print("New sales records:", new_sales.count())

# 4. Metadata qo'shish
new_bronze_sales = (
    new_sales
    .withColumn("source_system", lit("ecommerce_app"))
    .withColumn("ingestion_timestamp", current_timestamp())
)

# 5. Bronze jadvaliga MERGE
if new_bronze_sales.count() > 0:

    bronze_target = DeltaTable.forName(
        spark,
        "ecommerce_dw.bronze_sales"
    )

    (
        bronze_target.alias("target")
        .merge(
            new_bronze_sales.alias("source"),
            "target.sales_id = source.sales_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    new_last_id = new_bronze_sales.agg(
        {"sales_id": "max"}
    ).first()[0]

    spark.sql(f"""
        UPDATE ecommerce_dw.etl_watermark
        SET
            last_loaded_id = {new_last_id},
            updated_at = current_timestamp()
        WHERE pipeline_name = 'ecommerce_medallion_pipeline'
    """)

    print("Watermark updated to:", new_last_id)

else:
    print("No new sales records. Watermark unchanged.")

# 6. Customers jadvalini Bronze'ga yuklash
customers = spark.table("ecommerce_dw.dim_customer")

bronze_customers = (
    customers
    .withColumn("source_system", lit("ecommerce_app"))
    .withColumn("ingestion_timestamp", current_timestamp())
)

bronze_customer_target = DeltaTable.forName(
    spark,
    "ecommerce_dw.bronze_customers"
)

(
    bronze_customer_target.alias("target")
    .merge(
        bronze_customers.alias("source"),
        "target.customer_id = source.customer_id"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("Bronze Customers Load completed!")

# COMMAND ----------

if new_bronze_sales.count() > 0:

    new_last_id = new_bronze_sales.agg(
        {"sales_id": "max"}
    ).first()[0]

    spark.sql(f"""
        UPDATE ecommerce_dw.etl_watermark
        SET
            last_loaded_id = {new_last_id},
            updated_at = current_timestamp()
        WHERE pipeline_name = 'ecommerce_medallion_pipeline'
    """)

    print("Watermark updated to:", new_last_id)

else:
    print("No new sales records. Watermark unchanged.")

# COMMAND ----------

bronze_customers = spark.table("ecommerce_dw.bronze_customers")

print("Bronze customer records:", bronze_customers.count())

print(
    "Unique customer IDs:",
    bronze_customers.select("customer_id").distinct().count()
)

# COMMAND ----------

spark.sql("SHOW SCHEMAS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN ecommerce_dw").show(truncate=False)

# COMMAND ----------

all_tables = [
    "fact_sales",
    "dim_customer",
    "dim_product",
    "dim_date",
    "bronze_sales",
    "bronze_customers",
    "bronze_sales_test",
    "silver_sales",
    "silver_customers",
    "gold_city_sales",
    "gold_customer_sales",
    "gold_product_sales",
    "etl_watermark",
    "dim_customer_history"
]

for table_name in all_tables:
    count = spark.table(
        f"ecommerce_dw.{table_name}"
    ).count()

    print(f"{table_name}: {count} rows")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS remaining_test_rows
# MAGIC FROM ecommerce_dw.bronze_sales_test
# MAGIC WHERE sales_id = 11
# MAGIC   AND source_system = 'idempotency_test';
# MAGIC