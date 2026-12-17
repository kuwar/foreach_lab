# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Get tables (the dynamic list)
# MAGIC Lists the tables in the schema and publishes them as a **task value** called `tables`.
# MAGIC The For each task reads it with `{{tasks.get_tables.values.tables}}`.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "foreach_lab")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

rows = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()

tables = sorted(
    f"{catalog}.{schema}.{r.tableName}"
    for r in rows
    if not r.isTemporary and r.tableName != "validation_results"
)

print(f"Found {len(tables)} tables to validate:")
for t in tables:
    print(f"  - {t}")

# COMMAND ----------

# The value must be JSON-serializable (max 48 KiB). A list of strings is fine.
dbutils.jobs.taskValues.set(key="tables", value=tables)
