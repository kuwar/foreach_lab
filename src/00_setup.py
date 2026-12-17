# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC Creates a schema with four small tables (one clean, three with a problem) and an empty `validation_results` table.
# MAGIC
# MAGIC | Table | Planted problem | Expected status |
# MAGIC |---|---|---|
# MAGIC | customers | none | PASS |
# MAGIC | orders | NULL ids | FAIL |
# MAGIC | products | duplicate ids | FAIL |
# MAGIC | returns | empty table | FAIL |

# COMMAND ----------

# Defaults are used when you run the notebook by hand.
# In a job, the job parameters "catalog" and "schema" override them.
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "foreach_lab")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
target = f"{catalog}.{schema}"
print(f"Creating lab tables in {target}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target}")

spark.sql(f"""
CREATE OR REPLACE TABLE {target}.customers AS
SELECT * FROM VALUES
  (1, 'Asha'), (2, 'Ben'), (3, 'Chloe'), (4, 'Dev')
AS t(id, name)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {target}.orders AS
SELECT * FROM VALUES
  (101, 1, 250.0), (102, 2, 99.5), (CAST(NULL AS INT), 3, 10.0)
AS t(id, customer_id, amount)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {target}.products AS
SELECT * FROM VALUES
  (1, 'Keyboard'), (2, 'Mouse'), (2, 'Mouse (duplicate)')
AS t(id, name)
""")

spark.sql(f"CREATE OR REPLACE TABLE {target}.returns (id INT, reason STRING)")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target}.validation_results (
  table_name    STRING,
  row_count     BIGINT,
  null_ids      BIGINT,
  duplicate_ids BIGINT,
  status        STRING,
  job_run_id    STRING,
  checked_at    TIMESTAMP
)
""")

display(spark.sql(f"SHOW TABLES IN {target}"))
