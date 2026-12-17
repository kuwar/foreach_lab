# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Validate one table (the nested task)
# MAGIC Runs once per iteration of the For each task. The current item arrives as the `table` parameter (`{{input}}`).
# MAGIC
# MAGIC It does two things:
# MAGIC 1. Appends one result row to `validation_results` with `INSERT ... SELECT ... FROM <table>`, so Unity Catalog lineage records a `<table> -> validation_results` edge.
# MAGIC 2. Publishes the result as a task value called `result`, which the summarize task collects from all iterations.

# COMMAND ----------

# Defaults let you run this notebook by hand for one table.
dbutils.widgets.text("table", "main.foreach_lab.customers")
dbutils.widgets.text("run_id", "interactive")

table = dbutils.widgets.get("table")          # e.g. "main.foreach_lab.orders"
run_id = dbutils.widgets.get("run_id")        # "{{job.run_id}}" in a job

results_table = table.rsplit(".", 1)[0] + ".validation_results"
print(f"Validating {table} -> writing to {results_table}")

# COMMAND ----------

# Parallel iterations all append to the same table. Blind appends don't conflict in Delta.
spark.sql(f"""
INSERT INTO {results_table}
SELECT
  '{table}'                                   AS table_name,
  count(*)                                    AS row_count,
  count_if(id IS NULL)                        AS null_ids,
  count(id) - count(DISTINCT id)              AS duplicate_ids,
  CASE
    WHEN count(*) = 0                         THEN 'FAIL: empty table'
    WHEN count_if(id IS NULL) > 0             THEN 'FAIL: null ids'
    WHEN count(id) - count(DISTINCT id) > 0   THEN 'FAIL: duplicate ids'
    ELSE 'PASS'
  END                                         AS status,
  '{run_id}'                                  AS job_run_id,
  current_timestamp()                         AS checked_at
FROM {table}
""")

# COMMAND ----------

r = spark.sql(f"""
SELECT * FROM {results_table}
WHERE table_name = '{table}' AND job_run_id = '{run_id}'
ORDER BY checked_at DESC
LIMIT 1
""").first()

result = {
    "table": r.table_name,
    "status": r.status,
    "row_count": r.row_count,
    "null_ids": r.null_ids,
    "duplicate_ids": r.duplicate_ids,
}
print(result)

# Each iteration sets the same key. Downstream, {{tasks.validate_table.values.result}}
# returns all of them as one JSON array, ordered by iteration index.
dbutils.jobs.taskValues.set(key="result", value=result)
