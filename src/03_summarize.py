# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Summarize (collects every iteration's result)
# MAGIC Receives `{{tasks.validate_table.values.result}}` as the `results` parameter.
# MAGIC Because `validate_table` ran inside a For each task, that reference resolves to a JSON array
# MAGIC with one element per iteration (a missing value shows up as null).

# COMMAND ----------

import json

dbutils.widgets.text("results", "[]")
results = json.loads(dbutils.widgets.get("results"))

print(f"Received {len(results)} iteration results:\n")
for i, r in enumerate(results):
    if r is None:
        print(f"  [{i}] no value (iteration did not set one)")
    else:
        print(f"  [{i}] {r['status']:<22} {r['table']}  rows={r['row_count']}")

# COMMAND ----------

failed = [r for r in results if r is None or r["status"] != "PASS"]
dbutils.jobs.taskValues.set(key="failed_count", value=len(failed))

# Failing here marks the job run as failed, so the problem is visible in the Jobs UI
# and can trigger the job's failure notifications.
if failed:
    raise Exception(f"{len(failed)} of {len(results)} tables failed validation: "
                    + ", ".join(r["table"] for r in failed if r))

print("All tables passed.")
