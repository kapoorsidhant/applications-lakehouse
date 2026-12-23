# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 Silver: standardise, check quality, quarantine, merge and reconcile

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

ALLOWED_STATUSES = ["SUBMITTED", "OFFER", "ACCEPTED", "REJECTED", "WITHDRAWN"]
METADATA_COLS = ["_ingested_at", "_source_file", "_run_id"]

b = spark.table("bronze_applications")
bronze_count = b.count()
business_cols = [c for c in b.columns if c not in METADATA_COLS]
print(bronze_count)
print(business_cols)

# COMMAND ----------

# Remove exact duplicates, then standardise values and types
deduped = b.dropDuplicates(business_cols)
duplicates_removed = bronze_count - deduped.count()
print(f"Removed {duplicates_removed:,} exact duplicates")

std = (deduped
       .withColumn("application_id", F.trim("application_id"))
       .withColumn("email", F.lower(F.trim("email")))
       .withColumn("status", F.upper(F.trim("status")))
       .withColumn("programme_code", F.upper(F.trim("programme_code")))
       .withColumn("entry_year", F.col("entry_year").cast("int"))
       # Accept ISO dates and repair UK-format dates (dd/MM/yyyy)
       .withColumn("application_date",
                   F.coalesce(F.expr("cast(try_to_timestamp(application_date, 'yyyy-MM-dd') as date)"),
                              F.expr("cast(try_to_timestamp(application_date, 'dd/MM/yyyy') as date)"))))

# COMMAND ----------

# Data-quality rules: each failing rule is recorded by name
progs = spark.table("ref_programmes").select("programme_code").withColumn("_known_programme", F.lit(True))
checked = std.join(progs, "programme_code", "left")

rules = {
    "missing_application_id": F.col("application_id").isNull() | (F.col("application_id") == ""),
    "invalid_email":          F.col("email").isNull() | ~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
    "invalid_date":           F.col("application_date").isNull(),
    "unknown_programme":      F.col("_known_programme").isNull(),
    "invalid_status":         ~F.col("status").isin(ALLOWED_STATUSES),
}
checked = checked.withColumn(
    "dq_failures", F.concat_ws(",", *[F.when(c, F.lit(n)) for n, c in rules.items()]))

valid = checked.filter(F.col("dq_failures") == "").drop("dq_failures", "_known_programme")
invalid = checked.filter(F.col("dq_failures") != "").drop("_known_programme")

invalid.write.format("delta").mode("overwrite").saveAsTable("quarantine_applications")
print(invalid.count())

# COMMAND ----------

# Load silver with an idempotent MERGE: re-running updates rows instead of duplicating them
silver_cols = ["application_id", "applicant_id", "first_name", "last_name", "email",
               "programme_code", "entry_year", "status", "application_date", "fee_status",
               "_ingested_at", "_run_id"]
valid = valid.select(*silver_cols)

if not spark.catalog.tableExists("silver_applications"):
    valid.limit(0).write.format("delta").saveAsTable("silver_applications")

(DeltaTable.forName(spark, "silver_applications").alias("t")
    .merge(valid.alias("s"), "t.application_id = s.application_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

# COMMAND ----------

# Reconciliation: every source row must be accounted for
valid_count, invalid_count = valid.count(), invalid.count()
print(f"Bronze rows:           {bronze_count}")
print(f"Duplicates removed:    {duplicates_removed}")
print(f"Valid -> silver:       {valid_count}")
print(f"Invalid -> quarantine: {invalid_count}")
assert bronze_count == duplicates_removed + valid_count + invalid_count, "Reconciliation failed"
print("Reconciliation passed: every source row is accounted for.")

display(spark.table("quarantine_applications").groupBy("dq_failures").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY silver_applications

# COMMAND ----------

# MAGIC %sql
# MAGIC --SELECT COUNT(*) FROM silver_applications VERSION AS OF 3;
# MAGIC
# MAGIC --DELETE FROM silver_applications WHERE status = 'OFFER';
# MAGIC
# MAGIC --RESTORE TABLE silver_applications TO VERSION AS OF 1
