# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 Gold: reporting table, plus Delta history and time travel

# COMMAND ----------

from pyspark.sql import functions as F

gold = (spark.table("silver_applications")
        .join(spark.table("ref_programmes"), "programme_code")
        .groupBy("school", "programme_name", "entry_year")
        .agg(F.count("*").alias("applications"),
             F.sum(F.when(F.col("status") == "OFFER", 1).otherwise(0)).alias("offers"),
             F.sum(F.when(F.col("status") == "ACCEPTED", 1).otherwise(0)).alias("accepted"),
             F.sum(F.when(F.col("fee_status") == "Overseas", 1).otherwise(0)).alias("overseas"))
        .withColumn("offer_rate", F.round(F.col("offers") / F.col("applications"), 3)))

gold.write.format("delta").mode("overwrite").saveAsTable("gold_applications_by_programme")
display(spark.table("gold_applications_by_programme").orderBy("school", "programme_name"))

# COMMAND ----------

# Delta keeps every version of the table
display(spark.sql("DESCRIBE HISTORY silver_applications").select("version", "timestamp", "operation"))

# COMMAND ----------

# Time travel: the first version was the empty table, before the first MERGE
display(spark.sql("SELECT COUNT(*) AS rows_at_version_0 FROM silver_applications VERSION AS OF 0"))
