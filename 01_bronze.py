# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 Bronze: load raw files unchanged
# MAGIC Reads the CSVs as text (nothing lost or silently converted) and adds ingestion metadata.

# COMMAND ----------

dbutils.widgets.text("raw_path", "/Volumes/workspace/default/raw")
RAW_PATH = dbutils.widgets.get("raw_path")

from pyspark.sql import functions as F
run_id = spark.sql("select uuid()").first()[0]
print(run_id)

# COMMAND ----------

raw_apps = (spark.read.option("header", True).option("inferSchema", False)
            .csv(f"{RAW_PATH}/applications.csv"))
raw_progs = spark.read.option("header", True).csv(f"{RAW_PATH}/programmes.csv")

bronze = (raw_apps
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.lit("applications.csv"))
          .withColumn("_run_id", F.lit(run_id)))

bronze.write.format("delta").mode("overwrite").saveAsTable("bronze_applications")
raw_progs.write.format("delta").mode("overwrite").saveAsTable("ref_programmes")

print(f"Run {run_id}: bronze rows = {spark.table('bronze_applications').count()}")

# COMMAND ----------

# display(spark.table("bronze_applications").limit(10))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT status, COUNT(*) AS total
# MAGIC FROM bronze_applications
# MAGIC GROUP BY status
# MAGIC ORDER BY total DESC
