# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div  style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://raw.githubusercontent.com/derar-alhussein/Databricks-Certified-Data-Engineer-Professional/main/Includes/images/CDF.png" width="60%">
# MAGIC </div>

# COMMAND ----------

# MAGIC %run ../Includes/Copy-Datasets

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE customers_silver 
# MAGIC SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED customers_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY customers_silver

# COMMAND ----------

bookstore.load_new_data()
bookstore.process_bronze()
bookstore.process_orders_silver()
bookstore.process_customers_silver()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * 
# MAGIC FROM table_changes("customers_silver", 2) -- 2 is here the version number

# COMMAND ----------

bookstore.load_new_data()
bookstore.process_bronze()
bookstore.process_orders_silver()
bookstore.process_customers_silver()

# COMMAND ----------

cdf_df = (spark.readStream
               .format("delta")
               .option("readChangeData", True) 
               .option("startingVersion", 2)
               .table("customers_silver"))

display(cdf_df, checkpointLocation = f"{bookstore.checkpoint_path}/tmp/cdf_{time.time()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Looking at the table files
# MAGIC In the course video the table is a Hive table, so its folder can be listed:
# MAGIC `dbutils.fs.ls("dbfs:/user/hive/warehouse/bookstore_eng_pro.db/customers_silver")`.
# MAGIC
# MAGIC Here `customers_silver` is a **managed Unity Catalog table** (catalog `workspace`). Its files are in
# MAGIC Databricks-managed storage, which cannot be listed by path. The next cells show the same information
# MAGIC through the table itself, and then a copy in the `dataset` Volume that you can browse like in the video.

# COMMAND ----------

# Where the table lives, how many files (the location is shown but cannot be listed)
display(spark.sql("DESCRIBE DETAIL customers_silver")
             .select("location", "numFiles", "sizeInBytes", "properties"))

# COMMAND ----------

# The Parquet data files of the current table version
display(spark.sql("""
    SELECT _metadata.file_path AS file, _metadata.file_size AS size, count(*) AS rows
    FROM customers_silver
    GROUP BY ALL
"""))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The content of _delta_log: one row per commit (JSON) file
# MAGIC DESCRIBE HISTORY customers_silver

# COMMAND ----------

# MAGIC %md
# MAGIC ### Browsable copy in a Volume (instead of the DBFS folder)
# MAGIC A Volume replaces the old `dbfs:/mnt/...` mount. Delta files written there by path can be listed,
# MAGIC including `_delta_log` and `_change_data`.

# COMMAND ----------

from delta.tables import DeltaTable

copy_path = f"{bookstore.dataset_path}/customers_silver_files"

try:
    dbutils.fs.rm(copy_path, True)   # start fresh on every run
except Exception:
    pass

(spark.table("customers_silver")
      .write.format("delta")
      .option("delta.enableChangeDataFeed", "true")
      .option("delta.enableDeletionVectors", "false")   # rewrite files like the course does
      .save(copy_path))

# UPDATE and DELETE some rows: only these write _change_data files (plain inserts do not)
ids = [r.customer_id for r in spark.read.load(copy_path).select("customer_id").limit(10).collect()]
copy_table = DeltaTable.forPath(spark, copy_path)
copy_table.update(F.col("customer_id").isin(ids[:5]), {"email": F.upper("email")})
copy_table.delete(F.col("customer_id").isin(ids[5:]))

# COMMAND ----------

# Same view as the course: _change_data/, _delta_log/ and part-...snappy.parquet files
display(dbutils.fs.ls(copy_path))

# COMMAND ----------

display(dbutils.fs.ls(f"{copy_path}/_change_data"))

# COMMAND ----------

display(dbutils.fs.ls(f"{copy_path}/_delta_log"))

# COMMAND ----------

# Content of the UPDATE commit (version 1): add / remove / cdc entries
display(spark.read.json(f"{copy_path}/_delta_log/00000000000000000001.json"))

# COMMAND ----------

# The change feed of the copy: update_preimage / update_postimage / delete
display(spark.read.format("delta")
             .option("readChangeFeed", "true")
             .option("startingVersion", 1)
             .load(copy_path))

# COMMAND ----------

# Streaming checkpoints are in the checkpoints Volume (course: dbfs:/mnt/demo_pro/checkpoints)
display(dbutils.fs.ls(f"{bookstore.checkpoint_path}/orders_silver/offsets"))
