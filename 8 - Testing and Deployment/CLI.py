# Databricks notebook source
# MAGIC %md
# MAGIC The course uploads files with the CLI to the mount `dbfs:/mnt/uploads`.
# MAGIC On Unity Catalog use a Volume instead:
# MAGIC ```
# MAGIC databricks fs cp ./myfile.csv dbfs:/Volumes/workspace/bookstore_eng_pro/uploads/
# MAGIC ```

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bookstore_eng_pro.uploads")

# COMMAND ----------

# MAGIC %fs ls /Volumes/workspace/bookstore_eng_pro/uploads

# COMMAND ----------

dbutils.secrets.help()

# COMMAND ----------

db_password = dbutils.secrets.get("bookstore-dev", "db_password")

# COMMAND ----------

print(db_password)
