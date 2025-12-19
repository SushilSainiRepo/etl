# Databricks notebook source
dbutils.widgets.text("DataSource", "")

# COMMAND ----------

DataSource = dbutils.widgets.get("DataSource").lower()

# COMMAND ----------

pathname = f"../../ConfigStore/{DataSource}/Metastore_Table"
try:
    status = dbutils.notebook.run(pathname,60)
    
except Exception as e: 
    logger.error(f'{{"state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

dbutils.notebook.exit(status)
