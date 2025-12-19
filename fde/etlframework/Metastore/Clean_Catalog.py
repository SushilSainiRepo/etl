# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC 
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://www.asosplc.com/application/images/default-thumb.jpg" alt="ASOS Logo" style="width: 400px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebook Setup

# COMMAND ----------

# DBTITLE 1,Load Widgets
dbutils.widgets.text("Catalog", "fde")
dbutils.widgets.text("Schema", "bam")

# COMMAND ----------

import sys
import os
# Ref docs: 
# https://learn.microsoft.com/en-us/azure/databricks/notebooks/testing#organize-functions-and-unit-tests
# https://learn.microsoft.com/en-us/azure/databricks/notebooks/notebooks-use#separate-test-code-from-the-notebook

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
source = notebook_path.split("/")[-3]
domain_root = "/".join(notebook_path.split("/")[:4]).strip("/")
repo_root = "/".join(notebook_path.split("/")[:3]).strip("/")

ingestionframework_path = f"/Workspace/{repo_root}/IngestionFramework/"
os.chdir(ingestionframework_path)
print(os.getcwd())
sys.path.append(ingestionframework_path)

# COMMAND ----------

import fde.etlframework.Common.Logging_Utils as lu

# COMMAND ----------

# DBTITLE 1,Setup logging
logger = lu.get_logger("Clean_Catalog")

# COMMAND ----------

# DBTITLE 1,Load widgets
try:
    catalog = dbutils.widgets.get("Catalog").lower()
    schema = dbutils.widgets.get("Schema").lower()
    
    logger.debug(f'{{"process":"clean_catalog", "state":"save", "entity":"widgets"}}')
except Exception as e: 
    logger.error(f'{{"process":"clean_catalog", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# MAGIC %md ### Clean Schema

# COMMAND ----------

try:        
    logger.info(f'{{"process":"clean_catalog", "state":"start", "catalog":"{catalog}", "schema":"{schema}"}}')

    spark.sql(f"USE CATALOG {catalog}")
    spark.sql(f"USE SCHEMA {schema}")
    for table in spark.sql("SHOW TABLES").collect():
      table = table['tableName']
      spark.sql(f"DROP TABLE {table}")
      logger.info(f'{{"process":"clean_catalog", "state":"success", "catalog":"{catalog}", "schema":"{schema}"}}, "table":"{table}"}}')
    spark.sql(f"DROP SCHEMA {schema}")
        
    logger.info(f'{{"process":"clean_catalog", "state":"success", "catalog":"{catalog}", "schema":"{schema}"}}')
except Exception as e:
    logger.error(f'{{"process":"clean_catalog", "state":"failure", "exceptionMessage":"{str(e)}"}}')

