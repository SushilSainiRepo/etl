# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC 
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://www.asosplc.com/application/images/default-thumb.jpg" alt="ASOS Logo" style="width: 400px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Create Tables for a Data Product

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebook Setup

# COMMAND ----------

# DBTITLE 1,Load Widgets
dbutils.widgets.text("DataProduct", "AuditedBilledSales")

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

# DBTITLE 1,Import libraries
from pyspark.sql.functions import *
from pyspark.sql import functions
from datetime import date, timedelta, datetime, time
import json
import os
from fde.etlframework.Metastore.Metastore_Functions import *
from fde.etlframework.Audit.Audit_Functions import *
from fde.etlframework.Common.Access_Utils import *
from fde.etlframework.Common.Transformation_Utils import *
from fde.etlframework.Common.Logging_Utils import *
from fde.etlframework.Common.Common_Utils import *
from fde.etlframework.Conformed.Conformed_Functions import *
import fde.etlframework.Metastore.Metastore_Functions as m

# COMMAND ----------

# DBTITLE 1,Setup logging
logger = get_logger("Create_DataProduct_Tables")

# COMMAND ----------

# DBTITLE 1,Load widgets
try:
    data_product = dbutils.widgets.get("DataProduct")

    logger.debug(f'{{"process":"create_data_product_tables", "state":"save", "entity":"widgets"}}')
except Exception as e: 
    logger.error(f'{{"process":"create_data_product_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Get metadata info for sql expressions
try:
    entities_metadata = get_product_entities_metadata(spark, data_product)
    curated_metadata = get_datalake_metadata(spark, 'curated')
    
    logger.debug(f'{{"process":"create_data_product_tables", "state":"success", "process":"loaded source and entities info", "dataSource":"metadata"}}')
except Exception as e: 
    logger.error(f'{{"process":"create_data_product_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Configure access for source and landing layer
try:
    configure_datalake_access(spark, dbutils, curated_metadata)
    for entity_metadata in entities_metadata:
        test_fs_access(logger, dbutils, build_datalake_path(curated_metadata, entity_metadata["path"]), forceCreate=True)
        
    logger.debug(f'{{"process":"create_data_product_tables", "state":"success", "task":"configure and validate access", "destination":"curated"}}')
except Exception as e:
    logger.error(f'{{"process":"create_data_product_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# MAGIC %md ### Create Tables

# COMMAND ----------

try:        
    logger.info(f'{{"process":"create_data_product_tables", "state":"start", "data_product":"{data_product}"}}')

    for entity_metadata in entities_metadata:
      catalog = m.get_catalog(spark,"curated")
      database = entity_metadata['schema']
      table = entity_metadata['table']
      curated_uri = build_datalake_path(curated_metadata, entity_metadata["path"])

      query = (f"CREATE DATABASE if not exists {catalog}.{database}")
      spark.sql(query)
      query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{curated_uri}/'")
      spark.sql(query)    

      logger.info(f'{{"process":"create_data_product_tables", "state":"success", "table":"{catalog}.{database}.{table}"}}')
        
    logger.info(f'{{"process":"create_data_product_tables", "state":"success", "data_product":"{data_product}"}}')
except Exception as e: 
    logger.error(f'{{"process":"create_data_product_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

