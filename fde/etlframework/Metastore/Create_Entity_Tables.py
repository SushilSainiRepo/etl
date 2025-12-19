# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC 
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://www.asosplc.com/application/images/default-thumb.jpg" alt="ASOS Logo" style="width: 400px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Create Tables for a Data Source

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebook Setup

# COMMAND ----------

# DBTITLE 1,Load Widgets
dbutils.widgets.text("DataSource", "PDT")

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

# COMMAND ----------

# DBTITLE 1,Setup logging
logger = get_logger("Create_Entity_Tables")

# COMMAND ----------

# DBTITLE 1,Load widgets
try:
    dataSource = dbutils.widgets.get("DataSource").lower()

    logger.debug(f'{{"process":"create_entity_tables", "state":"save", "entity":"widgets"}}')
except Exception as e: 
    logger.error(f'{{"process":"create_entity_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Get metadata info for sql expressions
try:
    entities_metadata = get_datasource_entities_metadata(spark, dataSource)
    conformed_metadata = get_datalake_metadata(spark, 'conformed')
    enriched_metadata = get_datalake_metadata(spark, 'enriched')
    
    logger.debug(f'{{"process":"create_entity_tables", "state":"success", "process":"loaded source and entities info", "dataSource":"metadata"}}')
except Exception as e: 
    logger.error(f'{{"process":"create_entity_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Configure access for datalake
try:
    for entity_metadata in entities_metadata:
      configure_datalake_access(spark, dbutils, conformed_metadata)
      test_fs_access(logger, dbutils, build_datalake_path(conformed_metadata, entity_metadata["conformedPath"]), forceCreate=True)
        
    logger.debug(f'{{"process":"create_entity_tables", "state":"success", "task":"configured and validated access", "destination":"conformed"}}')
except Exception as e:
    logger.error(f'{{"process":"create_entity_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

try:
    for entity_metadata in entities_metadata:
      configure_datalake_access(spark, dbutils, enriched_metadata)
      test_fs_access(logger, dbutils, build_datalake_path(enriched_metadata, entity_metadata["enrichedPath"]), forceCreate=True)
          
    logger.debug(f'{{"process":"create_entity_tables", "state":"success", "task":"configure and validate access", "destination":"enriched"}}')
except Exception as e:
    logger.error(f'{{"process":"create_entity_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# MAGIC %md ### Create Tables

# COMMAND ----------

try:        
    logger.info(f'{{"process":"create_entity_tables", "state":"start", "dataSource":"{dataSource}"}}')

    for entity_metadata in entities_metadata:
      catalog = m.get_catalog(spark,"conformed")
      database = entity_metadata['conformedSchema']
      table = entity_metadata['conformedTable']
      conformed_uri = build_datalake_path(conformed_metadata, entity_metadata["conformedPath"])

      query = (f"CREATE DATABASE if not exists {catalog}.{database}")
      spark.sql(query)
      query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{conformed_uri}/Output'")
      spark.sql(query)    

      logger.info(f'{{"process":"create_entity_tables", "state":"success", "table":"{catalog}.{database}.{table}"}}')
      
      catalog = m.get_catalog(spark,"enriched")
      database = entity_metadata['enrichedSchema']
      table = entity_metadata['enrichedTable']
      enriched_uri = build_datalake_path(enriched_metadata, entity_metadata["enrichedPath"])

      query = (f"CREATE DATABASE if not exists {catalog}.{database}")
      spark.sql(query)
      query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{enriched_uri}/'")
      spark.sql(query)

      logger.info(f'{{"process":"create_entity_tables", "state":"success", "table":"{catalog}.{database}.{table}"}}')
        
    logger.info(f'{{"process":"create_entity_tables", "state":"success", "dataSource":"{dataSource}"}}')
except Exception as e: 
    logger.error(f'{{"process":"create_entity_tables", "state":"failure", "exceptionMessage":"{str(e)}"}}')

