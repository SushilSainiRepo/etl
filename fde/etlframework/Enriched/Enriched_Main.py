# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC 
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://www.asosplc.com/application/images/default-thumb.jpg" alt="ASOS Logo" style="width: 400px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Conformed to Enriched Pattern

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebook Steps
# MAGIC 
# MAGIC 1. Ingest Conformed Data
# MAGIC 2. Apply transformations
# MAGIC 3. Merge changes into output
# MAGIC 4. Return status back to orchestrator

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebook Setup

# COMMAND ----------

# DBTITLE 1,Load Widgets
dbutils.widgets.text("Mode", "incremental")
dbutils.widgets.text("DataSource", "PDT")
dbutils.widgets.text("Entity", "productcolourwayvariant")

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

datadomain_path = f"/Workspace/{repo_root}/EnterpriseData/data-domain/"
os.chdir(datadomain_path)
print(os.getcwd())
sys.path.append(datadomain_path)

ingestionframework_path = f"/Workspace/{repo_root}/IngestionFramework/"
os.chdir(ingestionframework_path)
print(os.getcwd())
sys.path.append(ingestionframework_path)

# COMMAND ----------

# DBTITLE 1,Import libraries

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
from fde.etlframework.Enriched.Enriched_Functions import *

# COMMAND ----------

# DBTITLE 1,Setup logging
logger = get_logger("Transformation_Enriched")

# COMMAND ----------

# DBTITLE 1,Notebook constants
now = datetime.now()

# COMMAND ----------

# DBTITLE 1,Load widgets
try:
    mode = dbutils.widgets.get("Mode").lower()
    dataSource = dbutils.widgets.get("DataSource").lower()
    entity = dbutils.widgets.get("Entity").lower()
    
    logger.debug(f'{{"process":"enriched", "state":"save", "entity":"widgets"}}')

except Exception as e: 
    logger.error(f'{{"process":"enriched", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Get metadata info for transformation
try:
    entity_metadata = get_entity_metadata(spark, dataSource, entity)
    conformed_metadata = get_datalake_metadata(spark, 'conformed')
    enriched_metadata = get_datalake_metadata(spark, 'enriched')
    
    logger.debug(f'{{"process":"enriched", "state":"success", "task":"load source and entity info", "dataSource":"metadata"}}')
except Exception as e: 
    logger.error(f'{{"process":"enriched", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Configure access for source and landing layer
try:
    configure_datalake_access(spark, dbutils, conformed_metadata)
    test_fs_access(logger, dbutils, build_datalake_path(conformed_metadata, entity_metadata["conformedPath"]))
    
    logger.debug(f'{{"process":"enriched", "state":"success", "task":"configure and validate access", "destination":"conformed"}}')
except Exception as e:
    logger.error(f'{{"process":"enriched", "state":"failure", "exceptionMessage":"{str(e)}"}}')
    
try:
    configure_datalake_access(spark, dbutils, enriched_metadata)
    test_fs_access(logger, dbutils, build_datalake_path(enriched_metadata, entity_metadata["enrichedPath"]), forceCreate=True)
        
    logger.debug(f'{{"process":"enriched", "state":"success", "task":"configure and validate access", "destination":"enriched"}}')
except Exception as e:
    logger.error(f'{{"process":"enriched", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# MAGIC %md ### Load Enriched

# COMMAND ----------

try:        
    logger.info(f'{{"process":"enriched", "state":"start", "entity":"{entity}", "dataSource":"conformed"}}')

    status = load_enriched(spark, logger, dbutils, dataSource, entity, conformed_metadata, enriched_metadata, entity_metadata, mode)
    formattedStatus = format_ReturnStatus(logger, status)
        
    logger.info(f'{{"process":"enriched", "state":"success", "entity":"{entity}"}}')
except Exception as e: 
    logger.error(f'{{"process":"enriched", "state":"failure", "exceptionMessage":"{str(e)}"}}')

# COMMAND ----------

# DBTITLE 1,Return status to caller
formattedStatus_json = json.loads(formattedStatus)

if (formattedStatus_json['runStatus'] == 'PASS'):
    dbutils.notebook.exit(formattedStatus)
else:    
    print (formattedStatus)
    raise Exception(f'{{"General Exception not caught by specific handling. Please see run notebook.":"{formattedStatus}"}}')