from os import path
from pyspark.sql.functions import *
from datetime import date, timedelta, datetime, time
from collections import Counter
import os.path
from fde.etlframework.Common.Transformation_Utils import *
from fde.etlframework.Common.Extraction_Utils import *
from fde.etlframework.Common.Load_Utils import *
from fde.etlframework.Audit.Audit_Functions import *
import fde.etlframework.Metastore.Metastore_Functions as m
import uuid
import math
import numpy as np


def load_conformed(spark, logger, dbutils, dataSource, entity, landing_config, conformed_config, entity_metadata, mode):

    logTitle = "Conformed_Functions_Load_Conformed"
    
    status = {}
    loadStatusDict = {}
    
    logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"conformed", "entity":"{entity}", "dataSource":"landing"}}')
    now = datetime.now()
    load_id = str(uuid.uuid4())
    
    InitialRunStatus = 'Continuously Processing' if(entity_metadata['continuous_process']  and mode == 'incremental') else 'Starting'
    loadStatusDict = {'loadId':load_id, 'source':dataSource, 'entity': entity, 'layer':'conformed', 'runStatus': InitialRunStatus, 'runStartTime': now, 'runEndTime': '',
                      'isException':False, 'exceptionMessage':'', 'logAnalyticsId':'','numBatches':-1, 'totalInputRows':-1, 'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1}
    
    try: 
      
        catalog = m.get_catalog(spark,"conformed")
        database = entity_metadata['conformedSchema']
        table = entity_metadata['conformedTable']

        query = (f"CREATE DATABASE if not exists {catalog}.{database}")
        spark.sql(query)
    
        #Check if there a curent execution of a load for the same source, entity and layer
        runningJobId = get_running_load(spark, dataSource, entity, 'conformed')
        if(runningJobId):
          #Update the status and wait for the running one to finish (with a timeout)
          loadStatusDict.update({'runStatus':'SKIPPED', 'runEndTime': now, 
                                   'numBatches':-1, 'totalInputRows':-1,
                                   'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
          wait_for_running_load(spark, runningJobId)

        else:
          #Save the running status:
          df_LoadStatus = spark.createDataFrame([loadStatusDict])
          logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
          save_loadstatus(spark, logger, df_LoadStatus)
        
          landing_uri = build_datalake_path(landing_config, entity_metadata["landingPath"])    
          logger.debug(f'{{"logTitle":"{logTitle}", "landing path":"{landing_uri}"}}')

          conformed_uri = build_datalake_path(conformed_config, entity_metadata["conformedPath"])
          logger.debug(f'{{"logTitle":"{logTitle}", "conformedPath":"{conformed_uri}"}}')

          logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"conformed", "entity":"{entity}"}}')
          df_landing = read_landing(spark, logger, dbutils, landing_config, conformed_config, entity_metadata, mode)

          df_with_metadata = add_metadata_columns(df_landing, entity_metadata['keyColumns'])

          df_with_date_partitions = add_date_partition_columns(df_with_metadata, entity_metadata['conformedPartitionColumns'])

          df_transformed = apply_transformations(logger, df_with_date_partitions, "conformed", entity_metadata)

          df_checked = apply_dq_checks(logger, df_transformed, "conformed", entity_metadata)
        
          df_checked = df_checked.withColumn('loadId', lit(load_id))
          streaming_query = load_entity(logger, df_checked, conformed_config, entity_metadata, mode)
        
          if(entity_metadata['continuous_process']  and mode == 'incremental'):
                nInputRowsTotal = 0
                nBatches = 0
                lastBatchId = -1
                rowsPassed = 0
                rowsFailed = 0
                while(True):
                    queryProgress = streaming_query.recentProgress
                    metrics_table = f"_tmp_{dataSource}_{entity}"
                    metricsTableExists = spark.catalog.tableExists(f"{metrics_table}")
                    if(len(queryProgress) > 0 and metricsTableExists):
                        currentBatchId = int(np.nanmax([rp['batchId'] for rp in queryProgress]))
                        nInputRowsTotal += int(math.fsum([rp['numInputRows'] for rp in queryProgress]))
                        
                        if(currentBatchId > lastBatchId and nInputRowsTotal > 0):
                            lastBatchId = currentBatchId
                            nBatches += len(queryProgress)
                            
                            #display(spark.sql(f"SELECT * FROM {metrics_table}")) #Debugging
                            metrics_df = spark.sql(f"SELECT dqCheck, SUM(rowCount) AS rows FROM {metrics_table} GROUP BY dqCheck")
                            metrics_df.cache()
                            rowsPassed = metrics_df.where("dqCheck").select("rows").limit(1).collect()[0][0]
                            rowsFailed = metrics_df.where("NOT dqCheck").select("rows").limit(1).collect()[0][0]
                            metrics_df.unpersist()
                            spark.sql(f"DROP TABLE IF EXISTS {metrics_table}")

                            save_DQMetrics(spark, logger, load_id)
                            
                            now = datetime.now()
                            logger.info(f'{{"logTitle":"{logTitle}", "state":"success", "process":"conformed", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}","rowsPassed":"{rowsPassed}", "rowsFailed":"{rowsFailed}"}}}}')
                            loadStatusDict.update({'runStatus':'PASS', 'runEndTime': now, 
                                             'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                             'rowsPassedDQChecks': rowsPassed, 'rowsFailedDQChecks': rowsFailed})
                    
          else:

              streaming_query.awaitTermination()

              query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{conformed_uri}/Output'")
              spark.sql(query)

              queryProgress = streaming_query.recentProgress
              nBatches = len(queryProgress)
              nInputRowsTotal = int(math.fsum([rp['numInputRows'] for rp in queryProgress]))

              if(nInputRowsTotal > 0):       
                  metrics_table = f"_tmp_{dataSource}_{entity}"
                  display(spark.sql(f"SELECT * FROM {metrics_table}")) #Debugging
                  metrics_df = spark.sql(f"SELECT dqCheck, SUM(rowCount) AS rows FROM {metrics_table} GROUP BY dqCheck")
                  metrics_df.cache()
                  rowsPassed = metrics_df.where("dqCheck").select("rows").limit(1).collect()[0][0]
                  rowsFailed = metrics_df.where("NOT dqCheck").select("rows").limit(1).collect()[0][0]
                  metrics_df.unpersist()
                  spark.sql(f"DROP TABLE IF EXISTS {metrics_table}")

                  save_DQMetrics(spark, logger, load_id)
              else:
                  rowsPassed = 0
                  rowsFailed = 0

              now = datetime.now()
              logger.info(f'{{"logTitle":"{logTitle}", "state":"success", "process":"conformed", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}","rowsPassed":"{rowsPassed}", "rowsFailed":"{rowsFailed}"}}}}')
              loadStatusDict.update({'runStatus':'PASS', 'runEndTime': now, 
                                     'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                     'rowsPassedDQChecks': rowsPassed, 'rowsFailedDQChecks': rowsFailed})

    except Exception as e: 
        print(e)

        now = datetime.now()
        logger.error(f'{{"logTitle":"{logTitle}", "state":"failure", "process":"conformed", "entity":"{entity}", "exceptionMessage":"{str(e)}"}}')
        loadStatusDict.update({'runStatus':'FAIL', 'runEndTime': now, 
                               'isException':True, 'exceptionMessage':str(e),
                               'numBatches':-1, 'totalInputRows':-1,
                               'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
            

    df_LoadStatus = spark.createDataFrame([loadStatusDict])
    logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
    save_loadstatus(spark, logger, df_LoadStatus)
    logger.debug(f'{{"process":"conformed", "state":"save", "entity":"load status"}}')
    status = get_TableLoadStatus(spark, logger, load_id)

    return status