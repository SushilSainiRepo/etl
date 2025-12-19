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


def load_enriched(spark, logger, dbutils, dataSource, entity, conformed_config, enriched_config, entity_metadata, mode):

    logTitle = "Enriched_Functions_Load_Enriched"
    
    status = {}
    loadStatusDict = {}
    
    logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"enriched", "entity":"{entity}", "dataSource":"conformed"}}')
    now = datetime.now()
    load_id = str(uuid.uuid4())
    
    InitialRunStatus = 'Continuously Processing' if(entity_metadata['continuous_process']  and mode == 'incremental') else 'Starting'
    
    loadStatusDict = {'loadId':load_id, 'source':dataSource, 'entity': entity, 'layer':'enriched', 'runStatus': InitialRunStatus, 'runStartTime': now, 'runEndTime': '',
                      'isException':False, 'exceptionMessage':'', 'logAnalyticsId':'','numBatches':-1, 'totalInputRows':-1, 'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1}
    
    try: 
        catalog = m.get_catalog(spark,"enriched")
        database = entity_metadata['enrichedSchema']
        table = entity_metadata['enrichedTable']

        query = (f"CREATE DATABASE if not exists {catalog}.{database}")
        spark.sql(query)
        #Check if there a curent execution of a load for the same source, entity and layer
        runningJobId = get_running_load(spark, dataSource, entity, 'enriched')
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

          conformed_uri = build_datalake_path(conformed_config, entity_metadata["conformedPath"])
          logger.debug(f'{{"logTitle":"{logTitle}", "conformedPath":"{conformed_uri}"}}')

          enriched_uri = build_datalake_path(enriched_config, entity_metadata["enrichedPath"])
          logger.debug(f'{{"logTitle":"{logTitle}", "enrichedPath":"{enriched_uri}"}}')

          logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"enriched", "entity":"{entity}"}}')
          df_landing = read_conformed(spark, logger, dbutils, conformed_config, enriched_config, entity_metadata, mode)        

          df_with_metadata = add_metadata_columns(df_landing, entity_metadata['keyColumns'])

          df_with_date_partitions = add_date_partition_columns(df_with_metadata, entity_metadata['enrichedPartitionColumns'])

          df_transformed = apply_transformations( logger, df_with_date_partitions, "enriched", entity_metadata)

          streaming_query = load_entity(logger, df_transformed, enriched_config, entity_metadata, mode)
            
          if(entity_metadata['continuous_process']  and mode == 'incremental'):
                    nInputRowsTotal = 0
                    nBatches = 0
                    lastBatchId = -1
                    queryProgress = streaming_query.recentProgress
                    while(True):  
                        if(len(queryProgress) > 0):
                            currentBatchId = int(np.nanmax([rp['batchId'] for rp in queryProgress]))
                            nInputRowsTotal += int(math.fsum([rp['numInputRows'] for rp in queryProgress]))
                            if(currentBatchId > lastBatchId and nInputRowsTotal > 0):
                                lastBatchId = currentBatchId
                                nBatches += len(queryProgress)
 
                                now = datetime.now()
                                #Update the InputRows and nBatches
                                loadStatusDict.update({'runEndTime': now, 
                                                      'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                                      'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
                                df_LoadStatus = spark.createDataFrame([loadStatusDict])
                                logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
                                save_loadstatus(spark, logger, df_LoadStatus)
                                logger.info(f'{{"logTitle":"{logTitle}", "state":"finished", "process":"transforming", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}"}}}}')
                                status = get_TableLoadStatus(spark, logger, load_id)
                        
          else:

              streaming_query.awaitTermination()

              query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{enriched_uri}'")
              spark.sql(query)

              queryProgress = streaming_query.recentProgress
              nBatches = len(queryProgress)
              nInputRowsTotal = int(math.fsum([rp['numInputRows'] for rp in queryProgress]))

              now = datetime.now()
              logger.info(f'{{"logTitle":"{logTitle}", "state":"finished", "process":"transforming", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}"}}}}')
              loadStatusDict.update({'runStatus':'PASS', 'runEndTime': now, 
                                     'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                     'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})

    except Exception as e: 
        
        now = datetime.now()
        logger.error(f'{{"logTitle":"{logTitle}", "state":"failed", "process":"enriched", "entity":"{entity}", "exceptionMessage":"{str(e)}"}}')
        loadStatusDict.update({'runStatus':'FAIL', 'runEndTime': now, 
                               'isException':True, 'exceptionMessage':str(e),
                               'numBatches':-1, 'totalInputRows':-1,
                               'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
            

    df_LoadStatus = spark.createDataFrame([loadStatusDict])
    logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
    save_loadstatus(spark, logger, df_LoadStatus)
    logger.debug(f'{{"process":"enriched", "state":"save", "entity":"load status"}}')
    status = get_TableLoadStatus(spark, logger, load_id)

    return status