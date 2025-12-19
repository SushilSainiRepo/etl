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
import time
import numpy as np


def load_curated(spark, logger, dbutils, dataProduct, entity, enriched_config, curated_config, entity_metadata, d_depen_enriched, d_depen_curated, mode):

    logTitle = "Curated_Functions_Load_Curated"
    
    assert (len(d_depen_enriched)+len(d_depen_curated))==1, "Currently only one direct dependency is supported"
    
    status = {}
    loadStatusDict = {}
    
    logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"curated", "entity":"{entity}", "dataSource":"enriched"}}')
    now = datetime.now()
    load_id = str(uuid.uuid4())
    
    InitialRunStatus = 'Continuously Processing' if(entity_metadata['continuous_process']  and mode == 'incremental') else 'Starting'
    #TODO: Update audit with data product
    loadStatusDict = {'loadId':load_id, 'source':dataProduct, 'entity': entity, 'layer':'curated', 'runStatus': InitialRunStatus, 'runStartTime': now, 'runEndTime': '',
                      'isException':False, 'exceptionMessage':'', 'logAnalyticsId':'','numBatches':-1, 'totalInputRows':-1, 'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1}
    
    try: 
    
        #Check if there a curent execution of a load for the same source, entity and layer
        runningJobId = get_running_load(spark, dataProduct, entity, 'curated')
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

          #Pick the currently single direct dependency
          if(len(d_depen_enriched)==1):
              source_layer = 'enriched'
              dependecy_metadata = d_depen_enriched[0]
              logger.debug(f'{{"logTitle":"{logTitle}", "sourceMetadata":"{dependecy_metadata}"}}')
              dependency_uri = build_datalake_path(enriched_config, dependecy_metadata["enrichedPath"])
              logger.debug(f'{{"logTitle":"{logTitle}", "source enriched path":"{dependency_uri}"}}')
          elif(len(d_depen_curated)==1):
              source_layer = 'curated'
              dependecy_metadata = d_depen_curated[0]
              dependency_uri = build_datalake_path(curated_config, dependecy_metadata["path"])
              logger.debug(f'{{"logTitle":"{logTitle}", "source curated path":"{dependency_uri}"}}')
          else:
              raise Exception("Currently only one direct dependency is supported")

          curated_uri = build_datalake_path(curated_config, entity_metadata["path"])
          logger.debug(f'{{"logTitle":"{logTitle}", "curated path":"{curated_uri}"}}')

      
          logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"curated", "entity":"{entity}"}}')

          if(source_layer == 'enriched'):
              df_source = read_enriched(spark, logger, dbutils, enriched_config, curated_config, entity_metadata, dependecy_metadata, mode)        
          elif():
              df_source = read_curated(spark, logger, dbutils, curated_config, entity_metadata, dependecy_metadata, mode) 
          else:
              raise Exception("Supported source layers: Enriched and Curated")

          df_transformed = apply_transformations( logger, df_source, "curated", entity_metadata)

          # input_file_name does not support more than one sources.
          #df_with_metadata = add_metadata_columns(df_transformed, entity_metadata['keyColumns'])

          df_with_date_partitions = add_date_partition_columns(df_transformed, entity_metadata['partitionColumns'])
          catalog = m.get_catalog(spark,"curated")
          database = entity_metadata['schema']
          table = entity_metadata['table']
          query = (f"CREATE DATABASE if not exists {catalog}.{database}")
          spark.sql(query)

          streaming_query = load_entity(logger, df_with_date_partitions, curated_config, entity_metadata, mode)
        
          if(entity_metadata['continuous_process']  and mode == 'incremental'):
                # query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{curated_uri}'")
                # spark.sql(query)
                nInputRowsTotal = 0
                nBatches = 0
                lastBatchId = -1
                while(True):
                    queryProgress = streaming_query.recentProgress

                    if(len(queryProgress) > 0):
                        currentBatchId = int(np.nanmax([rp['batchId'] for rp in queryProgress]))
                        nInputRowsTotal += int(math.fsum([rp['numInputRows'] for rp in queryProgress]))
                        if(currentBatchId > lastBatchId and nInputRowsTotal > 0):
                            lastBatchId = currentBatchId
                            nBatches += len(queryProgress)

                            now = datetime.now()
                            #Update the InputRows and nBatches
                            logger.info(f'{{"logTitle":"{logTitle}", "state":"success", "process":"curated", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}"}}}}')
                            loadStatusDict.update({'runEndTime': now, 
                                                  'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                                  'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
                            df_LoadStatus = spark.createDataFrame([loadStatusDict])
                            logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
                            save_loadstatus(spark, logger, df_LoadStatus)
                            status = get_TableLoadStatus(spark, logger, load_id)
          else:
              streaming_query.awaitTermination()

              # query = (f"CREATE TABLE if not exists {catalog}.{database}.{table} USING DELTA LOCATION '{curated_uri}'")
              # spark.sql(query)

              queryProgress = streaming_query.recentProgress
              nBatches = len(queryProgress)
              nInputRowsTotal = int(math.fsum([rp['numInputRows'] for rp in queryProgress]))

              now = datetime.now()
              logger.info(f'{{"logTitle":"{logTitle}", "state":"success", "process":"curated", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}"}}}}')
              loadStatusDict.update({'runStatus':'PASS', 'runEndTime': now, 
                                     'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                     'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})

    except Exception as e: 

          now = datetime.now()
          logger.error(f'{{"logTitle":"{logTitle}", "state":"failure", "process":"processing", "entity":"{entity}", "dataProduct":"{dataProduct}","exceptionMessage":"{str(e)}"}}')
          loadStatusDict.update({'runStatus':'FAIL', 'runEndTime': now, 
                                 'isException':True, 'exceptionMessage':str(e),
                                 'numBatches':-1, 'totalInputRows':-1,
                                 'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})

    df_LoadStatus = spark.createDataFrame([loadStatusDict])
    logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
    save_loadstatus(spark, logger, df_LoadStatus)
    logger.debug(f'{{"process":"curated", "state":"save", "entity":"load status"}}')
    status = get_TableLoadStatus(spark, logger, load_id)

    return status