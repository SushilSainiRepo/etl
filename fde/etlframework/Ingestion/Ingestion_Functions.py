from os import path
from pyspark.sql.functions import *
from datetime import date, timedelta, datetime, time
from collections import Counter
import os.path
from fde.etlframework.Common.Extraction_Utils import *
from fde.etlframework.Common.Load_Utils import *
from fde.etlframework.Common.Transformation_Utils import *
from fde.etlframework.Audit.Audit_Functions import *
import fde.etlframework.Metastore.Metastore_Functions as m
import uuid
import math
import numpy as np

def extract_entity(spark, logger, dbutils, dataSource, entity, landing_config, entity_metadata, mode):

    logTitle = "Ingestion_Functions_Extract_Entity"
    
    status = {}
    loadStatusDict = {}
    
    
    logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"ingestion", "entity":"{entity}", "dataSource":"{dataSource}"}}')
    now = datetime.now()
    load_id = str(uuid.uuid4())
    
    InitialRunStatus = 'Continuously Processing' if(entity_metadata['continuous_process']  and mode == 'incremental') else 'Starting'
    
    loadStatusDict = {'loadId':load_id, 'source':dataSource, 'entity': entity, 'layer':'landing', 'runStatus': InitialRunStatus, 'runStartTime': now, 'runEndTime': '',
                      'isException':False, 'exceptionMessage':'', 'logAnalyticsId':'','numBatches':-1, 'totalInputRows':-1, 'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1}
    if(entity_metadata["sourcePath"]): 
        try: 
      
            #Check if there a curent execution of a load for the same source, entity and layer
            runningJobId = get_running_load(spark, dataSource, entity, 'landing')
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

                landing_path = build_datalake_path(landing_config, entity_metadata["landingPath"])
                logger.debug(f'{{"logTitle":"{logTitle}", "landingPath":"{landing_path}"}}')
                
                
                
                logger.info(f'{{"logTitle":"{logTitle}", "state":"start", "process":"ingestion", "entity":"{entity}"}}')
                    
                df_source = extract_file_entity(spark, logger, dbutils, landing_config, entity_metadata, mode)
                

                df_source_with_metadata = add_metadata_columns(df_source, entity_metadata['keyColumns'])

                df_source_with_date_partitions = add_date_partition_columns(df_source_with_metadata, entity_metadata['landingPartitionColumns'])

                streaming_query = load_entity(logger, df_source_with_date_partitions, landing_config, entity_metadata, mode)
                
                if(entity_metadata['continuous_process']  and mode == 'incremental'):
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
                                
                                print(queryProgress)
 
                                now = datetime.now()
                                #Update the InputRows and nBatches
                                logger.info(f'{{"logTitle":"{logTitle}", "state":"success", "process":"ingestion", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}"}}}}')
                                loadStatusDict.update({'runEndTime': now, 
                                                      'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                                      'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
                                df_LoadStatus = spark.createDataFrame([loadStatusDict])
                                logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
                                save_loadstatus(spark, logger, df_LoadStatus)
                                logger.info(f'{{"process":"ingestion", "state":"save", "entity":"load status"}}')
                                status = get_TableLoadStatus(spark, logger, load_id)

                    
                else:    

                    streaming_query.awaitTermination()

                    #query = (f"CREATE TABLE if not exists {RAW_DATABASE}.{table} USING DELTA LOCATION '{deltaFilePath}'")
                    #spark.sql(query)

                    queryProgress = streaming_query.recentProgress
                    nBatches = len(queryProgress)
                    nInputRowsTotal = int(math.fsum([rp['numInputRows'] for rp in queryProgress]))

                    now = datetime.now()
                    logger.debug(f'{{"logTitle":"{logTitle}", "state":"success", "process":"ingestion", "entity":"{entity}", "metadata": {{"batches":"{nBatches}","total input rows":"{nInputRowsTotal}"}}}}')
                    loadStatusDict.update({'runStatus':'PASS', 'runEndTime': now, 
                                          'numBatches':nBatches, 'totalInputRows':nInputRowsTotal,
                                          'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})

        except Exception as e: 
            
            now = datetime.now()
            logger.error(f'{{"logTitle":"{logTitle}", "state":"failure", "process":"ingestion", "entity":"{entity}", "exceptionMessage":"{str(e)}"}}')
            loadStatusDict.update({'runStatus':'FAIL', 'runEndTime': now, 
                                    'isException':True, 'exceptionMessage':str(e),
                                    'numBatches':-1, 'totalInputRows':-1,
                                    'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
              
    else:
        logger.info(f'{{"logTitle":"{logTitle}", "state":"skipped", "process":"ingestion", "entity":"{entity}", "message": "No source is defined."}}')
        loadStatusDict.update({'runStatus':'SKIPPED', 'runEndTime': now, 
                                   'numBatches':-1, 'totalInputRows':-1,
                                   'rowsPassedDQChecks': -1, 'rowsFailedDQChecks': -1})
        
    df_LoadStatus = spark.createDataFrame([loadStatusDict])
    logger.debug(f'{{"df_load_status":"{df_LoadStatus}"}}')
    save_loadstatus(spark, logger, df_LoadStatus)
    logger.debug(f'{{"process":"ingestion", "state":"save", "entity":"load status"}}')
    status = get_TableLoadStatus(spark, logger, load_id)

    return status