'''Module with functions for tracking the ETL executions'''
import time
import pyspark.sql.functions as f
import delta.tables as dt
import fde.etlframework.Metastore.Metastore_Functions as m
import numpy as np

def commit_loadstatus(spark, logger, df_load_status):
    catalog = m.get_metadata_catalog(spark)
    delta_load_status = dt.DeltaTable.forName(spark, f"{catalog}.ingestion.Processing")
    logger.debug(f'{{"process":"audit", "state":"load", "function":"save_loadstatus", "status":"{delta_load_status}"}}')
    delta_load_status.alias('existing') \
    .merge(
        df_load_status.alias('updates'),
        'existing.loadId = updates.loadId'
    ) \
    .whenMatchedUpdate(set =
        {
        "runStatus": "updates.runStatus",
        "runEndTime": "updates.runEndTime",
        "numBatches": "updates.numBatches",
        "totalInputRows": "updates.totalInputRows",
        "rowsPassedDQChecks": "updates.rowsPassedDQChecks",
        "rowsFailedDQChecks": "updates.rowsFailedDQChecks"
        }
    ) \
    .whenNotMatchedInsert(values = 
        {
        "loadId": "updates.loadId",
        "source": "updates.source",
        "entity": "updates.entity",
        "layer": "updates.layer",
        "runStatus": "updates.runStatus",
        "runStartTime": "updates.runStartTime",
        "runEndTime": "updates.runEndTime",
        "isException": "updates.isException",
        "exceptionMessage": "updates.exceptionMessage",
        "logAnalyticsId": "updates.logAnalyticsId",
        "numBatches": "updates.numBatches",
        "totalInputRows": "updates.totalInputRows",
        "rowsPassedDQChecks": "updates.rowsPassedDQChecks",
        "rowsFailedDQChecks": "updates.rowsFailedDQChecks"
        }
    ) \
    .execute()
    
def save_loadstatus(spark, logger, df_load_status, waitingsec=60, n_trials = 5):
    trials = np.arange(0, n_trials).tolist()
    for i in trials:
        try:
            commit_loadstatus(spark, logger, df_load_status)    
        except Exception:
            # If there's a concurrent commit saving the loadstatus, wait and retry.
            waitingsec = waitingsec + i*10
            time.sleep(waitingsec)
            commit_loadstatus(spark, logger, df_load_status)
        
def commit_DQMetrics(spark, logger, load_id):
    catalog = m.get_metadata_catalog(spark)
    deltaDQ = dt.DeltaTable.forName(spark, f"{catalog}.ingestion.DataQuality")
    
    df = spark.sql(f'''select * from {catalog}.ingestion.DQChecks''').where(f'''loadId="{load_id}"''')
    groupByCols = ['loadId', 'totalInputRows', 'epochId']
    cols = df.columns
    [cols.remove(c) for c in groupByCols]
    if(len(cols) > 0):
        # Dataframe.melt is not supported in every Spark version
        #df = df.melt(ids=['loadId', 'totalInputRows'], values=cols, variableColumnName = "dqRule", valueColumnName = "passedRows")
        
        # UNPIVOT COLUMNS TO ROWS:
        # Filter dtypes and split into column names and type description
        by = ['loadId', 'totalInputRows']
        cols, dtypes = zip(*((c, t) for (c, t) in df.dtypes if c not in by))
         # Create and explode an array of (column_name, column_value) structs
        kvs = f.explode(f.array([f.struct(f.lit(c).alias("dqRule"), f.col(c).alias("passedRows")) for c in cols])).alias("kvs")
        
        df = df.select(by + [kvs]).select(by + ["kvs.dqRule", "kvs.passedRows"])           

        df = df.groupBy('loadId', 'dqRule') \
            .agg(f.sum('totalInputRows').alias('totalInputRows') \
                 , f.sum('passedRows').alias('rowsPassedDQCheck'))

        logger.debug(f'{{"process":"audit","state":"load", "function":"commit_dqRule", "status":"Commited"}}')

        deltaDQ.alias('existing') \
        .merge(
            df.alias('updates'),
            "existing.loadId = updates.loadId AND \
            existing.dqRule = updates.dqRule"
        ) \
        .whenMatchedUpdate(set =
            {
            "totalInputRows": "updates.totalInputRows",
            "rowsPassedDQCheck": "updates.rowsPassedDQCheck"
            }
        ) \
        .whenNotMatchedInsert(values = 
            {
            "loadId": "updates.loadId",
            "dqRule": "updates.dqRule",
            "totalInputRows": "updates.totalInputRows",
            "rowsPassedDQCheck": "updates.rowsPassedDQCheck"
            }
        ) \
        .execute()
            
def save_DQMetrics(spark, logger, load_id, waitingsec=60):
    #df_dqStatus = spark.createDataFrame([df_dqStatus])
    try:
        commit_DQMetrics(spark, logger, load_id)
    except:
        # If there's a concurrent commit saving the loadstatus, wait and retry 
        time.sleep(waitingsec)
        commit_DQMetrics(spark, logger, load_id)

def get_load_status_by_run_date_sql(spark, start_date, end_date):
    '''Query the metadata table to return runs between 
    start_date and end_date'''
    catalog = m.get_metadata_catalog(spark)
    sql = (f"SELECT * from {catalog}.ingestion.Processing " +
           f"WHERE runStartTime >='{start_date}' and runEndTime <='{end_date}'")
    return sql


def get_TableLoadStatus(spark, logger, load_id):
    catalog = m.get_metadata_catalog(spark)
    table_status = (spark.read.table(f'{catalog}.ingestion.Processing')
                    .where(f.col('loadId')==f.lit(load_id)).first())
    logger.debug(f'{{"process":"audit","state":"read", "function":"get_TableLoadStatus", "status":"{table_status}"}}')
    return table_status.asDict()
  
  
def get_running_load(spark, source, entity, layer):
    catalog = m.get_metadata_catalog(spark)
    load_id = None
    
    running_jobs = (spark.read.table(f'{catalog}.ingestion.Processing')
                         .where(f.col('source')==f.lit(source))
                         .where(f.col('entity')==f.lit(entity))
                         .where(f.col('layer')==f.lit(layer))
                         .where(f.col('runStatus')==f.lit("Starting"))
                         .select("loadId")).collect()
    
    assert len(running_jobs) <= 1, f'There are more than one running job for {source}.{entity}.{layer}'
    
    if len(running_jobs)>0:
      load_id = running_jobs[0]['loadId']
    
    return load_id
  
def wait_for_running_load(spark, load_id, timeoutsec=1800):
    catalog = m.get_metadata_catalog(spark)
    start_time = time.time()
    
    while True:
        status = (spark.read.table(f'{catalog}.ingestion.Processing')
              .where(f.col('loadId')==f.lit(load_id))
              .select("runStatus")
              .first())['runStatus']

        if status == "PASS":
            break
        if status == "FAIL":
            raise Exception(f"Load {load_id} failed")
        if time.time() - start_time > timeoutsec:
            raise TimeoutError(f"Timeout reached while waiting for running job {load_id}")

        time.sleep(60)
