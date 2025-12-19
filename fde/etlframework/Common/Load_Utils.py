from pyspark.sql.functions import *
from delta.tables import *
from fde.etlframework.Common.Access_Utils import *
from fde.etlframework.Common.Common_Utils import *
import fde.etlframework.Metastore.Metastore_Functions as m
from fde.etlframework.Audit.Audit_Functions import *

def load_landing_entity(logger, df, landing_config, entity_config, Mode):
    source = entity_config['source']
    entity = entity_config['entity']
    
    landing_uri = build_datalake_path(landing_config, entity_config["landingPath"]) 
    checkpoint_base_path = landing_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
    partition_cols = [p.lower() for p in entity_config['landingPartitionColumns']]

    if(entity_config['continuous_process']  and Mode == 'incremental'):
        triggerTime = entity_config['triggerTime']
        return df.writeStream \
                .format(entity_config[f'landingFormat']) \
                .outputMode("append") \
                .options(**entity_config[f'landingWriteOptions']) \
                .partitionBy(partition_cols) \
                .option("checkpointLocation", checkpoint) \
                .trigger(processingTime= triggerTime) \
                .queryName(f'ingestion_{source}_{entity}_landing') \
                .start(landing_uri)
    else:
        return df.writeStream \
                    .format(entity_config[f'landingFormat']) \
                    .outputMode("append") \
                    .options(**entity_config[f'landingWriteOptions']) \
                    .partitionBy(partition_cols) \
                    .option("checkpointLocation", checkpoint) \
                    .trigger(availableNow=True) \
                    .queryName(f'ingestion_{source}_{entity}_landing') \
                    .start(landing_uri)

def conformed_saveDQResults(df, epoch_id):
    spark = df.sparkSession    
    catalog = m.get_metadata_catalog(spark)

    cols = ['totalInputRows']
    df_dq = df.select('loadId'). \
                withColumn('totalInputRows', lit(True)). \
                withColumn('epochId', lit(epoch_id))


    df_dq.groupby('loadId', 'epochId') \
                .agg(*(
                        (sum(expr(f'''CASE WHEN {col} THEN 1 ELSE 0 END'''))).alias(col) for col in cols
                      )) \
                .write.mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(f'''{catalog}.ingestion.DQChecks''')

def conformed_foreach_batch(df, epoch_id):
    df.cache()
    metricsTable = df.select("_tmp_metricstable").limit(1).collect()[0][0]
    basePath = df.select("_tmp_basepath").limit(1).collect()[0][0]
    partitionCols = [pc for pc in (df.select("_tmp_partitions").limit(1).collect()[0][0]).split(',') if pc != '' ]

    if( 'allDqChecks' in df.columns):
        conformed_saveDQResults(df, epoch_id)     
        df.drop('allDqChecks')
        
    table = df.select("_tmp_table").limit(1).collect()[0][0]
    clean_df = df.drop("_tmp_metricstable").drop("_tmp_basepath") \
        .drop("_tmp_partitions").drop("_tmp_table").drop('loadId')
    
    output_df = clean_df.where("dqCheck")
    error_df = clean_df.where("NOT dqCheck")
    
    #Provide default values
    data = [{'dqCheck': True, 'rowCount': 0},
            {'dqCheck': False, 'rowCount': 0}]
    dataframe = df.sparkSession.createDataFrame(data)
    
    clean_df.groupBy("dqCheck").agg(count(lit("*")).alias("rowCount")) \
        .union(dataframe) \
        .groupBy("dqCheck").agg(sum("rowCount").alias("rowCount")) \
        .withColumn("epoch_id",lit(epoch_id)) \
        .write.mode("append").saveAsTable(metricsTable)

    clean_df.write \
        .mode("append") \
        .partitionBy(partitionCols) \
        .format("delta") \
        .save(basePath+"/Input/")
    
    deltaTable = get_or_create_delta_table(output_df.sparkSession, table, output_df.schema, partitionCols, basePath+"/Output/")
    
    output_df.write \
        .mode("append") \
        .partitionBy(partitionCols) \
        .format("delta") \
        .saveAsTable(table)

    error_df.write \
        .mode("append") \
        .partitionBy(partitionCols) \
        .format("delta") \
        .save(basePath+"/Error/")
    
    df.unpersist()
    pass

def load_conformed_entity(logger, df, conformed_config, entity_config, Mode):
    try:  
        source = entity_config['source']
        entity = entity_config['entity']
        #TODO: Build uris in library
        conformed_uri = build_datalake_path(conformed_config, entity_config["conformedPath"])
        checkpoint_base_path = conformed_uri.rstrip('/')
        checkpoint = f'{checkpoint_base_path}.checkpoint'
    
        temp_metricstable = f"_tmp_{source}_{entity}"
        partition_cols = ",".join(entity_config['conformedPartitionColumns']).lower()
        
        spark = df.sparkSession
        catalog = m.get_catalog(spark,"conformed")
        schema = entity_config['conformedSchema']
        table = entity_config['conformedTable']
        table_fqdn = f'{catalog}.{schema}.{table}'
        
        logger.debug(f'{{"process":"drop","entity":"{temp_metricstable}"}}')
        
        df.sparkSession.sql(f"DROP TABLE IF EXISTS {temp_metricstable}")
        
        logger.debug(f'{{"process":"add","entity":"metadata","destination":"dataframe"}}')
        
        df = df \
            .withColumn("_tmp_metricstable",lit(temp_metricstable)) \
            .withColumn("_tmp_basepath",lit(conformed_uri)) \
            .withColumn("_tmp_partitions",lit(partition_cols)) \
            .withColumn("_tmp_table",lit(table_fqdn))
        
        logger.debug(f'{{"process":"start","temp_metricstable":"{temp_metricstable}"}}')
        
        if(entity_config['continuous_process']  and Mode == 'incremental'):
            triggerTime=entity_config['triggerTime']
            return df.writeStream \
            .outputMode("append") \
            .option("checkpointLocation", checkpoint) \
            .queryName(f'ingestion_{source}_{entity}_conformed') \
            .foreachBatch(conformed_foreach_batch) \
            .trigger(processingTime=triggerTime) \
            .start() 
        else:
            return df.writeStream \
                .outputMode("append") \
                .option("checkpointLocation", checkpoint) \
                .trigger(availableNow=True) \
                .queryName(f'ingestion_{source}_{entity}_conformed') \
                .foreachBatch(conformed_foreach_batch) \
                .start()  
        
    except Exception as e: 
        print(e)

def delta_merge_foreach_batch(df, epoch_id):
    
    #Perform merge operation
    #TODO: Idempotent table writes
    #https://learn.microsoft.com/en-us/azure/databricks/delta/delta-streaming#--idempotent-table-writes-in-foreachbatch
    
    #We cache the dataframe as we are doing multiple extractions of config values
    df.cache()
    #Extract configuration values
    metricsTable = df.select("_tmp_metricstable").limit(1).collect()[0][0]
    basePath = df.select("_tmp_basePath").limit(1).collect()[0][0]
    pKeys = (df.select("_tmp_pKeys").limit(1).collect()[0][0]).split(',')
    partitionCols = [pc for pc in (df.select("_tmp_partitions").limit(1).collect()[0][0]).split(',') if pc != '' ]
    table = df.select("_tmp_table").limit(1).collect()[0][0]
    module = df.select("_tmp_module").limit(1).collect()[0][0]
    entity = df.select("_tmp_entity").limit(1).collect()[0][0]
    layer = df.select("_tmp_layer").limit(1).collect()[0][0]
    #Drop the temporal config values froṁ being writing as table columns
    clean_df = df.drop("_tmp_metricstable").drop("_tmp_basepath").drop("_tmp_partitions") \
        .drop("_tmp_table").drop("_tmp_pKeys").drop("_tmp_module").drop("_tmp_entity").drop("_tmp_layer")
    #Extract Module and entity to dynamic function load
    #Dynamic Load of functions to apply for each batch using Spark Batch API
    foreachBatch_func = load_module_function(module, entity, layer, transf_type="foreachbatch")
    merge_func = load_module_function(module, entity, layer, transf_type="merge")
    #Apply batch transformation
    transformed_df = foreachBatch_func(clean_df, pKeys)
    #Get or Create the delta table
    deltaTable = get_or_create_delta_table(transformed_df.sparkSession, table, transformed_df.schema, partitionCols, basePath)
    #Perform merge
    merge_func(transformed_df, deltaTable, pKeys)
    #Save commit history to metrics table
    deltaTable.history(1).write.mode("append").saveAsTable(metricsTable)
    #Uncache the dataframe
    df.unpersist()

    pass

def load_merge_entity(logger, df, layer_config, storage_uri, key_columns, temp_metricstable, partition_cols, matchExpr, queryName, table, module, entity, entity_config, Mode):
    
    layer = layer_config['layer']
    checkpoint_base_path = storage_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
    partition_cols_expr = ",".join(partition_cols).lower()
    pKeys = ",".join(key_columns)

    if((len(key_columns) > 0)):
        #If we have key Columns, we must perform the merge using those columns
        logger.debug(f'{{"process":"load","layer":"{layer}", "message":"key columns defined, merging on expr", "expr":"{matchExpr}"}}')
        #Clear the local metrics table if exists    
        df.sparkSession.sql(f"DROP TABLE IF EXISTS {temp_metricstable}")
        #Add necessary metadata as dataframe columns to extract in the foreachbatch
        #This is done as no additional parameters can be passed to the foreachbatch function
        df = df \
            .withColumn("_tmp_metricstable",lit(temp_metricstable)) \
            .withColumn("_tmp_basepath",lit(storage_uri)) \
            .withColumn("_tmp_pKeys",lit(pKeys)) \
            .withColumn("_tmp_partitions",lit(partition_cols_expr)) \
            .withColumn("_tmp_table",lit(table)) \
            .withColumn("_tmp_module",lit(module)) \
            .withColumn("_tmp_entity",lit(entity)) \
            .withColumn("_tmp_layer",lit(layer))

        logger.debug(f'{{"process":"start","entity":"{temp_metricstable}"}}')

        if(entity_config['continuous_process'] and Mode == 'incremental'):
            triggerTime=entity_config['triggerTime']
            return df.writeStream \
                .outputMode("append") \
                .option("checkpointLocation", checkpoint) \
                .trigger(processingTime=triggerTime) \
                .queryName(queryName) \
                .foreachBatch(delta_merge_foreach_batch) \
                .start()
        else:
            return df.writeStream \
                .outputMode("append") \
                .option("checkpointLocation", checkpoint) \
                .trigger(availableNow=True) \
                .queryName(queryName) \
                .foreachBatch(delta_merge_foreach_batch) \
                .start()
             
    else:
        #If we don't have key Columns, we cannot merge, we should work on append only mode
        logger.debug(f'{{"process":"load","layer":"{layer}", "message": "Key columns or existing data doesnt exist - output mode is append"}}')
        #Create the table if it doesn't exist
        deltatable = get_or_create_delta_table(df.sparkSession, table, df.schema, partition_cols, storage_uri)
        if(entity_config['continuous_process']  and Mode == 'incremental'):
            triggerTime=entity_config['triggerTime']
            query = df.writeStream \
            .format('delta') \
            .outputMode("append") \
            .partitionBy(partition_cols) \
            .option("checkpointLocation", checkpoint) \
            .trigger(processingTime=triggerTime) \
            .queryName(queryName) \
            .toTable(table)
        else:
            query = df.writeStream \
                .format('delta') \
                .outputMode("append") \
                .partitionBy(partition_cols) \
                .option("checkpointLocation", checkpoint) \
                .trigger(availableNow=True) \
                .queryName(queryName) \
                .toTable(table)
        
        return query
        
def load_enriched_entity(logger, df, layer_config, entity_config, Mode, continuous_process=False):
    try:  
        source = entity_config['source']
        entity = entity_config['entity']
        storage_uri = build_datalake_path(layer_config, entity_config["enrichedPath"])  
        temp_metricstable = f"_tmp_{source}_{entity}"
        partition_cols = [p.lower() for p in entity_config['enrichedPartitionColumns']]
        key_columns = entity_config['keyColumns']
        matchExpr = " AND ".join( (f'target.{c} = updates.{c}' for c in key_columns) )
        queryName = f'ingestion_{product}_{entity}_enriched'
        spark = df.sparkSession
        catalog = m.get_catalog(spark,"enriched")
        schema = entity_config['enrichedSchema']
        table = entity_config['enrichedTable']
        table_fqdn = f'{catalog}.{schema}.{table}'
        
        
        return load_merge_entity(logger, df, layer_config, storage_uri, key_columns, temp_metricstable, partition_cols, matchExpr, queryName, table_fqdn, source, entity, entity_config, Mode)
            
        
    except Exception as e: 
        print(e)
        
def load_curated_entity(logger, df, layer_config, entity_config, Mode):
    try:  
        product = entity_config['productName']
        entity = entity_config['entity']
        storage_uri = build_datalake_path(layer_config, entity_config["path"])  
        temp_metricstable = f"_tmp_{product}_{entity}"
        partition_cols = [p.lower() for p in entity_config['partitionColumns']]
        key_columns = entity_config['keyColumns']
        matchExpr = " AND ".join( (f'target.{c} = updates.{c}' for c in key_columns) )
        queryName = f'process_{product}_{entity}_curated'
        spark = df.sparkSession
        catalog = m.get_catalog(spark,"curated")
        schema = entity_config['schema']
        table = entity_config['table']
        table_fqdn = f'{catalog}.{schema}.{table}'
        
        return load_merge_entity(logger, df, layer_config, storage_uri, key_columns, temp_metricstable, partition_cols, matchExpr, queryName, table_fqdn, product, entity, entity_config, Mode)
        
    except Exception as e: 
        print(e)
        
def load_entity(logger, df, layer_config, entity_config, Mode):
    try:  
        layer = layer_config['layer']
        if "landing" in layer:
            return load_landing_entity(logger, df, layer_config, entity_config, Mode)
        elif layer == 'conformed': 
            return load_conformed_entity(logger, df, layer_config, entity_config, Mode)
        elif layer == 'enriched':
            return load_enriched_entity(logger, df, layer_config, entity_config, Mode)
        elif layer == 'curated':
            return load_curated_entity(logger, df, layer_config, entity_config, Mode)
        else:
            raise Exception(f"Layer {layer} not supported")
        
    except Exception as e: 
        print(e)
        
def get_or_create_delta_table(sparkSession, tableName, schema, partitionCols, basePath):
    if(not(sparkSession.catalog.tableExists(tableName))):
        return DeltaTable.create(sparkSession) \
                .tableName(tableName) \
                .addColumns(schema) \
                .partitionedBy(partitionCols) \
                .location(basePath) \
                .execute()
    else:
        return DeltaTable.forName(sparkSession, tableName)
