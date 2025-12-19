import sys
import json
from datetime import date, timedelta, datetime, time
import os
from pyspark.sql.functions import col
from fde.etlframework.Common.Access_Utils import *
import fde.etlframework.Metastore.Metastore_Functions as m


def extract_file_entity(spark, logger, dbutils, landing_config, entity_config, mode="incremental"):
    spark.conf.set("spark.sql.files.ignoreCorruptFiles","true")
    source_uri = build_source_path(entity_config)
    landing_uri = build_datalake_path(landing_config, entity_config["landingPath"]) 
    checkpoint_base_path = landing_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
        
    if mode == "total":
        dbutils.fs.rm(landing_uri, True)
        dbutils.fs.rm(checkpoint, True)
        logger.debug(f'{{"process":"extractionUtils", "function":"extract_file_entity", "state":"remove", "entity":"data & checkpoint paths"}}')

    
    df = spark.readStream \
        .format("cloudFiles") \
        .options(**entity_config["sourceReadOptions"]) \
        .option("cloudFiles.format", entity_config["sourceFormat"]) \
        .option("cloudFiles.schemaLocation", checkpoint)

    if (entity_config['useNotifications']):
        logger.debug(f'{{"process":"extractionUtils", "function":"extract_file_entity", "state":"configure"}}')

        queue_name = entity_config['sourceReadOptions']['queueName']
        client_id = dbutils.secrets.get("domain-key-vault","ENTDATA-SPN-CLIENTID")
        service_credential = dbutils.secrets.get("domain-key-vault","ENTDATA-SPN-SECRET")
        tenant_id = dbutils.secrets.get("domain-key-vault","TENANTID")
        connection_string = dbutils.secrets.get("domain-key-vault","LANDING-QUEUE-SAS")
        
        df = df \
            .option("cloudFiles.useNotifications","true") \
            .option("cloudFiles.clientId",client_id) \
            .option("cloudFiles.clientSecret",service_credential) \
            .option("cloudFiles.connectionString",connection_string) \
            .option("cloudFiles.tenantId",tenant_id) \
            .option("cloudFiles.queueName", queue_name)
    else:
        logger.debug(f'{{"process":"extractionUtils", "function":"extract_file_entity", "state":"configure", "entity":"autoloader directory listing mode"}}')

        df = df \
            .option("cloudFiles.useNotifications","false")

    if (mode == "total"):
        logger.debug(f'{{"process":"extractionUtils", "function":"extract_file_entity", "state":"include", "entity":"existing files"}}')
        
        df = df \
            .option("cloudFiles.includeExistingFiles","true")
    else:
        logger.debug(f'{{"process":"extractionUtils", "function":"extract_file_entity", "state":"extract", "entity":"new files"}}')

        df = df \
            .option("cloudFiles.includeExistingFiles","false")
    
    return df.load(source_uri)



def read_landing(spark, logger, dbutils, landing_config, conformed_config, entity_config, mode="incremental"):
    landing_uri = build_datalake_path(landing_config, entity_config["landingPath"])
    conformed_uri = build_datalake_path(conformed_config, entity_config["conformedPath"])
    checkpoint_base_path = conformed_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
    
    catalog = m.get_catalog(spark,"conformed")
    database = entity_config['conformedSchema']
    table = entity_config['conformedTable']
    table_fqdn = f'{catalog}.{database}.{table}'
    
    if (mode == "total") & spark.catalog.tableExists(table_fqdn):
        spark.sql(f"TRUNCATE TABLE {table_fqdn}")
        dbutils.fs.rm(checkpoint, True)
        logger.debug(f'{{"process":"extractionUtils", "function":"read_landing", "state":"remove", "entity":"data & checkpoint paths"}}')

    
    df = spark.readStream \
        .format("cloudFiles") \
        .option("cloudFiles.format", entity_config["landingFormat"]) \
        .option("cloudFiles.schemaLocation", checkpoint) \
        .option("rescuedDataColumn", "_rescued_data_conformed") #To avoid conflict with raw _rescued_data


    if (mode == "total"):
        df = df \
            .option("cloudFiles.includeExistingFiles","true")
    else:
        df = df \
            .option("cloudFiles.includeExistingFiles","false")
    

    return df.load(landing_uri)        


def read_conformed(spark, logger, dbutils, conformed_config, enriched_config, entity_config, mode="incremental"):

    conformed_uri = build_datalake_path(conformed_config, entity_config["conformedPath"]).strip("/") + "/Output/"  
    conformed_catalog = m.get_catalog(spark,"conformed")
    conformed_schema = entity_config['conformedSchema']
    conformed_table = entity_config['conformedTable']
    
    enriched_uri = build_datalake_path(enriched_config, entity_config["enrichedPath"])
    checkpoint_base_path = enriched_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
    catalog = m.get_catalog(spark,"enriched")
    database = entity_config['enrichedSchema']
    table = entity_config['enrichedTable']
    table_fqdn = f'{catalog}.{database}.{table}'
    
    if (mode == "total") & spark.catalog.tableExists(table_fqdn):
        spark.sql(f"TRUNCATE TABLE {table_fqdn}")
        dbutils.fs.rm(checkpoint, True)
        logger.debug(f'{{"process":"extractionUtils", "function":"read_conformed", "state":"remove", "entity":"data & checkpoint paths"}}')


    # Should we use change data feed to only read new rows => Option should be enabled on conformed table
    # https://learn.microsoft.com/en-us/azure/databricks/delta/delta-change-data-feed#python
    # https://learn.microsoft.com/en-us/azure/databricks/delta/delta-change-data-feed#change-data-event-schema
    #return spark.readStream \
    #    .format("delta") \
    #    .option("readChangeFeed", "true") \
    #    .load(conformed_uri) \
    #    .where("_change_type = 'insert'")
    #    .drop('_change_type').drop('_commit_version').drop('_commit_timestamp') 
    
    return spark.readStream \
        .format("delta") \
        .option("ignoreChanges", "true") \
        .table(f'{conformed_catalog}.{conformed_schema}.{conformed_table}')
        


def read_enriched(spark, logger, dbutils, enriched_config, curated_config, entity_config, dependency_config, mode="incremental"):

    enriched_uri = build_datalake_path(enriched_config, dependency_config["enrichedPath"])
    enriched_catalog = m.get_catalog(spark,"enriched")
    enriched_schema = dependency_config['enrichedSchema']
    enriched_table = dependency_config['enrichedTable']
    
    curated_uri = build_datalake_path(curated_config, entity_config["path"])
    checkpoint_base_path = curated_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
    catalog = m.get_catalog(spark,"curated")
    database = entity_config['schema']
    table = entity_config['table']
    table_fqdn = f'{catalog}.{database}.{table}'
    
    if (mode == "total") & spark.catalog.tableExists(table_fqdn):
        spark.sql(f"TRUNCATE TABLE {table_fqdn}")
        dbutils.fs.rm(checkpoint, True)
        logger.debug(f'{{"process":"extractionUtils", "function":"read_enriched", "state":"remove", "entity":"data & checkpoint paths"}}')


    return spark.readStream \
        .format("delta") \
        .option("ignoreChanges", "true") \
        .table(f'{enriched_catalog}.{enriched_schema}.{enriched_table}')

def read_curated(spark, logger, dbutils, curated_config, entity_config, dependency_config, mode="incremental"):

    source_uri = build_datalake_path(curated_config, dependency_config["path"])
    catalog = m.get_catalog(spark,"curated")
    schema = dependency_config['schema']
    table = dependency_config['table']
    
    curated_uri = build_datalake_path(curated_config, entity_config["path"])
    checkpoint_base_path = curated_uri.rstrip('/')
    checkpoint = f'{checkpoint_base_path}.checkpoint'
    
    if mode == "total":
        e_catalog = m.get_catalog(spark,"curated")
        e_database = entity_config['schema']
        e_table = entity_config['table']
        spark.sql(f"TRUNCATE TABLE if exists {e_catalog}.{e_database}.{e_table}")
        dbutils.fs.rm(checkpoint, True)
        logger.debug(f'{{"process":"extractionUtils", "function":"read_curated", "state":"remove", "entity":"data & checkpoint paths"}}')

    return spark.readStream \
        .format("delta") \
        .option("ignoreChanges", "true") \
        .table(f'{catalog}.{schema}.{table}')