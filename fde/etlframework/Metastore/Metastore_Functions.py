from pyspark.sql.functions import col,lit

def get_catalog(spark, layer):
    if layer == "curated":
        suffix = "dataproducts"
    else:
        suffix = layer
    try:
        env = spark.conf.get("fde.ingestionframework.environment")
        domain = spark.conf.get("fde.ingestionframework.domain")
    except Exception as ex: #java.util.NoSuchElementException
        raise KeyError("Properties `fde.ingestionframework.environment` "+
                        "and `fde.ingestionframework.domain` must be provided"+
                        " to access the proper catalog") from ex
    return f"{env}_{domain}_{suffix}"

def get_metadata_catalog(spark):
    return get_catalog(spark, "metadata")

def get_test_catalog(spark):
    return "hive_metastore"

def get_datalake_metadata(spark, layer):
    catalog = get_metadata_catalog(spark)
    df_metadata = spark.read.table(f"{catalog}.ingestion.Datalake").where(f"layer='{layer}'").collect()
    assert(len(df_metadata)==1)
    return df_metadata[0]
  
def get_datasource_entities_metadata(spark, datasource):
    catalog = get_metadata_catalog(spark)
    df_metadata = spark.read.table(f"{catalog}.ingestion.Ingestion").where(f"source='{datasource}'").collect()
    return df_metadata

def get_entity_metadata(spark, datasource, entity):
    catalog = get_metadata_catalog(spark)
    df_metadata = spark.read.table(f"{catalog}.ingestion.Ingestion").where(f"source='{datasource}' AND entity='{entity}'").collect()
    assert(len(df_metadata)==1)
    return df_metadata[0]
  
def get_product_entities_metadata(spark, productName):
    catalog = get_metadata_catalog(spark)
    df_metadata = spark.read.table(f"{catalog}.ingestion.CuratedDatasets").where(f"productName='{productName}'").collect()
    return df_metadata

def get_product_entity_metadata(spark, productName, entity):
    catalog = get_metadata_catalog(spark)
    df_metadata = spark.read.table(f"{catalog}.ingestion.CuratedDatasets").where(f"productName='{productName}' AND entity='{entity}'").collect()
    assert(len(df_metadata)==1)
    return df_metadata[0]

def get_product_entity_direct_dependencies_metadata(spark, productName, entity):
    catalog = get_metadata_catalog(spark)
    #Get the entity identifier
    entityIds = spark.read.table(f"{catalog}.ingestion.CuratedDatasets").where(f"productName='{productName}' AND entity='{entity}'").select("entityId").collect()
    assert(len(entityIds)==1)
    entityId = entityIds[0][0]
    #Get all the direct entities' identifiers
    directDependenciesIds = spark.read.table(f"{catalog}.ingestion.Dependencies") \
        .where(f"entityId='{entityId}' AND isDirect") \
        .select("dependsOnEntityId") \
        .collect()
    assert(len(directDependenciesIds)>0)
    directDependenciesExpr = ",".join( (f"'{d}'" for d in directDependenciesIds[0]) )
    
    directDependenciesEnriched = spark.read.table(f"{catalog}.ingestion.Ingestion")\
        .where(f"entityId IN ({directDependenciesExpr})") \
        .withColumn("layer",lit("enriched")).collect()
    
    directDependenciesCurated = spark.read.table(f"{catalog}.ingestion.CuratedDatasets") \
        .where(f"entityId IN ({directDependenciesExpr})") \
        .withColumn("layer",lit("curated")).collect()
    
    return (directDependenciesEnriched,directDependenciesCurated)

def get_keys(spark, entity, datasource):
    catalog = get_metadata_catalog(spark)
    df_Keys = spark.read.table(f'{catalog}.ingestion.Ingestion') \
                .where(col('source') == datasource) \
                .where(col('entity') == entity) \
                .select('keyColumns')
    
    keysList = df_Keys.rdd.flatMap(lambda x: x).collect()[0]
    return keysList

def getTableSchema(spark, layer, schema, table):
    catalog = get_catalog(spark, layer)
    tableSchema = spark.read.table(f'{catalog}.{schema}.{table}').schema
    return tableSchema