from collections import Counter
import sys
import json
from datetime import date, timedelta, datetime, time
import os
from pyspark.sql.functions import *
from fde.etlframework.Common.Common_Utils import *
from pyspark.sql.window import Window
import fde.etlframework.Metastore.Metastore_Functions as mf

# Generic metadata related transformations

def add_metadata_columns(df, pkCols):
    df = add_md5_hash(None, df, "RowHash", pkCols)
    df = add_fileName(None, df, "FileName")

    return df

def add_date_partition_columns(df, partitionCols):
    #We have encountered parquet directories with format yy=2020, which is incorrect and not
    #replaced with partition definition, so we should drop it
    if 'yy' in df.columns:
        df = df.drop('yy')

    df_WithPartitions = df.withColumn('_tmp_datetime',current_timestamp())
    
    #use lowercase letters for columns as to avoid case sensitive references
    for dateCol in partitionCols:
        df_WithPartitions = df_WithPartitions.withColumn(dateCol.lower(),date_format('_tmp_datetime', dateCol))
    
    return df_WithPartitions.drop('_tmp_datetime')

# Generic Framework Functions

def apply_transformations(logger, df, layer, entity_metadata):

    if('source' in entity_metadata.asDict().keys()):
        module = entity_metadata['source']
    else:
        module = entity_metadata['productName']
    entity = entity_metadata['entity']

    transformation_func = load_module_transformations(logger, module, entity, layer)         
    df_cleansed = transformation_func(logger, df)

    return df_cleansed

def apply_dq_checks(logger, df, layer, entity_metadata):
    
    source = entity_metadata['source']
    entity = entity_metadata['entity']

    dq_func = load_source_dqchecks(logger, source, entity)         
    df_checked = dq_func(logger, df)

    return df_checked


# Common Transformation Functions

def add_md5_hash(logger, df, column_name, cols_exclude):
    columns2hash = []
    hashCols = list((Counter(df.columns)-Counter(cols_exclude)).elements())
    for c in hashCols:
        #Convert complex type columns to json strings to calculate hash
        if ("struct" in dict(df.dtypes)[c]) | ("array" in dict(df.dtypes)[c]) | ("map" in dict(df.dtypes)[c]):
            columns2hash.append(to_json(col(c)))
        else:
            columns2hash.append(col(c))

    return df.withColumn(column_name, md5(concat_ws("",*columns2hash)))

                         
def add_fileName(logger, df, column_name):
    return df.withColumn(column_name, input_file_name()) 
                         

def get_all_columns_trimmed(logger, df):
    columnList = [field[0] for field in df.dtypes if field[1] == 'string']

    for c in columnList:
        df = df.withColumn(c, trim(regexp_replace(col(c), "\\s+$","")))
    
    return df






# OK here? or move it to extraction_utils??

def load_data(logger, spark, source, ref_entity, layer, is_test=False):
    catalog = mf.get_test_catalog(spark) if is_test else mf.get_catalog(spark, layer)
    logTitle= 'Common_Functions - load_data'
    
    logger.debug(f'{{"logTitle":"{logTitle}","process":"load","catalog":"{catalog}","source":"{source}","ref_entity":"{ref_entity}","layer":"{layer}"}}')
    return spark.sql(f'''select * from {catalog}.{source}.{ref_entity}''')

def rename_columns(logger,  df, old_names, new_names):
    i = 0
    logTitle= 'Common_Functions - rename_columns'
    
    for c in old_names:
        logger.debug(f'{{"logTitle":"{logTitle}","process":"rename columns","old_names":"{c}","new_names":"{new_names[i]}"}}')
        df = df.withColumnRenamed(c,new_names[i])
        i += 1
    return df


def lookup_values(logger, df, df_join, left_key, right_key, values_to_retrieve, how_join):
    # if keys are equal, right key is renamed
    if right_key == left_key:
        right_key = right_key + '_r'
        df_join = rename_columns(logger,  df_join, [left_key], [right_key])          
    
    # Log entry
    logTitle = 'Common_Functions - lookup_values '
    values_to_retrieve_str = ', '.join(values_to_retrieve)
    logger.debug(f'{{"logTitle":"{logTitle}","process":"retrieve","values":"{values_to_retrieve_str}"}}')
    
    # Final df columns will be original ones and values_to_retrieve
    finalCols = df.columns + values_to_retrieve
    
    # Join with a small dataframe: selecting only required columns to join in the right df
    joinedCols = [right_key] + values_to_retrieve
    df_join = df_join.select(joinedCols)
    
    #Lookup
    df = df.join(df_join, df[left_key] == df_join[right_key] , how_join) \
            .select(finalCols) 
    return df


def categorical_col_to_bin(logger,  df, origin_col, origin_col_value, newCol):
    logTitle = 'Common_Functions - categorical_col_to_bin '

    logger.debug(f'{{"logTitle":"{logTitle}","process":"get binary values","origin_col":"{origin_col}","origin_col_value":"{origin_col_value}", "newCol":"{newCol}"}}')

    df = df.withColumn(newCol,when(df[origin_col] == origin_col_value, lit(1)).otherwise(lit(0)))
    
    return df




# def case_values(logger, df, conds, true_value, false_value):
def compare_columnnames(logger,  df_source, cols_destination):
    cols_source = df_source.columns
    
    nonDuplCols = list((Counter(cols_source)-Counter(cols_destination)).elements())
    
    duplCols = list((Counter(cols_source)-Counter(nonDuplCols)).elements())
    duplColsRename = [f'{c}_orig' for c in duplCols]
    
    return rename_columns( df_source, duplCols, duplColsRename)
    
def get_N_chars(logger, df, origin_col, newCol, pos_ini, length):
    logTitle = 'Common_Functions - get_N_chars '

    logger.debug(f'{{"logTitle":"{logTitle}","process":"get","length":"{length}","origin_col":"{origin_col}", "starting_position":"{pos_ini}", "newCol":"{newCol}"}}')
    df = df.withColumn(newCol, substring(col(origin_col), pos_ini, length))    
   
    return df
  
    
    
def sql_expr( logger, df, newColName, calc_expr):
    logTitle = 'Common_Functions - sql_expr '

    logger.debug(f'{{"logTitle":"{logTitle}","process":"execute sql expression to build","newColName":"{newColName}"}}')
    df = df.withColumn(newColName, expr(calc_expr))
    return df

def get_inverse_values(logger,  df, cols):
    logTitle = 'Common_Functions - get_inverse_values '
    cols_str = ', '.join(cols)
    logger.debug(f'{{"logTitle":"{logTitle}","process":"invert","entity":"columns","cols_str":"{cols_str}"}}')
    i = 0
    for c in cols:
        df = df.withColumn(f'not_{c}',~df[c])
        
    return df


def set_datetime_format(logger, df, originCol, newCol, dt_format):
    df = df.withColumn(newCol,date_format(col(originCol), dt_format))
    logTitle = 'Common_Functions - date_format '
    logger.debug(f'{{"logTitle":"{logTitle}","process":"transform","newCol":"{newCol}","dt_format":"{dt_format}"}}')
    return df 


def drop_columns( logger, df, cols):
    logTitle = 'Common_Functions - drop_columns '
    logger.debug(f'{{"logTitle":"{logTitle}","process":"drop","entity":"columns","columns":"{cols}"}}')
    return df.drop(*cols)

def filter_rows(logger, df, filter_sql):
    logTitle = 'Common_Functions - filter_rows '
    logger.debug(f'{{"logTitle":"{logTitle}","process":"filter","entity":"columns","columns":"{filter_sql}"}}')
    return df.where(filter_sql)

def cross_join(logger, df, df_cross, cols):
    logTitle = 'Common_Functions - cross_join '
    logger.debug(f'{{"logTitle":"{logTitle}"}}')
    return df.crossJoin(df_cross.select(cols))

def join_by_multiple_conds(logger, df, df_join, conds_array, how, select_cols):
    conds = []
    # logger
    logTitle = 'Common_Functions - join_by_multiple_conds'
    logger.debug(f'{{"logTitle":"{logTitle}"}}')
    
    # avoid column_names_conflict 
    join_cols = [c['col_join'] for c in conds_array]
    join_cols = list(Counter(join_cols)+Counter(select_cols))
    df_join = df_join.select(join_cols)
    
    # Construct conditions array
    for cond in conds_array:
        if 'col_origin' in cond.keys() and 'col_join' in cond.keys():
            conds = conds + [f'df.{cond["col_origin"]} {cond["operator"]} df_join.{cond["col_join"]}']
        elif 'col_origin' in cond.keys() and 'lit' in cond.keys():
            conds = conds +[f'df.{cond["col_origin"]} {cond["operator"]} {cond["col_join"]}']
        elif 'col_join' in cond.keys() and 'lit' in cond.keys():
            conds = conds +[f'df_join.{cond["col_join"]} {cond["operator"]} {cond["lit"]}']
    conds_str =  '[' + ' , '.join(conds) + ']'
    # logger
    logger.debug(f'{{"logTitle":"{logTitle}","conditions":"{conds_str}"}}')
    
    # join by multiple conditions
    df = df.join(df_join, eval(conds_str), 'left' )\
                        .select(df.columns + select_cols)
    return df


def deserialize_from_json(logger, df, newCol, string_col, s):
    # logger
    logTitle = 'Common_Functions - string_to_json'
    logger.debug(f'{{"logTitle":"{logTitle}"}}')
    # schema data type may change when we know where to import it from
    df = df.withColumn("data", from_json(string_col, schema=s))
    return df

def retrieveColumnsFromStructField(logger, df, field, cols_to_select_ls = None):
    logTitle = 'Common_Functions - retrieveColumnsFromStructField'
    logger.debug(f'{{"logTitle":"{logTitle}"}}')
    select_cols = []
    
    # Select all columns or just the specified in cols_to_select_ls
    if cols_to_select_ls is None:
        select_cols = f"{field}.*"
    else:
        select_cols = select_cols + [ (f"{field}.{col}") for col in cols_to_select_ls]
        
    col1 = list(df.columns)
    # Remove the original StructType Column (field) in the final select.
    col1.remove(field)
    # Select only the required columns
    col2 = df.select(select_cols).columns
    append_str =f"{field}."
    col3 = [append_str + val for val in col2]
    col_list =col1 + col3

    df = df.select(*col_list)
    return df

def getHashOfColumns(logger, df, newCol, cols_ls):
    #TODO: Return ONLY Positive integers as hash
    logTitle = 'Common_Functions - getHashOfColums'
    logger.debug(f'{{"logTitle":"{logTitle}"}}')
    df= df.withColumn(newCol, hash(*cols_ls))
    
    return df

    
def explodeCol(logger, df, colToExplode, newCol):
    logTitle = 'Common_Functions - explodeCol'
    logger.debug(f'{{"logTitle":"{logTitle}"}}')
    df = df.withColumn(newCol, explode_outer(colToExplode))
    return df


def getMostUpdatedValue( df, newCol, partitionCols, lastValueCol, sortByCols, order = 'asc'):
    sort_ls = []
    if order == 'desc' and type(sortByCols) == list:
        for sortByCol in sortByCols:
            sort_ls = sort_ls +[col(sortByCol).desc()]
    else:
        sort_ls = sortByCols
    w=Window.partitionBy(partitionCols)\
          .orderBy(sort_ls)
    df = df.withColumn(newCol, first(lastValueCol).over(w))
    return df


def row_number_window(df, newCol, partitionCols, sortByCols, order = 'asc'):
    sort_ls = []
    if order == 'desc' and type(sortByCols) == list:
        for sortByCol in sortByCols:
            sort_ls = sort_ls +[col(sortByCol).desc()]
    else:
        sort_ls = sortByCols

    df = df.withColumn(newCol, row_number().over(Window.partitionBy(partitionCols).orderBy(sort_ls)))
    return df


def load_data_as_stream(spark, catalog, schema, table):
     return spark.readStream \
                     .format("delta") \
                     .option("ignoreChanges", "true") \
                     .table(f'{catalog}.{schema}.{table}')




def agg_sum_groupedby(logger, df, groupByCols, sumCol, newCol ):
    df.groupBy(groupByCols) \
        .agg(sum(sumCol).alias(newCol)) 

    return df

# DATA QUALITY 
def get_final_dq_check(logger,  df):
    dqCols = [c for c in df.columns if c.startswith('dq_')]
    nonDQCols = list((Counter(df.columns)-Counter(dqCols)).elements())
    
    dq_check_col = 'dqCheck'
    
    if len(dqCols) > 0:
        df_dq = df.withColumn(dq_check_col, col(dqCols[0]))
        for c in dqCols[1:]: 
            df_dq = df_dq.withColumn(dq_check_col, col(c) & col(dq_check_col))
        
        all_dq_check_col = 'allDqChecks'
        df_dq = df_dq.withColumn(all_dq_check_col , struct([col(c).alias(c) for c in dqCols]))

        df_dq = df_dq.drop(*dqCols)
    else:
        df_dq = df.withColumn(dq_check_col, lit(True))
        
        
    return df_dq

def dq_check_rescued_data(logger, df, column_name):
    new_column = f'dq_schema_validation_{column_name}'
    logger.info(new_column)
    df_new = df \
               .withColumn(new_column, when(col(column_name).isNull(), lit(True)) \
                          .otherwise(lit(False)))
    
    return df_new

def dq_check_nullability_col(logger, df, column_name):
    new_column = f'dq_null_{column_name}'
    logger.info(new_column)
    df_new = df \
               .withColumn(new_column, when(col(column_name).isNull(), lit(False)) \
                          .otherwise(lit(True)))
    
    return df_new

def dq_check_nullability_cols(logger,  df, cols):
    df_dq = df
    for c in cols:
        df_dq = dq_check_nullability_col(logger, df_dq, c)
        
    return df_dq

def apply_dq_pkey(logger,  df, entity_config):
    columnList = entity_config["keyColumns"]            
    
    for c in columnList:
        df_dq = dq_check_nullability_col(logger, df_dq, c)
        
    return df_dq

