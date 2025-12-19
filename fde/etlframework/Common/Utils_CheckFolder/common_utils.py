# Databricks notebook source
from pyspark.sql.functions import *
from datetime import date, timedelta, datetime, time
import json

# COMMAND ----------

def get_single_textfile_as_df(spark, filepath):
  df = spark.read \
      .text(filepath)
  
  return df

# COMMAND ----------

def get_single_parquetfile_as_df(spark, filepath):
    df = spark.read \
       .format("parquet") \
       .load(filepath)

    return df

# COMMAND ----------

def get_recursive_textfile_with_encoding_df(spark, filepath, encoding):
  df = spark.read \
      .option("recursiveFileLookup", "True") \
      .option("encoding", encoding) \
      .text(filepath)
  
  return df

# COMMAND ----------

def get_textfile_with_encoding_df(spark, filepath, encoding):
  df = spark.read \
      .option("encoding", encoding) \
      .text(filepath)
  
  return df

# COMMAND ----------

def get_single_csvfile_with_delimiter_df(spark, filepath, delimiter):
  df= spark.read \
      .option("delimiter", delimiter) \
      .csv(filepath) 
  
  return df

# COMMAND ----------

def get_recursive_csvfile_with_delimiter_df(spark, filepath, delimiter):
  df= spark.read \
      .option("recursiveFileLookup", "True") \
      .option("delimiter", delimiter) \
      .csv(filepath) 
  
  return df

# COMMAND ----------

def get_single_csvfile_with_header_inferschema_by_delimiter_df(spark, filepath, delimiter):
  df = spark.read.format("csv") \
  .option("header", "true") \
  .option("inferSchema", "true") \
  .option("delimiter", delimiter) \
  .load(filepath)
  
  return df

# COMMAND ----------

def get_single_csvfile_with_definedschema_by_delimiter_df(spark, filepath, delimiter,schema ):
  df = spark.read.format("csv") \
  .option("delimiter", delimiter) \
  .load(filepath,schema )
  
  return df

# COMMAND ----------

def create_view_from_parquet_file_with_headers(spark, filepath, viewName):
  df = spark.read.format("parquet") \
      .options(header='true') \
      .load(filepath) \
      .createOrReplaceTempView(viewName)
  
  return df

# COMMAND ----------

def get_rowId_col(df):
  df = df.withColumn("rowId", monotonically_increasing_id())
  
  return df

# COMMAND ----------

def get_hashed_col(df, cols):
  df = df.withColumn("rowHash", sha2(concat(cols),256))
  return df

# COMMAND ----------

def get_filename_col(df, zone):
  df = df.withColumn(zone + "_filename", input_file_name())
  
  return df

# COMMAND ----------

def get_filename_date_cols(df, filename_col):
  df = df.withColumn(filename_col + "_year", split(filename_col, "/")[8])
  df = df.withColumn(filename_col + "_month", split(filename_col, "/")[9])
  df = df.withColumn(filename_col + "_day", split(filename_col, "/")[10])
  
  return df

# COMMAND ----------

def get_actual_filename(df, filename_col):
  df = df.withColumn(filename_col + "_actualfilename", split(filename_col, "/")[11])
  
  return df

# COMMAND ----------

def get_trimmed_cols(df):
  for col in df.columns:
        df = df.withColumn(col, func.ltrim(func.rtrim(df[col])))

  return df
