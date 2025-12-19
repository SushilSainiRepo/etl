from datetime import date, timedelta, datetime, time
import fde.etlframework.Metastore.Metastore_Functions as mf

def drop_transformation_test_data(spark):
    catalog = mf.get_test_catalog(spark)
    #####################
    ## MockData
    #####################
    spark.sql(f"DROP DATABASE IF EXISTS {catalog}.MockData CASCADE;")
    
def create_transformation_test_data(spark):
    catalog = mf.get_test_catalog(spark)
    #####################
    ## MockData
    #####################
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.MockData;")

    
    spark.sql(f"CREATE OR REPLACE TABLE {catalog}.MockData.price_status ( \
                   DimPriceStatusSK STRING \
                  ,PriceStatusDescription STRING  \
                  ,createdTimestamp TIMESTAMP \
                  ,modifiedTimestamp TIMESTAMP \
                ) \
                USING DELTA;")

    spark.sql(f'INSERT INTO {catalog}.MockData.price_status  \
                VALUES \
                ("1", "Promotion", current_date(),current_date()), \
                ("2", "Full Price",  current_date(),current_date()), \
                ("3", "Clearance",  current_date(),current_date());')