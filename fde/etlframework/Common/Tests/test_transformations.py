import pytest
from datetime import datetime
import fde.etlframework.Common.Tests.test_transformations_setup as su
import fde.etlframework.Common.Logging_Utils as lu
import fde.etlframework.Common.Transformation_Utils as tu
from pyspark.sql import SparkSession


# Because this file is not a Databricks notebook, you
# must create a Spark session. Databricks notebooks
# create a Spark session for you by default.
spark = SparkSession.builder \
                    .appName('etlframeowrk-unit-tests') \
                    .getOrCreate()

logger = lu.get_logger("Transformation Testing - Transformation Utils")

@pytest.fixture
def setup_test_transformation_utils():
    su.create_transformation_test_data(spark)
    

def test_rename_columns(setup_test_transformation_utils):
    try:
        # 1. Column names for testing data
        cols = ['somedatetime', 'someref', \
                'FileName', 'yyyy', 'mm']

        # 2. Build the dataframe
        data = [[datetime(2022, 8, 1, 5, 30), "AB123",
                 'FileName', 2022, 11                 ]]
        df = spark.createDataFrame(data, cols)

        # 3. Apply the transformations
        old_names = ['somedatetime','someref']
        new_names = ['TransactionDateTime','OrderReference']
        renamed_df = tu.rename_columns(logger, df, old_names, new_names)

        # 4. Check function result vs expected result
        actual = renamed_df.columns
        expected = ['TransactionDateTime','OrderReference','FileName', 'yyyy', 'mm']
        
        assert len(actual) == len(expected)
        assert all([a == b for a, b in zip(actual, expected)])

    finally:
        su.drop_transformation_test_data(spark)
