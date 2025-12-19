# Databricks notebook source
# MAGIC %pip install pytest pytest-azurepipelines
# MAGIC %pip install pytest-cov

# COMMAND ----------

import sys
import os
import pytest
#Ref docs: 
# https://learn.microsoft.com/en-us/azure/databricks/notebooks/testing#organize-functions-and-unit-tests
# https://learn.microsoft.com/en-us/azure/databricks/notebooks/notebooks-use#separate-test-code-from-the-notebook

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()

repo_root = "/".join(notebook_path.split("/")[:3]).strip("/")
ingestionframework_path = f"/Workspace/{repo_root}/IngestionFramework"
os.chdir(ingestionframework_path)
print(os.getcwd())
sys.path.append(ingestionframework_path)

# Skip writing pyc files on a readonly filesystem.
sys.dont_write_bytecode = True

# Run pytest.
testing_dir = "/unittesting/asos-data-ecosystem-etlframework/"
retcode = pytest.main([".", "-v", "-p", "no:cacheprovider",f"--nunit-xml=/dbfs/{testing_dir}results.xml"])

# Fail the cell execution if there are any test failures.
assert retcode == 0, "The pytest invocation failed. See the log for details."

# COMMAND ----------


