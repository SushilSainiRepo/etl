# Databricks notebook source
import requests
import hashlib
import hmac
import base64
import logging
import urllib3
import json
from datetime import datetime


# COMMAND ----------

def build_signature(customer_id, shared_key, date, content_length, method, content_type, resource):
    """Returns authorization header which will be used when sending data into Azure Log Analytics"""
    
    x_headers = 'x-ms-date:' + date
    string_to_hash = method + "\n" + str(content_length) + "\n" + content_type + "\n" + x_headers + "\n" + resource
    bytes_to_hash = bytes(string_to_hash, 'UTF-8')
    decoded_key = base64.b64decode(shared_key)
    encoded_hash = base64.b64encode(hmac.new(decoded_key, bytes_to_hash, digestmod=hashlib.sha256).digest()).decode('utf-8')
    authorization = "SharedKey {}:{}".format(customer_id,encoded_hash)
    return authorization

def post_data(customer_id, shared_key, body, log_type):
    """Sends payload to Azure Log Analytics Workspace
    
    Keyword arguments:
    customer_id -- Workspace ID obtained from Advanced Settings
    shared_key -- Authorization header, created using build_signature
    body -- payload to send to Azure Log Analytics
    log_type -- Azure Log Analytics table name
    """
    
    method = 'POST'
    content_type = 'application/json'
    resource = '/api/logs'
    rfc1123date = datetime.utcnow().strftime('%a, %d %b %Y %H:%M:%S GMT')
    content_length = len(body)
    signature = build_signature(customer_id, shared_key, rfc1123date, content_length, method, content_type, resource)

    uri = 'https://' + customer_id + '.ods.opinsights.azure.com' + resource + '?api-version=2016-04-01'

    headers = {
        'content-type': content_type,
        'Authorization': signature,
        'Log-Type': log_type,
        'x-ms-date': rfc1123date
    }

    response = requests.post(uri,data=body, headers=headers)
   
    if (response.status_code >= 200 and response.status_code <= 299):
        logging.info('Accepted payload:' + body)
    else:
        logging.error("Unable to Write: " + format(response.status_code))

# COMMAND ----------

azure_log_customer_id = dbutils.secrets.get(scope = "domain-key-vault", key = "dbr-ID-loganalytics")
azure_log_shared_key = dbutils.secrets.get(scope = "domain-key-vault", key = "dbr-KEY-loganalytics")

#Identify what table_name needs to be (clintG - made v2 table so that new structure from notebook exit can go there)
table_name = 'CLA_Delta_Application_Logsv2'

# COMMAND ----------



# COMMAND ----------

def save_to_log_analytics(data):
    
    data_json = json.dumps(data)

    try:
        post_data(azure_log_customer_id, azure_log_shared_key, data_json, table_name)
    except Exception as error:
        logging.error("Unable to send data to Azure Log")
        logging.error(error)

# COMMAND ----------

def receivedatatosend(StartDate, EndDate, NumberOfPassed, NumberOfPassedNoData, NumberOfFailed, FailedTables):
    
    data = {}

    data["StartDate"] = StartDate
    data["EndDate"] = EndDate 
    data["NumberOfPassed"] = NumberOfPassed
    data["NumberOfPassedNoData"] = NumberOfPassedNoData
    data["NumOfFailed"] = NumberOfFailed
    data["FailedTables"] = FailedTables

    return data

