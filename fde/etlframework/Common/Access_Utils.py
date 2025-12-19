import re

def configure_adlsgen1_access(spark, client_id, service_credential, tenant_id):
    spark.conf.set("fs.adl.oauth2.access.token.provider.type", "ClientCredential")
    spark.conf.set("fs.adl.oauth2.client.id", client_id)
    spark.conf.set("fs.adl.oauth2.credential", service_credential)
    spark.conf.set("fs.adl.oauth2.refresh.url", f'https://login.microsoftonline.com/{tenant_id}/oauth2/token')
    
    
def configure_adlsgen2_access(spark, account_name, client_id, service_credential, tenant_id):
    spark.conf.set(f"fs.azure.account.auth.type.{account_name}.dfs.core.windows.net", "OAuth")
    spark.conf.set(f"fs.azure.account.oauth.provider.type.{account_name}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
    spark.conf.set(f"fs.azure.account.oauth2.client.id.{account_name}.dfs.core.windows.net", client_id)
    spark.conf.set(f"fs.azure.account.oauth2.client.secret.{account_name}.dfs.core.windows.net", service_credential)
    spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{account_name}.dfs.core.windows.net", f'https://login.microsoftonline.com/{tenant_id}/oauth2/token')
    
    
def configure_source_access(spark, dbutils, config):
    client_id = dbutils.secrets.get("domain-key-vault","ENTDATA-SPN-CLIENTID")
    service_credential = dbutils.secrets.get("domain-key-vault","ENTDATA-SPN-SECRET")
    tenant_id = dbutils.secrets.get("domain-key-vault","TENANTID")
    source_type = config['sourceType']
    sourceUrl = config['sourceUrl']
    
    if source_type == 'adlsgen1': 
        configure_adlsgen1_access(spark, client_id, service_credential, tenant_id)
    elif source_type == 'adlsgen2': 
        account_name = (sourceUrl.split(".")[0]).split("@")[1]
        configure_adlsgen2_access(spark, account_name, client_id, service_credential, tenant_id)
    else:
        raise Exception('Source not supported')

def configure_datalake_access(spark, dbutils, config):        
    client_id = dbutils.secrets.get("domain-key-vault","ENTDATA-SPN-CLIENTID")
    service_credential = dbutils.secrets.get("domain-key-vault","ENTDATA-SPN-SECRET")
    tenant_id = dbutils.secrets.get("domain-key-vault","TENANTID")
    configure_adlsgen2_access(spark, config['accountName'], client_id, service_credential, tenant_id)
    
def test_fs_access(logger, dbutils, path, forceCreate=False):
    #If there is any * wildcard present, pick the parent directory of the first wildcard appearance
    z = re.match("^([^*]*)(\/.*\*.*)?$",path)
    try:
        if z:
            path = z.groups()[0]
        
        content = dbutils.fs.ls(path)
    except Exception as e:
        if forceCreate & ('java.io.FileNotFoundException: Operation failed: "The specified path does not exist.", 404' in e.args[0]):
            logger.debug(f'{{"process":"create", "path":"{path}"}}')    
            dbutils.fs.mkdirs(path)
            content = dbutils.fs.ls(path)
        else:
            raise e
    
def build_datalake_path(layer_config, path):
    return "abfss://" + layer_config["container"] + "@" + layer_config["accountName"] + ".dfs.core.windows.net" + path  

def build_source_path(entity_config):
    source_type = entity_config['sourceType']
    
    if source_type == 'adlsgen1': 
        return entity_config["authProtocol"] + "://" + entity_config["sourceUrl"] + entity_config["sourcePath"]
    elif source_type == 'adlsgen2': 
        return entity_config["authProtocol"] + "://" + entity_config["sourceUrl"] + entity_config["sourcePath"]
    else:
        raise Exception('Source not supported')
        

    