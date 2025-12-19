import json
import imp
import sys

def format_ReturnStatus(logger, status):
    
    startDate = str(status['runStartTime'])
    endDate = str(status['runEndTime'])

    status.update({'runStartTime': startDate})
    status.update({'runEndTime': endDate})
    status = json.dumps(status)

    logger.debug(f'{{"process":"utility", "state":"format", "function":"format_ReturnStatus", "status":"{status}"}}')

    return status

def load_module_function(module, entity, layer, transf_type):

    module_name = f"databricks.ConfigStore.{module}.Transformations"
    method_name = f"{module}_{entity}_{transf_type}_{layer}"
    generic_method_name = f"{module}_generic_{transf_type}_{layer}"

    try:
        _module = __import__(module_name)
          
    except Exception:
        print ("module not found: " + module_name)

    try:
        _package = getattr(_module.ConfigStore, module).Transformations
          
    except Exception as e:
        print(e)

    try:
        function = getattr(_package, method_name)
          
    except Exception as e:
        function = getattr(_package, generic_method_name)
    
    return function


def load_module_transformations(logger, module, entity, layer):

    module_name = f"databricks.ConfigStore.{module}.Transformations"
    method_name = f"{module}_{entity}_transformations_{layer}"
    generic_method_name = f"{module}_generic_transformations_{layer}"

    try:
        _module = __import__(module_name)
          
    except Exception:
        print ("module not found: " + module_name)

    try:
        _package = getattr(_module.ConfigStore, module).Transformations
          
    except Exception as e:
        print(e)

    try:
        function = getattr(_package, method_name)
        logger.debug(f'{{"process":"Transformations_Load", "state":"load", "function":"{method_name}", "module":"{module}", "entity":"{entity}"}}')
          
    except Exception as e:
        function = getattr(_package, generic_method_name)
        logger.debug(f'{{"process":"Transformations_Load", "state":"load", "function":"{generic_method_name}", "module":"{module}", "entity":"{entity}"}}')

    return function



def load_source_dqchecks(logger, source, entity):

    module_name = f"databricks.ConfigStore.{source}.DataQuality"
    method_name = f"{source}_{entity}_dqchecks"
    generic_method_name = f"{source}_generic_dqchecks"

    try:
        module = __import__(module_name)
          
    except Exception:
        print ("module not found: " + module_name)

    try:
        package = getattr(module.ConfigStore,source).DataQuality
          
    except Exception as e:
        print(e)

    try:
        function = getattr(package, method_name)
        logger.debug(f'{{"process":"DQCheck_Load", "state":"load", "function":"{method_name}", "source":"{source}", "entity":"{entity}"}}')
          
    except Exception as e:
        function = getattr(package, generic_method_name)
        logger.error(f'{{"process":"DQCheck_Load", "state":"load", "function":"{generic_method_name}", "source":"{source}", "entity":"{entity}"}}')

    return function