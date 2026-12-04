from renglo.logger import get_logger
from renglo.runtime import AUTH_ROLES_PAYLOAD_KEY, apply_handler_invocation_context
from renglo.schd.handler_roles import role_denial
import importlib
import os
import sys
import gc
import traceback

class SchdLoader:
    
    def __init__(self, module_path="handlers"):
        self.module_path = module_path
        
  
        
    def convert_module_name_to_class(self,input_string):
        # Step 1: Get the basename (last part of the path) in a cross-platform way
        after_slash = os.path.basename(input_string)
        
        # Step 2: Replace '_' with spaces
        words = after_slash.replace('_', ' ')
        
        # Step 3: Capitalize the first letter of each word
        capitalized_words = words.title()
        
        # Step 4: Remove spaces
        result = capitalized_words.replace(' ', '')
        
        return result
    
    

    def load_code_class(self, module_path, module_name, class_name, *args, **kwargs):
        """
        Dynamically loads a class from an installed Python package and returns an instance.
        
        This function is completely agnostic - it simply tries to import the module using importlib.
        If the package is installed (via pip), it will be found and imported.
        
        Args:
            module_path: Package name (e.g., "enerclave")
            module_name: Handler name (e.g., "geocoding_handler")
            class_name: Class name (e.g., "GeocodingHandler")
            *args, **kwargs: Arguments to pass to the handler constructor
            
        Returns:
            Handler instance or None if loading fails
            
        Example:
            # For a package installed via: pip install -e enerclave-module/
            # This will import: from enerclave.handlers.geocoding_handler import GeocodingHandler
            instance = load_code_class('enerclave', 'geocoding_handler', 'GeocodingHandler')
        """
        logger = get_logger()
        logger.debug(f"Attempting to load: {module_path}.handlers.{module_name}.{class_name}")
        
        try:
            # Construct the full module path
            # Example: "enerclave.handlers.geocoding_handler"
            full_module_path = f"{module_path}.handlers.{module_name}"
            
            print(f'Loading module: {full_module_path}')
            
            # Dynamically import the module
            # This will work if the package is installed (e.g., via pip install)
            module = importlib.import_module(full_module_path)
            
            print(f'Getting class: {class_name}')
            
            # Get the class from the module
            class_ = getattr(module, class_name)
            
            print(f'Class loaded: {class_.__name__}')
            
            # Instantiate the class
            # Check if it needs config (convention: handlers ending in 'onboardings' need config)
            if 'onboarding' in module_name.lower():
                print(f'Creating instance with config')
                instance = class_()
            else:
                # Most handlers don't need config in __init__
                print(f'Creating instance')
                instance = class_()
            
            print(f'Instance created: {instance.__class__.__name__}')
            logger.debug(f"Successfully loaded {class_name} from {full_module_path}")
            
            return instance
            
        except ModuleNotFoundError as e:
            # Module not found - package probably not installed
            logger.error(f"Module '{full_module_path}' not found: {e}")
            logger.error(f"Make sure the package is installed via pip (e.g., pip install -e {module_path}-module/)")
            return None
            
        except AttributeError as e:
            # Class not found in module
            logger.error(f"Class '{class_name}' not found in module '{full_module_path}': {e}")
            return None
            
        except TypeError as e:
            # Error instantiating the class
            logger.error(f"TypeError when instantiating '{class_name}': {e}")
            return None
            
        except Exception as e:
            # Any other error
            logger.error(f"Unexpected error loading '{class_name}' from '{full_module_path}': {e}")
            import traceback
            logger.error(traceback.format_exc())
            return None
        
        

    def load_and_run(self, module_name, *args, **kwargs):
        """
        Loads a module, runs its class method, then unloads it.
        
        Supports two formats:
        - Two parts: module_path.module_name (e.g., "arbitium.helper_rds")
        - Three parts: module_path.module_name.subhandler (e.g., "arbitium.helper_rds.deletion-protection")
        
        When a third part (subhandler) is provided, it is automatically injected into the payload
        as the 'subhandler' parameter. This enables multi-function handlers where the agent can
        route to specific functionality using paths like:
        - arbitium/helper_rds/deletion-protection
        - arbitium/helper_rds/create-snapshot
        - arbitium/helper_rds/ls-snapshots
        - arbitium/helper_rds/restore-snapshot
        """
        func_name = "load_and_run"
        print(f'running: {func_name}')
        
        try:
            # Handle both file paths and dot-notation module names
            if os.sep in module_name or '/' in module_name:
                # It's a file path - normalize and split using os.sep
                normalized_module_name = os.path.normpath(module_name)
                module_parts = normalized_module_name.split(os.sep)
            else:
                # It's already in dot notation - split by dots
                module_parts = module_name.split('.')
            
            # Ensure we have at least 2 parts for module_path and module_name
            if len(module_parts) < 2:
                error = f"Module name '{module_name}' must have at least 2 parts (module_path.module_name)"
                return {'success':False,'action':func_name,'error':error,'output':error,'status':500}
            
            # Extract subhandler from third position if present (backwards compatible)
            subhandler = None
            if len(module_parts) >= 3:
                subhandler = module_parts[2]
                print(f'Subhandler detected: {subhandler}')
                # Use only the first two parts for module loading
                actual_module_name = '.'.join(module_parts[:2])
            else:
                actual_module_name = module_name
            
            # Derive class name from the module name (second part), not the subhandler
            class_name = self.convert_module_name_to_class(module_parts[1])
            print(f'Attempting to load class:{class_name}')
            
            payload = kwargs.get('payload')  # Extract payload from kwargs
            check = kwargs.get('check',False)
            describe = kwargs.get('describe', False)
            
            # Inject subhandler into payload if a third part was provided
            if subhandler is not None:
                if payload is None:
                    payload = {}
                # Only set subhandler if not already present in payload (allow override)
                if 'subhandler' not in payload:
                    payload['subhandler'] = subhandler
                    print(f'Injected subhandler into payload: {subhandler}')

            if isinstance(payload, dict):
                if payload.get('_describe'):
                    describe = True
                payload = {
                    key: value
                    for key, value in payload.items()
                    if key not in ('_describe', '_stack')
                }
            
            instance = self.load_code_class(module_parts[0], module_parts[1], class_name, *args, **kwargs)
            runtime_loaded_class = True
    
            if not instance:
                error = f"Class '{class_name}' in '{actual_module_name}' could not be loaded."
                return {'success':False,'action':func_name,'error':error,'output':error,'status':500}
            
            print(f'Class Loaded:{class_name}')
            payload = apply_handler_invocation_context(instance, payload)

            if check:
                if hasattr(instance, "check"):       
                    result = instance.check(payload)  # Pass payload to run
                else:
                    error = f"Class '{class_name}' in '{actual_module_name}' has no 'check' method."
                    print(error)
                    return {'success':False,'action':func_name,'error':error,'status':500}

            elif describe:
                if hasattr(instance, "describe"):
                    result = instance.describe(payload)
                else:
                    result = {
                        'success': True,
                        'action': 'describe',
                        'output': {
                            'described': False,
                            'handler': module_parts[1],
                            'input_schema': {
                                'type': 'object',
                                'additionalProperties': True,
                            },
                            'output_schema': {'type': 'object'},
                        },
                    }
    
            else:
                # Roles already on the call. No key means cron, ingress, or a job.
                if isinstance(payload, dict) and AUTH_ROLES_PAYLOAD_KEY in payload:
                    denied = role_denial(instance, payload.get(AUTH_ROLES_PAYLOAD_KEY))
                    if denied:
                        return {
                            'success': False,
                            'action': func_name,
                            'error': denied.get('error'),
                            'output': denied.get('error'),
                            'status': denied.get('status', 403),
                        }
                if hasattr(instance, "run"):       
                    result = instance.run(payload)  # Pass payload to run
                else:
                    error = f"Class '{class_name}' in '{actual_module_name}' has no 'run' method."
                    print(error)
                    return {'success':False,'action':func_name,'error':error,'status':500}


            if runtime_loaded_class:
                # Unload module to free memory
                del instance
                if actual_module_name in sys.modules:
                    del sys.modules[actual_module_name]
                gc.collect()
                
                
            
            if result is None:
                err = (
                    f"Handler '{class_name}' run() returned None; expected a dict "
                    "(e.g. {{'success': True, 'output': ...}})."
                )
                print(err)
                return {
                    'success': False,
                    'action': func_name,
                    'error': err,
                    'output': err,
                    'status': 500,
                }

            if isinstance(result, dict) and 'success' in result and not result['success']:
                
                return {'success':False,'action':func_name,'output':result,'status':400} 
            
            return {'success':True,'action':func_name,'output':result,'status':200}
        
        except Exception as e:
            tb = traceback.format_exc()
            print(f'Error @load_and_run: {str(e)}')
            print(tb)
            return {
                'success': False,
                'action': func_name,
                'input': module_name,
                'output': f'Error @load_and_run: {str(e)}',
                'exception_type': type(e).__name__,
            }



# Example Usage
if __name__ == "__main__":
    SHL = SchdLoader()

    