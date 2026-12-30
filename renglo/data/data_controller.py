#data_controller.py
import urllib.parse
from datetime import datetime
import uuid
import re
import json, collections
from decimal import Decimal
from botocore.exceptions import ClientError

from renglo.config_names import setting
from renglo.data.data_model import DataModel, ReindexedUpdate
from renglo.data.collection_index import (
    SLOT_ATTRS,
    indexed_fields,
    same_slot,
    slot_for_field,
    slot_attr,
    slot_keys,
    slot_mapping,
)
from renglo.data.collection_keys import document_location
from renglo.files.files_model import FilesModel
from renglo.blueprint.blueprint_controller import BlueprintController
from renglo.auth.auth_controller import AuthController
from renglo.auth.entity_status import entity_is_deleted
from renglo.auth.authorize import authorize
from renglo.auth.subjects import SubjectError, build_subject
from renglo.blueprint import app_schemas
from renglo.search.search_controller import SearchController
from renglo.graph.graph_controller import GraphController
from renglo.vector import VectorController, VectorIndexService
from renglo.logger import get_logger
from renglo.logger import get_logger


# Add this custom JSON encoder class at the top level of your file
class DecimalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Decimal):
            return str(obj)
        return super(DecimalEncoder, self).default(obj)


def _cache_json_default(obj):
    if isinstance(obj, Decimal):
        return str(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def convert_js_to_json(js_string):
    """
    Convert JavaScript object syntax to proper JSON format.
    Handles unquoted property names and single quotes.
    """
    if not isinstance(js_string, str):
        return js_string
    
    print(f"Converting JS to JSON - Input: {js_string}")
    
    # Replace single quotes with double quotes
    js_string = js_string.replace("'", '"')
    
    # More robust regex to handle nested objects and arrays
    # This pattern matches property names that aren't already quoted
    # and handles various whitespace scenarios
    import re
    
    # First, let's handle the most common case: simple property names
    # This regex looks for word characters that are followed by a colon
    # but not preceded by a quote
    pattern = r'([{,])\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:'
    replacement = r'\1"\2":'
    js_string = re.sub(pattern, replacement, js_string)
    
    # Handle property names at the start of the string (for root objects)
    pattern = r'^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:'
    replacement = r'"\1":'
    js_string = re.sub(pattern, replacement, js_string)
    
    print(f"Converting JS to JSON - Output: {js_string}")
    
    return js_string


def convert_js_to_json_advanced(js_string):
    """
    More advanced JavaScript to JSON converter that handles complex cases.
    """
    if not isinstance(js_string, str):
        return js_string
    
    print(f"Advanced JS to JSON - Input: {js_string}")
    
    # Replace single quotes with double quotes
    js_string = js_string.replace("'", '"')
    
    import re
    
    # Handle property names in various contexts
    # This is a more comprehensive approach
    
    # Step 1: Handle property names after opening braces and commas
    js_string = re.sub(r'([{,])\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'\1"\2":', js_string)
    
    # Step 2: Handle property names at the very beginning (for root objects)
    js_string = re.sub(r'^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'"\1":', js_string)
    
    # Step 3: Handle property names after array elements
    js_string = re.sub(r'([\]}])\s*,\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'\1,"\2":', js_string)
    
    print(f"Advanced JS to JSON - Output: {js_string}")
    
    return js_string


def convert_js_to_json_robust(js_string):
    """
    Robust JavaScript to JSON converter that handles whitespace, newlines, and formatting issues.
    """
    if not isinstance(js_string, str):
        return js_string
    
    print(f"Robust JS to JSON - Input: {js_string}")
    
    # Replace single quotes with double quotes
    js_string = js_string.replace("'", '"')
    
    import re
    
    # Step 1: Handle property names in various contexts
    js_string = re.sub(r'([{,])\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'\1"\2":', js_string)
    js_string = re.sub(r'^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'"\1":', js_string)
    js_string = re.sub(r'([\]}])\s*,\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'\1,"\2":', js_string)
    
    # Step 2: Clean up whitespace and formatting
    # Remove trailing commas before closing braces/brackets
    js_string = re.sub(r',(\s*[}\]])', r'\1', js_string)
    
    # Clean up excessive whitespace and newlines, but preserve time formats
    js_string = re.sub(r'\s+', ' ', js_string)
    
    # Clean up commas and colons, but be careful with time strings
    # Don't add spaces around colons in time strings (HH:MM:SS or HH:MM)
    js_string = re.sub(r'\s*,\s*', ', ', js_string)
    
    # Only add spaces around colons that are property separators, not time separators
    # This regex looks for colons that are followed by a space or closing brace/bracket
    js_string = re.sub(r'\s*:\s*(?=[^"]*["\d])', ': ', js_string)
    
    # Step 3: Ensure proper array/object formatting
    js_string = re.sub(r'\[\s*{', '[{', js_string)
    js_string = re.sub(r'}\s*\]', '}]', js_string)
    js_string = re.sub(r'}\s*,', '},', js_string)
    
    print(f"Robust JS to JSON - Output: {js_string}")
    
    return js_string


def convert_js_to_json_simple(js_string):
    """
    Simple and reliable JavaScript to JSON converter.
    """
    if not isinstance(js_string, str):
        return js_string
    
    print(f"Simple JS to JSON - Input: {js_string}")
    
    # Replace single quotes with double quotes
    js_string = js_string.replace("'", '"')
    
    import re
    
    # Step 1: Handle property names - only target property names, not values
    # Look for word characters followed by colon that are not inside quotes
    js_string = re.sub(r'([{,])\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'\1"\2":', js_string)
    js_string = re.sub(r'^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:', r'"\1":', js_string)
    
    # Step 2: Remove trailing commas
    js_string = re.sub(r',(\s*[}\]])', r'\1', js_string)
    
    # Step 3: Clean up excessive whitespace but preserve formatting
    js_string = re.sub(r'\s+', ' ', js_string)
    
    print(f"Simple JS to JSON - Output: {js_string}")
    
    return js_string


def _collection_subject(owner, arguments):
    source = arguments.get('query') if 'query' in arguments else arguments
    if not isinstance(source, dict):
        raise SubjectError('missing query')
    portfolio, ring = source.get('portfolio'), source.get('ring')
    if not isinstance(ring, str) or not ring:
        raise SubjectError('missing collection')
    build_subject('collection', ring)
    return build_subject('collection', app_schemas.collection_namespace(owner.BPC, portfolio, ring), ring)


def _collection_access(verb, **options):
    """Legacy org access, or ``collection:<verb>`` under the policy access model."""
    return authorize(governed=('collection:' + verb, _collection_subject), **options)


def _row_in_scope(row, org, ring):
    """False for a row that does not belong to this instance and schema."""
    if row.get('org') not in (None, org) or row.get('ring') not in (None, ring):
        return False
    location = document_location(row)
    if location:
        return location[1] == org and location[2] == ring
    return True


class DataController:

    def authorize_collection(self, portfolio, org, ring, verb):
        """Ask for ``collection:<verb>`` before doing work around a document call."""
        return self.AUC.authorize(
            portfolio, org,
            governed=('collection:' + verb, lambda: _collection_subject(
                self, {'portfolio': portfolio, 'org': org, 'ring': ring})),
        )

    def _governed(self, portfolio):
        auc = getattr(self, 'AUC', None)
        if getattr(auc, 'supports_policy_access', False) is not True:
            return False
        return auc.is_policy_governed(portfolio)

    def _slot_matches_version(self, handle, ring, current, row, slot, cache):
        """Leave out a document whose stored version maps this slot differently."""
        stored_version = row.get("blueprint_version")
        current_version = (current or {}).get("version")
        if not stored_version or stored_version == current_version:
            return True
        if stored_version not in cache:
            loaded = self.BPC.get_blueprint(handle, ring, stored_version)
            cache[stored_version] = loaded if isinstance(loaded, dict) else {}
        return same_slot(cache[stored_version], current, slot)

    def index_status(self, portfolio, ring):
        """Indexed fields, versions with another mapping, and documents still on one."""
        handle, blueprint = self._document_blueprint(portfolio, ring)
        if not isinstance(blueprint, dict) or blueprint.get("success") is False:
            return None
        current_sig_slots = {item["slot"]: item["field"] for item in indexed_fields(blueprint)}
        mapping, error = slot_mapping(blueprint)
        stale_versions = []
        listed = self.BPC.list_blueprint_versions(handle, ring) if hasattr(self.BPC, "list_blueprint_versions") else {}
        versions = listed.get("items") if isinstance(listed, dict) else []
        for version in versions or []:
            if not isinstance(version, dict):
                continue
            other, other_error = slot_mapping(version)
            if other_error or other != mapping:
                stale_versions.append(version.get("version"))
        stale_docs = 0
        try:
            for item in self.DAM.scan_projected(
                ["portfolio_index", "doc_index", "_id", "org", "ring", "portfolio", "blueprint_version"]
            ):
                location = document_location(item)
                if not location or location[0] != portfolio or location[2] != ring:
                    continue
                stored = item.get("blueprint_version")
                if stored and stored != blueprint.get("version"):
                    stale_docs += 1
        except Exception:
            stale_docs = None
        return {
            "indexed": indexed_fields(blueprint),
            "staleVersions": [item for item in stale_versions if item],
            "staleDocuments": stale_docs,
            "mappingError": error,
            "slots": current_sig_slots,
        }

    def _document_blueprint(self, portfolio, ring):
        """``(handle, blueprint)`` for a write."""
        if not self._governed(portfolio):
            handle = app_schemas.LEGACY_HANDLE
            return handle, self.BPC.get_blueprint(handle, ring, 'last')
        found = app_schemas.app_schema(self.BPC, portfolio, ring)
        if found is None:
            return portfolio, {'success': False, 'message': 'Document not found'}
        blueprint = dict(found)
        blueprint['name'] = ring
        blueprint['uri'] = blueprint.get('uri') or blueprint.get('irn') or f'irn:blueprint:{portfolio}:{ring}'
        return portfolio, blueprint

    def _run_graph_operation(self, op_name, operation):
        if not self.graph_db_enabled:
            return {'success': True, 'skipped': True, 'reason': 'Graph DB disabled by GRAPH_DB_ENABLED'}
        if not self.GRC:
            return {'success': True, 'skipped': True, 'reason': 'Graph controller not configured'}

        try:
            return operation()
        except ClientError as exc:
            error_code = exc.response.get('Error', {}).get('Code')
            if error_code == 'ResourceNotFoundException':
                self.logger.warning(f"Graph operation '{op_name}' skipped: graph table not found. {str(exc)}")
                return {'success': True, 'skipped': True, 'reason': 'Graph table not found', 'error': str(exc)}

            self.logger.error(f"Graph operation '{op_name}' failed with ClientError: {str(exc)}")
            return {'success': False, 'skipped': True, 'reason': 'Graph operation failed', 'error': str(exc)}
        except Exception as exc:
            self.logger.error(f"Graph operation '{op_name}' failed: {str(exc)}")
            return {'success': False, 'skipped': True, 'reason': 'Graph operation failed', 'error': str(exc)}

    def _run_search_operation(self, op_name, operation):
        """Best-effort inverted-index write. Never raises.

        This is the reverse index in `SEARCH_TABLE`, not the ring
        store and not the graph. A failure here means full-text search will
        not see this document until it is reindexed. The document itself is
        already saved.
        """
        table = str(setting(self.config, "SEARCH_TABLE") or "").strip()
        if not table or not self.search_controller or not self.search_controller.is_enabled():
            self.logger.warning(
                f"Search index operation '{op_name}' skipped: SEARCH_TABLE is not set"
            )
            return {
                'success': True,
                'skipped': True,
                'reason': 'Search index disabled: SEARCH_TABLE is not set',
                'table': table,
            }

        try:
            result = operation()
        except Exception as exc:
            self.logger.error(
                f"Search index operation '{op_name}' failed on table '{table}': {exc}"
            )
            return {
                'success': False,
                'skipped': True,
                'reason': 'Search index operation failed',
                'error': str(exc),
                'table': table,
            }

        if not isinstance(result, dict):
            return {'success': True, 'table': table}

        if result.get('success') is False:
            message = result.get('message') or 'Search index operation failed'
            self.logger.error(
                f"Search index operation '{op_name}' failed on table '{table}': {message}"
            )
            return {
                'success': False,
                'skipped': True,
                'reason': message,
                'error': message,
                'table': table,
            }

        out = dict(result)
        out.setdefault('table', table)
        return out

    def _run_vector_operation(self, op_name, operation):
        """Best-effort Vector DB write. Never raises. Does not fail the document."""
        if not self.vector_controller or not self.vector_index_service:
            return {'success': True, 'skipped': True, 'reason': 'Vector controller not configured'}
        try:
            result = operation()
        except Exception as exc:
            self.logger.error(f"Vector operation '{op_name}' failed: {exc}")
            return {
                'success': False,
                'skipped': True,
                'reason': 'Vector operation failed',
                'error': str(exc),
            }
        if not isinstance(result, dict):
            return {'success': True}
        if result.get('success') is False:
            message = result.get('error') or result.get('message') or 'Vector operation failed'
            self.logger.error(f"Vector operation '{op_name}' failed: {message}")
            return {
                'success': False,
                'skipped': True,
                'reason': message,
                'error': message,
            }
        return result

    def _extract_blueprint_handle(self, item):
        if not isinstance(item, dict):
            return None
        uri = item.get('blueprint') or (item.get('attributes') or {}).get('blueprint')
        if not isinstance(uri, str) or '/_blueprint/' not in uri:
            return None
        tail = uri.split('/_blueprint/', 1)[1]
        parts = [p for p in tail.split('/') if p]
        if len(parts) < 2:
            return None
        return parts[0]

    def _sync_document_vector(self, portfolio, org, ring, doc_id, attributes, verb, item=None):
        return self.vector_index_service.sync_document(
            self.vector_controller,
            portfolio=portfolio,
            org=org,
            ring=ring,
            doc_id=doc_id,
            attributes=attributes,
            verb=verb,
            blueprint_handle=self._extract_blueprint_handle(item or {}),
        )

    def _note_side_effect_warnings(self, result):
        """Surface a failed index or graph sync without failing the document write."""
        warnings = []
        search = result.get('search')
        if isinstance(search, dict) and search.get('success') is False:
            detail = (
                search.get('error')
                or search.get('reason')
                or search.get('message')
                or 'unknown error'
            )
            warnings.append(f"Search index was not updated: {detail}")
        graph = result.get('graph')
        if isinstance(graph, dict) and graph.get('success') is False:
            detail = (
                graph.get('error')
                or graph.get('reason')
                or graph.get('message')
                or 'unknown error'
            )
            warnings.append(f"Graph edges were not updated: {detail}")
        vector = result.get('vector')
        if isinstance(vector, dict) and vector.get('success') is False:
            detail = (
                vector.get('error')
                or vector.get('reason')
                or vector.get('message')
                or 'unknown error'
            )
            warnings.append(f"Vector index was not updated: {detail}")
        if warnings:
            result['warnings'] = warnings
            self.logger.warning(
                f"Document write succeeded; side effects incomplete: {'; '.join(warnings)}"
            )
        return result

    def _share_auth_controller(self):
        """Give search, graph, and vector the same AuthController as the document write."""
        search_controller = getattr(self, "search_controller", None)
        if search_controller is not None:
            search_controller.AUC = self.AUC
        graph_controller = getattr(self, "GRC", None)
        if graph_controller is not None:
            graph_controller.AUC = self.AUC
        vector_controller = getattr(self, "vector_controller", None)
        if vector_controller is not None:
            vector_controller.AUC = self.AUC

    def set_invocation_jwt_claims(self, jwt_claims):
        """Forward Docker/Lambda JWT so @authorize on writes sees the caller."""
        self.AUC.set_invocation_jwt_claims(jwt_claims)

    def _sync_saved_document(self, result, portfolio, org, ring, doc_id, item, verb):
        """Index and graph-sync a document that is already stored.

        Each side effect is isolated. A search-index failure must not skip
        graph sync, and a graph failure must not skip the search index.
        Neither may change `result['success']`.
        """
        if self._governed(portfolio):
            skipped = {'success': True, 'skipped': True, 'reason': 'Not available under the policy access model'}
            for name in ('search', 'graph', 'vector'):
                result[name] = dict(skipped)
            return result
        # DELETE receives the pre-delete attribute bag (get_a_b_c returns
        # attributes flattened, not nested under `attributes`). POST/PUT
        # receive the stored document.
        if verb == 'DELETE':
            attributes = item if isinstance(item, dict) else {}
        else:
            attributes = item.get('attributes', {}) if isinstance(item, dict) else {}
        if verb == 'DELETE':
            result['search'] = self._run_search_operation(
                'delete_document (DELETE)',
                lambda: self.search_controller.delete_document(portfolio, org, ring, doc_id),
            )
            result['graph'] = self._run_graph_operation(
                'remove_document_graph_edges (DELETE)',
                lambda: self.GRC.remove_document_graph_edges(
                    portfolio, org, ring, doc_id, attributes,
                ),
            )
            result['vector'] = self._run_vector_operation(
                'sync_document_vector (DELETE)',
                lambda: self._sync_document_vector(
                    portfolio, org, ring, doc_id, attributes, 'DELETE', item,
                ),
            )
        else:
            result['search'] = self._run_search_operation(
                f'index_document ({verb})',
                lambda: self.search_controller.index_document(portfolio, org, ring, item),
            )
            result['graph'] = self._run_graph_operation(
                f'sync_document_graph_edges ({verb})',
                lambda: self.GRC.sync_document_graph_edges(
                    portfolio, org, ring, doc_id, attributes,
                ),
            )
            result['vector'] = self._run_vector_operation(
                f'sync_document_vector ({verb})',
                lambda: self._sync_document_vector(
                    portfolio, org, ring, doc_id, attributes, verb, item,
                ),
            )
        return self._note_side_effect_warnings(result)

    def __init__(self, config=None, tid=None, ip=None):
        self.config = config or {}
        self.logger = get_logger()
        self.search_controller = None
        self.vector_controller = None
        self.vector_index_service = None
        self.GRC = None
        self.DAM = DataModel(config=self.config, tid=tid, ip=ip)
        self.BPC = BlueprintController(config=self.config, tid=tid, ip=ip)
        self.AUC = AuthController(config=self.config, tid=tid, ip=ip)
        self.search_controller = SearchController(config=self.config)
        self.vector_controller = VectorController(config=self.config)
        self.vector_index_service = VectorIndexService(config=self.config)
        self.graph_db_enabled = self.config.get('GRAPH_DB_ENABLED', True)
        if not isinstance(self.graph_db_enabled, bool):
            raise ValueError("GRAPH_DB_ENABLED must be a boolean (True/False)")
        if self.graph_db_enabled and setting(self.config, "GRAPH_TABLE"):
            self.GRC = GraphController(config=self.config)
        # One auth identity for the document, the index, and the edges.
        # Separate controllers would authorize the ring write and then refuse
        # the side effects for the same caller (no JWT on a worker thread).
        self._share_auth_controller()
        
            
        
    def _refresh_s3_cache_impl(self, portfolio, org, ring, sort=None):
        if not setting(self.config, "FILES_BUCKET"):
            raise ValueError("FILES_BUCKET not found in config")
        files = FilesModel(config=self.config)
        self.logger.debug('Refreshing s3 cache')
        response = []
        max_iterations = 50
        limit = 249
        iterations = 0
        lastkey = None

        file_path = f'data/{portfolio}/{org}/{ring}'

        while True:
            iterations += 1
            self.logger.debug("Iteration:" + str(iterations))

            partial_response = DataController.get_a_b.__wrapped__(self, portfolio, org, ring, limit, lastkey, sort)
            response.extend(partial_response['items'])
            lastkey = partial_response.get('last_id')

            if lastkey is None or iterations >= max_iterations:
                break

        result = {
            "items": response,
            "last_id": None,
            "success": True
        }

        files.put_json(file_path, result, default=_cache_json_default)

        return result, 201

    @_collection_access('refresh', return_status=True)
    def refresh_s3_cache(self, portfolio, org, ring, sort=None):
        return self._refresh_s3_cache_impl(portfolio, org, ring, sort)

    
    
    def sanitize(self, obj):
        """Recursively normalize numeric values for DynamoDB writes."""
        if isinstance(obj, list):
            return [self.sanitize(x) for x in obj]
        if isinstance(obj, dict):
            return {k: self.sanitize(v) for k, v in obj.items()}
        if isinstance(obj, float):
            return Decimal(str(obj))
        if isinstance(obj, Decimal):
            return obj
        if isinstance(obj, int):
            return obj
        return obj
        
            
    
    def generate_index_string_x(self,blueprint,item_values):
        # Check if blueprint has an "indexes" key
        indexes = blueprint.get('indexes')
        if indexes is None:
            return False  # No index string needs to be generated if "indexes" doesn't exist

        # Ensure "indexes" has a "path" key and it is a list
        path = indexes.get('path')
        if not isinstance(path, list):
            return False  # Invalid indexes object, exit with False

        # Check if all fields in the path exist in the blueprint's fields
        valid_fields = {field['name'] for field in blueprint.get('fields', [])}
        for field_name in path:
            if field_name not in valid_fields:
                # Log an error and exit gracefully
                print(f"Error: Field '{field_name}' does not exist in the blueprint.")
                return False

        # Start building the index string with the constant prefix
        index_string = "irn:h_index:"

        # Iterate through the path list and construct the index string
        for field_name in path:
            # Determine the resource name by removing the '_id' suffix
            resource_name = field_name.replace('_id', '')

            # Append resource name to the index string
            index_string += resource_name + ":"

            # Get the value of the field from item_values
            if field_name not in item_values:
                # Log an error and exit gracefully
                print(f"Error: Field '{field_name}' not found in item_values.")
                return False
            
            index_value = item_values[field_name]
            if isinstance(index_value, dict):
                extracted = self._extract_reference_value(index_value)
                if extracted:
                    index_value = extracted
            index_string += str(index_value) + ":"

        # Remove the trailing colon from the constructed index string
        index_string = index_string.rstrip(":")

        # Append the blueprint name (current resource name) to the index string
        index_string += f":{blueprint.get('name')}"

        # Check if there's a "time" key in the indexes dictionary
        
        time_fields = indexes.get('time', [])
        if isinstance(time_fields, list):
            safe_values = []

            # Compare and validate each field in the time list
            for time_field in time_fields:
                if time_field in valid_fields and time_field in item_values:
                    # Get the value from item_values
                    field_value = item_values[time_field]

                    # Make the field value safe by allowing only alphanumeric characters and replacing spaces with underscores
                    safe_value = re.sub(r'[^a-zA-Z0-9]', '_', field_value)
                    safe_values.append(safe_value)
                else:
                    safe_values.append('_')

            # If we have valid time field values, concatenate them
            if safe_values:
                # Join values with an underscore if more than one
                concatenated_values = ":".join(safe_values)

                # Get the current timestamp in Unix epoch (seconds)
                current_timestamp = int(datetime.now().timestamp())

                # Create the final timestamp string with field values and the current timestamp
                timestamp_string = f"{concatenated_values}:{current_timestamp}"

                # Concatenate the timestamp string to the index string with a dot
                index_string += f".{timestamp_string}"

        return index_string
    
   
    def generate_index_string(self, blueprint, org, item_values, item=None, stored=None):
        """Slot keys for one document. A missing value leaves that slot empty."""
        return slot_keys(blueprint, item_values, item=item, stored=stored)

    def _apply_slot_keys(self, item, keys):
        for attr in SLOT_ATTRS:
            value = (keys or {}).get(attr)
            if value:
                item[attr] = value
            elif attr in item:
                del item[attr]
        if "path_index" in item:
            del item["path_index"]

    def _is_multiple_cardinality(self, field):
        cardinality = str(field.get('cardinality', 'single')).strip().lower()
        return cardinality in ('multiple', 'multi')

    def _is_object_source_definition(self, field):
        source = field.get('source')
        if not isinstance(source, dict):
            return False
        target = source.get('target')
        return isinstance(target, str) and target.strip()

    def _extract_reference_value(self, item):
        if isinstance(item, dict):
            candidates = [
                item.get('value'),
                item.get('id'),
                item.get('_id'),
            ]
            target_obj = item.get('target')
            if isinstance(target_obj, dict):
                candidates.extend(
                    [
                        target_obj.get('id'),
                        target_obj.get('_id'),
                        target_obj.get('value'),
                    ]
                )
            for candidate in candidates:
                if candidate is None or isinstance(candidate, (dict, list)):
                    continue
                candidate_str = str(candidate).strip()
                if candidate_str:
                    return candidate_str
            return ''

        if item is None:
            return ''
        item_str = str(item).strip()
        return item_str

    def _normalize_reference_object(self, field, item):
        source = field.get('source') if isinstance(field, dict) else {}
        source = source if isinstance(source, dict) else {}
        attribute_keys_raw = source.get('attributes')
        if not isinstance(attribute_keys_raw, list):
            attribute_keys_raw = source.get('qualifiers')
        attribute_keys = (
            [str(key).strip() for key in attribute_keys_raw if str(key).strip()]
            if isinstance(attribute_keys_raw, list)
            else []
        )
        source_labels_raw = source.get('label')
        source_labels = (
            [str(label).strip() for label in source_labels_raw if str(label).strip()]
            if isinstance(source_labels_raw, list)
            else (
                [token.strip() for token in source_labels_raw.split(',') if token and token.strip()]
                if isinstance(source_labels_raw, str) and source_labels_raw.strip()
                else []
            )
        )

        ref_value = self._extract_reference_value(item)
        if not ref_value:
            return None

        normalized = dict(item) if isinstance(item, dict) else {}
        normalized['value'] = ref_value
        if source_labels:
            normalized.setdefault('label', source_labels[:2])

        incoming_attributes = normalized.get('attributes')
        if not isinstance(incoming_attributes, dict):
            incoming_attributes = normalized.get('qualifiers') if isinstance(normalized.get('qualifiers'), dict) else {}
        attributes = dict(incoming_attributes) if isinstance(incoming_attributes, dict) else {}
        for attribute_key in attribute_keys:
            attributes.setdefault(attribute_key, '')
        attributes = self._strip_link_projection_bag(attributes)
        if attributes or attribute_keys:
            normalized['attributes'] = attributes
            normalized.pop('qualifiers', None)

        if isinstance(normalized.get('properties'), dict) and 'extras' not in normalized:
            normalized['extras'] = normalized.pop('properties')
        if isinstance(normalized.get('extras'), dict):
            extras = self._strip_link_projection_bag(normalized.get('extras'))
            if extras:
                normalized['extras'] = extras
            else:
                normalized.pop('extras', None)

        return normalized

    @staticmethod
    def _strip_link_projection_bag(bag):
        if not isinstance(bag, dict):
            return {}
        cleaned = {}
        for key, value in bag.items():
            key_str = str(key)
            if key_str.startswith('to.') or key_str.startswith('from.'):
                continue
            if key_str in {'target_native_id', 'value'}:
                continue
            cleaned[key_str] = value
        return cleaned

    def _normalize_source_reference_value(self, field, parsed_value):
        if not self._is_object_source_definition(field):
            return parsed_value

        if self._is_multiple_cardinality(field):
            values = parsed_value if isinstance(parsed_value, list) else [parsed_value]
            normalized_values = []
            for value in values:
                normalized_item = self._normalize_reference_object(field, value)
                if normalized_item is not None:
                    normalized_values.append(normalized_item)
            return normalized_values

        normalized_item = self._normalize_reference_object(field, parsed_value)
        return normalized_item if normalized_item is not None else {}

    def _normalize_multiple_input(self, raw_value, field_type):
        if raw_value is None:
            return []

        if isinstance(raw_value, list):
            if field_type == 'array':
                if len(raw_value) == 0:
                    return []
                # Backward compatible: raw list can be either one array value or list of arrays.
                if any(isinstance(entry, list) for entry in raw_value):
                    return raw_value
                return [raw_value]
            return raw_value

        if isinstance(raw_value, str):
            stripped = raw_value.strip()
            if stripped == '':
                return []
            if field_type == 'array':
                try:
                    parsed = json.loads(stripped)
                    if isinstance(parsed, list) and (len(parsed) == 0 or any(isinstance(entry, list) for entry in parsed)):
                        return parsed
                except Exception:
                    pass

        return [raw_value]

    def _parse_scalar_field_value(self, field, raw_value, strict_numbers=False):
        field_type = field.get('type')

        if field_type == 'object':
            try:
                if isinstance(raw_value, dict):
                    return raw_value
                if raw_value is None:
                    return {}
                return json.loads(str(raw_value).strip())
            except Exception:
                if raw_value in ('', None):
                    return {}
                return str(raw_value).strip()

        if field_type == 'array':
            try:
                if isinstance(raw_value, list):
                    return raw_value
                if raw_value is None or (isinstance(raw_value, str) and not str(raw_value).strip()):
                    return []
                return json.loads(str(raw_value).strip())
            except json.JSONDecodeError:
                if raw_value is None or (isinstance(raw_value, str) and not str(raw_value).strip()):
                    return []
                try:
                    converted_json = convert_js_to_json(str(raw_value).strip())
                    return json.loads(converted_json)
                except Exception:
                    try:
                        converted_json = convert_js_to_json_advanced(str(raw_value).strip())
                        return json.loads(converted_json)
                    except Exception:
                        try:
                            converted_json = convert_js_to_json_robust(str(raw_value).strip())
                            return json.loads(converted_json)
                        except Exception:
                            try:
                                converted_json = convert_js_to_json_simple(str(raw_value).strip())
                                return json.loads(converted_json)
                            except Exception:
                                return str(raw_value).strip()
            except Exception:
                if raw_value is None or (isinstance(raw_value, str) and not str(raw_value).strip()):
                    return []
                return str(raw_value).strip()

        if field_type == 'timestamp':
            if raw_value is None:
                return None
            raw_str = str(raw_value).strip()
            if raw_str == '':
                return None
            try:
                float_value = float(raw_str)
                timestamp_value = int(float_value)
                if timestamp_value >= 0:
                    if timestamp_value < 1000000000:
                        timestamp_value *= 1000
                    return timestamp_value
                return None
            except (ValueError, OverflowError):
                try:
                    date_value = datetime.strptime(raw_str, '%Y-%m-%d')
                    return int(date_value.timestamp() * 1000)
                except ValueError:
                    return None

        if field_type == 'string':
            # For source-governed relationship fields, allow clients to submit
            # structured objects (value/label/qualifiers). Keep plain string
            # ids fully backward compatible.
            if self._is_object_source_definition(field) and isinstance(raw_value, dict):
                return raw_value
            # Structured payloads into string fields (e.g. schd_tools.input):
            # persist JSON text, not Python str(dict) which uses single quotes
            # and breaks json.loads consumers (Dumbo tool schemas).
            if isinstance(raw_value, (dict, list)):
                return json.dumps(raw_value, ensure_ascii=False)
            return str(raw_value).strip() if raw_value not in (None, '') else ''

        if field_type in ('number', 'integer', 'float'):
            if raw_value is None or (isinstance(raw_value, str) and not str(raw_value).strip()):
                return None
            try:
                raw_str = str(raw_value).strip()
                if field_type == 'integer':
                    return int(float(raw_str))
                if field_type == 'float':
                    return Decimal(raw_str)
                return Decimal(raw_str) if '.' in raw_str else int(raw_str)
            except Exception:
                if strict_numbers:
                    raise ValueError('Invalid number format')
                return None

        return str(raw_value).strip() if raw_value not in (None, '') else None

    def _parse_field_value(self, field, raw_value, strict_numbers=False):
        parsed_output = None
        if self._is_multiple_cardinality(field):
            normalized_values = self._normalize_multiple_input(raw_value, field.get('type'))
            parsed_values = [
                self.sanitize(self._parse_scalar_field_value(field, value, strict_numbers=strict_numbers))
                for value in normalized_values
            ]
            parsed_output = parsed_values
        else:
            parsed_output = self.sanitize(
                self._parse_scalar_field_value(field, raw_value, strict_numbers=strict_numbers)
            )

        parsed_output = self._normalize_source_reference_value(field, parsed_output)
        return self.sanitize(parsed_output)

    def construct_post_item(self,portfolio,org,ring,payload):
        '''
        Creates a new item following the blueprint fields and data submitted via the request.

        @IN:
          
          portfolio = (string)
          org = (string)
          ring= (string)
          payload = (dict)

        @OUT:
          ok:(item_id)
          ko:False

        @COLLATERAL:
          - Create new document in DB
          - Increase item count in userdoc

        '''

        handle, blueprint = self._document_blueprint(portfolio, ring)

        if not isinstance(blueprint, dict) or blueprint.get('success') is False or 'fields' not in blueprint:
            missing = (
                blueprint.get('message', 'unknown')
                if isinstance(blueprint, dict)
                else 'not a blueprint document'
            )
            raise ValueError(
                f"Blueprint for ring '{ring}' not found or invalid ({missing}). "
                f"Expected irn:blueprint:{handle}:{ring} with a 'fields' array in {setting(self.config, 'BLUEPRINT_TABLE', 'blueprints table')}."
            )

        item_values = {}
        #rich_values = {}
        #history_values = {}
        #flag_values = {}
        fields = blueprint['fields']

        
        self.logger.debug("post_a_b raw arguments from the Form fields:"+str(payload))


        for field in fields:
       
            #DATA

            self.logger.debug(field['name'])

            #Verify submitted field exists in the blueprint
            new_raw = ''
            if field['name'] in payload:
                new_raw = payload.get(field['name'])
                self.logger.debug('Using: '+str(field['name'])+':'+str(new_raw))        
            else:
                # Instead of skipping we put the field's default value
                new_raw = field.get('default', '')
                self.logger.debug('Inserting default value for field '+str(field['name'])+': '+str(new_raw))
                

            item_values[field['name']] = self._parse_field_value(field, new_raw)


        item = {}

        item['added'] = datetime.now().isoformat()
        item['modified'] = datetime.now().isoformat()
        item['license'] = 'CC BY'
        item['public'] = False
        item['blueprint'] = blueprint['uri']
        item['portfolio'] = portfolio
        item['org'] = org
        item['ring'] = ring
        item['blueprint_version'] = blueprint['version']

        if 'singleton' in blueprint and blueprint['singleton'] is True:
            item['_id'] = "00000000-0000-0000-0000-000000000000"
        else:   
            item['_id'] = str(uuid.uuid4())
            
        item['attributes'] = item_values  
        
        
        self._apply_slot_keys(item, self.generate_index_string(blueprint, org, item_values, item=item))
        return item



    def construct_put_item(self,portfolio,org,ring,idx,payload):
        '''
        Creates an updated item based on an existing item following the blueprint .
        Notice that the payload contains only the fields that have been changed.
        This function completes the rest of the item based on the existing document.

        @NOTES:
          - "request.url" are the arguments that come via url
          - "request.form" are the arguments that come via form


        @IN:
          request.url = {(string):(string),}
          request.form = {(string):(string),}
          portfolio = (string)
          org = (string)
          ring = (string)
          idx = (string)

        @OUT:
          ok:(item_id)
          ko:False

        @COLLATERAL:
          - Update document in DB

        '''
        print(f'Running construct_put_item for {portfolio}/{org}/{ring}/{idx}. Payload {payload}')

        #1. Pull the document that we need to update
        updated_item = self.DAM.get_a_b_c(portfolio,org,ring,idx) 
        #self.logger.debug('Item from DB:'+str(updated_item))

        #2. Pull the Blueprint listed in that document
  
        handle, blueprint = self._document_blueprint(portfolio, ring)
        if not isinstance(blueprint, dict) or blueprint.get('success') is False or 'fields' not in blueprint:
            missing = (
                blueprint.get('message', 'unknown')
                if isinstance(blueprint, dict)
                else 'not a blueprint document'
            )
            raise ValueError(
                f"Blueprint for ring '{ring}' not found or invalid ({missing}). "
                f"Expected irn:blueprint:{handle}:{ring} with a 'fields' array."
            )
        fields = blueprint['fields']

        #3. Convert incoming request payload to JSON
   
        #self.logger.debug('CPI Payload:'+str(payload))
        #print(f"CPI TYPE:{type(payload).__name__}")
        #self.logger.debug(blueprint['fields']) 

        #4. Check that the payload follows the Blueprint
        putNeeded = False

        # Normalize legacy scalar values when blueprint now expects cardinality=multiple.
        attributes = updated_item.get('attributes')
        if not isinstance(attributes, dict):
            updated_item['attributes'] = {}
            attributes = updated_item['attributes']

        before = self.sanitize(attributes)
        changed = set()

        for field in fields:
            if not self._is_multiple_cardinality(field):
                continue
            field_name = field.get('name')
            if field_name not in attributes:
                continue
            existing_value = attributes.get(field_name)
            if existing_value is None or isinstance(existing_value, list):
                continue
            attributes[field_name] = [self.sanitize(existing_value)]
            putNeeded = True

        for field in fields:
            self.logger.debug('>>:'+field['name']) 
            if field['name'] in payload:
                self.logger.debug('Found:'+field['name']) 
                # Attribute exists in the blueprint
                new_raw = payload.get(field['name'])
                is_multiple = self._is_multiple_cardinality(field)
                normalized_values = self._normalize_multiple_input(new_raw, field.get('type')) if is_multiple else None

                if field.get('required'):
                    if is_multiple:
                        if len(normalized_values) == 0:
                            self.logger.debug('Attribute is required:'+field['name'])
                            return {'error':'Attribute is required'}
                    else:
                        if new_raw is None or (isinstance(new_raw, str) and len(new_raw.strip()) == 0):
                            self.logger.debug('Attribute is required:'+field['name'])
                            return {'error':'Attribute is required'}

                try:
                    updated_item['attributes'][field['name']] = self._parse_field_value(
                        field,
                        new_raw,
                        strict_numbers=True
                    )
                    changed.add(field['name'])
                    putNeeded = True
                except ValueError as parse_error:
                    return {'error': str(parse_error)}
                  
        if not putNeeded:
            return {'error':'Attributes not recognized'}
        
        
        #6. Return to save document to DB
        #updated_item['modified'] = datetime.now().isoformat()
        #print('CPI > OUTPUT:')
        #print(updated_item)
        
        updated_item = self.sanitize(updated_item)
        updated_item['blueprint_version'] = blueprint.get('version') or updated_item.get('blueprint_version')

        def build_index(values, stored):
            return self.generate_index_string(blueprint, org, values, item=stored, stored=stored)

        self._apply_slot_keys(updated_item, build_index(updated_item['attributes'], updated_item))
        return ReindexedUpdate(updated_item, before, changed, build_index)
    
        
        
    @_collection_access('query', scope_param='query')
    def get_a_b_query(self,query):
        if self.ring_is_deleted(query.get('portfolio'), query.get('org'), query.get('ring')):
            return self._deleted_collection()
        
        '''
        Incoming query object must have the following shape
            {
            'portfolio':<portfolio_id>,
            'org':<org_id>,
            'ring':<ring_id>,
            'operator':<begins_with|chrono|greater_than|less_than|equal_to>,
            'value':<value>,
            'limit':<page_limit>,
            'lastkey':<page_lastkey>,
            'sort': <asc|desc>
            }
        '''
        
        
        #prefix = f'irn:h_index:{org}:{ring}:{index_tail}'
        
        if 'operator' not in query or not query['operator']:
            return {'success':False,'message':'No query'}
            
        operator = query['operator']
        handle, blueprint = self._document_blueprint(query.get('portfolio'), query.get('ring'))
        if not isinstance(blueprint, dict) or blueprint.get('success') is False:
            return {'success': False, 'message': 'Schema was not found', 'status': 404}
        mapping, error = slot_mapping(blueprint)
        if error:
            return {'success': False, 'message': error, 'status': 400}
        field = query.get('index')
        indexed = indexed_fields(blueprint)
        if not field and len(indexed) == 1:
            field = indexed[0]['field']
        if not field and mapping.get('a') == '':
            slot = 'a'
        else:
            slot = slot_for_field(blueprint, field) if field else None
        if not slot:
            names = ', '.join(item['field'] for item in indexed) or 'none'
            return {
                'success': False,
                'message': f'Field is not indexed. Indexed fields: {names}',
                'status': 400,
            }
        query = dict(query)
        query['slot'] = slot
        query['index'] = field

        # SWITCH
        # The index begins with ...
        if operator=='begins_with':

            response = self.DAM.get_a_b_beginswith(query)

        # The index is a timestamp, return results in chronological order
        if operator=='chrono':

            response = self.DAM.get_a_b_beginswith(query)
        
        # The index is numeric, return anything greater than ...
        if operator=='greater_than':
            
            response = self.DAM.get_a_b_greaterthan(query)
        
        # The index is numeric, return anything less than ...
        if operator=='less_than':
            
            response = self.DAM.get_a_b_lessthan(query)
        
        # The index is equal to ...
        if operator=='equal_to':
            
            response = self.DAM.get_a_b_equalto(query)
            
            
        items = []
        #response = self.DAM.get_a_b(portfolio,org,ring,limit=limit,lastkey=lastkey)
        result = {}
        if 'error' in response:
            self.logger.error(response['error'])
            
            result['success'] = False
            result['message'] = 'Items could not be retrieved(@get_a_b_query)'
            result['error'] = response['error']
            status = 400
            return result

        versions = {}
        i=0
        for row in response['items']:
            if not _row_in_scope(row, query.get('org'), query.get('ring')):
                continue
            if not self._slot_matches_version(handle, query.get('ring'), blueprint, row, slot, versions):
                continue

            i += 1

            item = {}
            if isinstance(row.get("attributes"), dict):
                item = dict(row["attributes"])
            else:
                item = {
                    k: v
                    for k, v in row.items()
                    if k
                    not in {
                        "portfolio_index",
                        "doc_index",
                        "added",
                        "modified",
                        "license",
                        "public",
                        "blueprint",
                        "portfolio",
                        "org",
                        "ring",
                        "blueprint_version",
                        "path_index",
                        *SLOT_ATTRS,
                    }
                }
            item["_id"] = row.get("_id") or item.get("_id")
            item["blueprint_version"] = row.get("blueprint_version") or ""

            if 'modified' in row:
                item['_modified'] = row['modified']
            else:
                item['_modified'] = ''

            item['_index'] = row.get(slot_attr(slot), '') if slot else ''

            if item:
                items.append(item)


        last_id = response['lastkey']
                       
        
        result['success'] = True
        result['items'] = items
        result['last_id'] = last_id
        
        self.logger.debug('NUMBER OF ITEMS (QUERY):'+str(i))
        
        return result
        
        

    @_collection_access('query')
    def get_a_b(self,portfolio,org,ring,limit=1000,lastkey=None,sort=None):
        '''
        Get page of items

        @NOTES:
          - The "human" parameter determines whether ids or labels are returned as keys

        @IN:
          portfolio = (string)
          org = (string)
          ring = (string)
          limit = (integer)
          lastkey = (string)
          endkey = (string)
          sort = (string)

        @OUT:
          [{(item)}]

        '''
        if self.ring_is_deleted(portfolio, org, ring):
            return self._deleted_collection()
        items = []

        response = self.DAM.get_a_b(portfolio,org,ring,limit=limit,lastkey=lastkey)
        
        #self.logger.debug(f'RRR2: {result}')

        result = {}
        if 'error' in response:
            self.logger.error(response['error'])
            
            result['success'] = False
            result['message'] = 'Items could not be retrieved (@get_a_b)'
            result['error'] = response['error']
            status = 400
            return result

        i=0
        for row in response['items']:

            i += 1

            item = {}
            if isinstance(row.get("attributes"), dict):
                item = dict(row["attributes"])
            else:
                item = {
                    k: v
                    for k, v in row.items()
                    if k
                    not in {
                        "portfolio_index",
                        "doc_index",
                        "added",
                        "modified",
                        "license",
                        "public",
                        "blueprint",
                        "portfolio",
                        "org",
                        "ring",
                        "blueprint_version",
                        "path_index",
                        *SLOT_ATTRS,
                    }
                }
            item["_id"] = row.get("_id") or item.get("_id")
            item["blueprint_version"] = row.get("blueprint_version") or ""

            if 'modified' in row:
                item['_modified'] = row['modified']
            else:
                item['_modified'] = ''

            item['_index'] = next((row[attr] for attr in SLOT_ATTRS if row.get(attr)), '')

            if item:
                items.append(item)
                
        '''result = {
                'items': items,
                'lastkey': endkey  # This will be passed as 'lastkey' in the next call if needed
            }'''
                    
        last_id = response['last_id']
                      
        if len(items)>1 and sort:
            items = sorted(items, key=lambda item: item[sort], reverse=True)
            
        
        result['success'] = True
        result['items'] = items
        result['last_id'] = last_id
        
        self.logger.debug('NUMBER OF ITEMS:'+str(i))
        
        return result

    def ring_is_deleted(self, portfolio, org, ring):
        """True when the collection entity, or a legacy ring, is tombstoned."""
        for entity_type, id_key in (('collection', 'collection_id'), ('ring', 'ring_id')):
            try:
                found = self.AUC.get_entity(
                    entity_type,
                    portfolio_id=portfolio,
                    org_id=org,
                    include_deleted=True,
                    **{id_key: ring},
                )
            except Exception:
                continue
            if found and found.get('success'):
                return entity_is_deleted(found.get('document'))
        return False

    def _deleted_collection(self):
        return {
            'success': False,
            'message': 'Collection is deleted',
            'error': {'type': 'CollectionDeleted', 'message': 'Collection is deleted'},
            'status': 409,
        }

    def _note_document_count(self, portfolio, org, ring, delta):
        try:
            noted = self.AUC.adjust_document_count(portfolio, org, ring, delta)
            if not noted.get('success'):
                self.logger.info('document_count not adjusted: %s', noted.get('message'))
        except Exception as exc:
            self.logger.info('document_count not adjusted: %s', exc)
    


    @_collection_access('post', return_status=True)
    def post_a_b(self,portfolio,org,ring,payload,document_id=None):
        '''
        Creates new item
        '''
        if self.ring_is_deleted(portfolio, org, ring):
            return self._deleted_collection(), 409
        try:
            item = self.construct_post_item(portfolio,org,ring,payload)
            if document_id:
                item['_id'] = str(document_id)
            
            self.logger.debug('Prepared Item:'+str(item))

            response = self.DAM.post_a_b(portfolio,org,ring,item)

            result = {}
            status = 0

            if 'error' not in response:
                result['success'] = True
                result['message'] = 'Item saved (POST)'
                result['path'] = str(portfolio+'/'+org+'/'+ring+'/'+item['_id'])
                result['item'] = item
                status = 200
                self._note_document_count(portfolio, org, ring, 1)
                self._sync_saved_document(
                    result, portfolio, org, ring, item['_id'], item, 'POST',
                )

            else:
                result['success'] = False
                result['message'] = 'Item could not be saved'
                result['error'] = response['error']
                status = 400
            
            self.logger.debug('Returned object:'+str(result))
            
            return result, status
            
        except Exception as e:
            self.logger.error(f'Error in post_a_b: {str(e)}')
            result = {
                'success': False,
                'message': 'Item could not be saved due to an exception',
                'error': str(e)
            }
            status = 500
            return result, status


    
    @_collection_access('get')
    def get_a_b_c(self,portfolio,org,ring,idx):
        '''
        Gets an existing item
        '''
        if self.ring_is_deleted(portfolio, org, ring):
            return self._deleted_collection()
        self.logger.debug('IDX:'+str(idx))
        
        response = self.DAM.get_a_b_c(portfolio,org,ring,idx)

        result = {}

        if 'error' in response:                    
            result['success'] = False
            result['message'] = 'Item could not be retrieved'
            result['error'] = response['error']
            status = 400

        elif 'attributes' not in response:
            result['success'] = False
            result['message'] = 'Item could not be retrieved, No Attributes'
            result['error'] = response['error']
            status = 400

        else:
            result = response['attributes']
            result['_id'] = response['_id']
            result['blueprint_version'] = response.get('blueprint_version') or ''
            
            if 'modified' in response:
                result['_modified'] = response['modified']
            else:
                result['_modified'] = ''
                
            result['_index'] = next((response[attr] for attr in SLOT_ATTRS if response.get(attr)), '')
            
            
            if 'modified' in response:
                result['_modified'] = response['modified']
            else:
                result['_modified'] = ''
        
        

        self.logger.debug('Returned object:'+str(result))
        
        return result
    


    @_collection_access('put', return_status=True)
    def put_a_b_c(self,portfolio,org,ring,idx,payload):
        '''
        Partial updates to an existing document. 
        FE only needs to send the field to be updated. No need to send the entire document.
        '''
        if self.ring_is_deleted(portfolio, org, ring):
            return self._deleted_collection(), 409
        result = {}

        #self.logger.debug('Icoming put object:'+str(payload))
        if self._governed(portfolio):
            stored = self.DAM.get_a_b_c(portfolio, org, ring, idx)
            if 'error' in stored:
                return {'success': False, 'message': 'Item could not be retrieved', 'error': stored['error']}, 404
            try:
                item = self.construct_put_item(portfolio,org,ring,idx,payload)
            except ValueError as exc:
                item = {'error': str(exc)}
        else:
            item = self.construct_put_item(portfolio,org,ring,idx,payload)

        if 'error' in item:
            self.logger.debug(str(item))
            result['success'] = False
            result['message'] = 'Item could not be saved'
            result['error'] = item['error']
            status = 400
            return result, status
    
        self.logger.debug('Updating Item:'+str(item))
        response = self.DAM.put_a_b_c(portfolio,org,ring,idx,item)
        
        #self.logger.debug('Update response:'+str(response))


        if 'error' not in response:
            result['success'] = True
            result['message'] = 'Item saved (PUT)'
            result['path'] = str(portfolio+'/'+org+'/'+ring+'/'+idx)
            status = 200
            self.logger.debug('Returned object:'+str(result))
            self._sync_saved_document(result, portfolio, org, ring, idx, item, 'PUT')

            return result, status

        else:
            result['success'] = False
            result['message'] = 'Item could not be saved'
            result['error'] = response['error']
            status = 500
            self.logger.debug('Returned object:'+str(result))

            return result, status

    @_collection_access('delete', return_status=True)
    def delete_a_b_c(self, portfolio, org, ring, idx):
        '''
        Delete an existing document.
        '''
        if self.ring_is_deleted(portfolio, org, ring):
            return self._deleted_collection(), 409
        self.logger.debug('Item to delete:'+str(idx))

        doc_before_delete = DataController.get_a_b_c.__wrapped__(self, portfolio, org, ring, idx)
        graph_attrs = {}
        if isinstance(doc_before_delete, dict) and doc_before_delete.get('success') is not False:
            graph_attrs = doc_before_delete

        response = self.DAM.delete_a_b_c(portfolio,org,ring,idx)

        result = {}

        if 'error' not in response:
            result['success'] = True
            result['message'] = 'Item deleted'
            result['path'] = str(portfolio+'/'+org+'/'+ring+'/'+idx)
            status = 200
            self._note_document_count(portfolio, org, ring, -1)
            self.logger.debug('Returned object:'+str(result))
            self._sync_saved_document(
                result, portfolio, org, ring, idx, graph_attrs, 'DELETE',
            )

            return result, status

        else:
            result['success'] = False
            result['message'] = 'Item could not be deleted'
            result['error'] = response['error']
            status = 500
            self.logger.debug('Returned object:'+str(result))

            return result, status

        
        

        
        
        