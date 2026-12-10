"""
Run a handler for an extension placed on a peer.

Local Docker is the laptop path. A remote call goes through peer compute.
Hub-placed extensions do not come through here; SchdLoader runs them in-process.
"""

import json
import subprocess
import os
import tempfile
import sys
import shlex
from typing import Dict, Any, Optional
from pathlib import Path

from renglo.schd.peer_config import (
    get_local_config,
    get_peer_route,
    peer_is_active,
    prefer_local_docker_tag,
)


_docker_image_exists_cache: dict[str, bool] = {}


def _docker_image_exists(img: str) -> bool:
    # Docker Desktop 29 on Windows: `docker image inspect NAME:TAG` can
    # return "No such image" while `docker images` / `docker run` see the tag.
    if _docker_image_exists_cache.get(img):
        return True
    result = subprocess.run(
        ['docker', 'images', '-q', img],
        capture_output=True,
        text=True,
    )
    found = result.returncode == 0 and bool(result.stdout.strip())
    if found:
        _docker_image_exists_cache[img] = True
    return found


def _select_local_docker_image(
    image_latest: str,
    image_local: str,
    *,
    build_hint: str,
) -> tuple[str, str] | tuple[None, None]:
    """Pick :local vs :latest. Linux prefers :local (arm); Windows prefers :latest (amd64)."""
    has_local = _docker_image_exists(image_local)
    has_latest = _docker_image_exists(image_latest)
    if prefer_local_docker_tag():
        if has_local:
            return image_local, 'linux/arm64'
        if has_latest:
            return image_latest, 'linux/amd64'
    else:
        if has_latest:
            return image_latest, 'linux/amd64'
        if has_local:
            return None, None  # signal Windows-only :local mismatch below
    return None, None


def _windows_local_only_error(image_local: str, image_latest: str, build_hint: str) -> Dict[str, Any]:
    return {
        'success': False,
        'error': (
            f'Found {image_local} but not {image_latest}. On Windows, prefer the amd64 '
            f':latest image to avoid exec format errors. Rebuild without --local, or: '
            f'{build_hint}'
        ),
    }


from renglo.common import load_config


def is_running_locally() -> bool:
    """True on a laptop. False when this process is the hub's remote compute."""
    try:
        return not _peer().on_remote()
    except Exception:
        return True


def use_dev_docker(extension_name: str) -> bool:
    """
    Check if the extension should use local Docker instead of remote peer compute.
    
    ``PEER_USE_DEV_DOCKER`` is a comma-separated list of handles that use local
    Docker on a laptop. ``EXTERNAL_HANDLERS_USE_DEV_DOCKER`` is the previous name.
    
    Args:
        extension_name: Name of the extension to check
        
    Returns:
        True if the extension should use local Docker, False otherwise
    """
    # Check environment variable
    use_dev_docker_list = (
        os.getenv("PEER_USE_DEV_DOCKER")
        or os.getenv("EXTERNAL_HANDLERS_USE_DEV_DOCKER")
        or ""
    )
    
    if not use_dev_docker_list:
        try:
            config = load_config()
            use_dev_docker_list = (
                config.get("PEER_USE_DEV_DOCKER")
                or config.get("EXTERNAL_HANDLERS_USE_DEV_DOCKER")
                or ""
            )
        except Exception:
            pass
    
    if use_dev_docker_list:
        # Parse comma-separated list (handle spaces)
        extensions = [ext.strip().lower() for ext in use_dev_docker_list.split(",") if ext.strip()]
        return extension_name.lower() in extensions
    
    return False


def _emit_docker_logs(
    stdout: Optional[str],
    stderr: Optional[str],
    title: str = "Docker Logs",
    show_stdout_first: bool = False,
) -> None:
    """Print Docker container stdout/stderr to process stderr so they appear in the API server log."""
    if not stdout and not stderr:
        return
    print(f"\n=== {title} ===", file=sys.stderr)
    if show_stdout_first and stdout:
        print("STDOUT:", file=sys.stderr)
        print(stdout, file=sys.stderr)
    if stderr:
        print("STDERR:" if show_stdout_first else "", file=sys.stderr)
        print(stderr, file=sys.stderr)
    if not show_stdout_first and stdout:
        print("STDOUT:", file=sys.stderr)
        print(stdout, file=sys.stderr)
    print("=== End Docker Logs ===\n", file=sys.stderr)


def load_config_for_docker() -> Dict[str, Any]:
    """
    Load configuration using the stable load_config() function from renglo.common.
    
    This is used to pass config to Docker containers and remote peer compute.
    Uses the same stable function that handlers use, ensuring consistency.
    
    Returns:
        Dictionary of config values
    """
    try:
        return load_config()
    except RuntimeError:
        # If load_config() fails (e.g., critical vars missing), return empty dict
        # The calling code can handle the missing config appropriately
        return {}


def call_local_docker_handler(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any]
    ) -> Dict[str, Any]:
    """
    Run a handler locally using Docker.
    
    This is loosely based on run_handler_local.sh but is extension-agnostic.
    It uses the extension's configuration to determine Docker image and paths.
    
    Args:
        extension_name: Name of the extension
        handler_name: Name of the handler to run
        payload: Payload to pass to the handler
        
    Returns:
        Response dict with 'success', 'output', etc.
    """
    config = get_local_config(extension_name)
    if not config:
        return {
            'success': False,
            'error': f'No local configuration found for extension: {extension_name}'
        }
    
    # Auto-detect workspace root
    workspace_root = None
    current = Path(__file__).resolve()
    for parent in current.parents:
        if (parent / "extensions").exists() and (parent / "dev").exists():
            workspace_root = str(parent)
            break
    
    if not workspace_root:
        return {
            'success': False,
            'error': 'Could not determine workspace root'
        }
    
    package_path = config['package_path']
    full_package_path = os.path.join(workspace_root, package_path)
    image_latest = config['docker_image']
    base = image_latest.rsplit(':', 1)[0]
    image_local = f"{base}:local"

    # Check if Docker is available
    try:
        subprocess.run(['docker', '--version'], capture_output=True, check=True)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return {
            'success': False,
            'error': 'Docker is not available or not in PATH'
        }

    build_hint = (
        f'python run.py <env> build --extensions … --no-ecs'
    )
    docker_image, run_platform = _select_local_docker_image(
        image_latest, image_local, build_hint=build_hint
    )
    if docker_image is None:
        if not prefer_local_docker_tag() and _docker_image_exists(image_local):
            return _windows_local_only_error(image_local, image_latest, build_hint)
        return {
            'success': False,
            'error': (
                f'Docker image not found ({image_latest} / {image_local}). Build with: '
                f'{build_hint}'
            )
        }
    
    # Create event JSON
    event = {
        'handler': handler_name,
        'payload': payload
    }
    event_json = json.dumps(event)
    
    docker_args = [
        'docker', 'run', '--rm',
        '--platform', run_platform,
        '--entrypoint', '/bin/sh',
        '-v', f'{full_package_path}:/package',
        '-w', '/package'
    ]
    _append_peer_runtime(docker_args)
    
    # Pass configuration environment variables into the container
    # Load config from RENGLO_CONFIG_PATH / env_config.py / environment variables
    config = load_config_for_docker()
    for key, value in config.items():
        if value is not None and value != '':
            # Escape the value properly for shell
            docker_args.extend(['-e', f'{key}={shlex.quote(str(value))}'])
    
    # Add image and command
    #
    # NOTE: We avoid f-strings with nested triple quotes here to keep the Python
    # source valid. We build the heredoc script as a normal string and inject
    # the JSON payload via .format().
    python_script = """python3.12 <<'PYTHON_SCRIPT'
import sys
import json
from datetime import datetime, date
from decimal import Decimal

# Normalize function to handle non-JSON-serializable objects
def normalize_for_json(obj):
    # Recursively normalize objects to be JSON-serializable.
    if obj is None:
        return None
    if isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {{k: normalize_for_json(v) for k, v in obj.items()}}
    if isinstance(obj, (list, tuple)):
        return [normalize_for_json(item) for item in obj]
    if hasattr(obj, '__dict__'):
        return normalize_for_json(obj.__dict__)
    # Fallback: convert to string
    return str(obj)

# Custom JSON encoder
class UniversalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Decimal):
            return int(obj) if obj % 1 == 0 else float(obj)
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        if hasattr(obj, 'isoformat'):
            return obj.isoformat()
        return super(UniversalEncoder, self).default(obj)

# Logging setup - send to stderr so it's visible
def log(message):
    print(message, file=sys.stderr)

log("=" * 60)
log("Starting handler execution in Docker")
log("=" * 60)

# renglo and deps are installed in the image at /build/output (see build_lambda_package.sh)
sys.path.insert(0, '/build/output')
sys.path.insert(0, '/package')
from handlers_router import handle

event_str = {event_json!r}
log(f"Event received: {{event_str[:200]}}...")  # Log first 200 chars
event = json.loads(event_str)

try:
    log("Calling handle...")
    result = handle(event, None)
    log("Handler execution completed")
    
    # Normalize the result before JSON serialization
    normalized_result = normalize_for_json(result)
    log("Result normalized, serializing to JSON...")
    
    # Use custom encoder for extra safety
    json_output = json.dumps(normalized_result, indent=2, cls=UniversalEncoder)
    log("JSON serialization successful")
    
    # Output JSON to stdout (this is what gets parsed)
    print(json_output)
    
except Exception as e:
    import traceback
    log(f"ERROR: Handler execution failed (EHRC): {{str(e)}}")
    log(f"Traceback: {{traceback.format_exc()}}")
    
    error_result = {{
        'statusCode': 500,
        'success': False,
        'error': str(e),
        'traceback': traceback.format_exc()
    }}
    normalized_error = normalize_for_json(error_result)
    print(json.dumps(normalized_error, indent=2, cls=UniversalEncoder))
    sys.exit(1)
PYTHON_SCRIPT"""

    docker_args.extend([
        docker_image,
        '-c',
        python_script.format(event_json=event_json),
    ])
    
    # Run Docker container
    try:
        result = subprocess.run(
            docker_args,
            capture_output=True,
            text=True,
            check=True,
            cwd=workspace_root
        )
        _emit_docker_logs(result.stdout, result.stderr, "Docker Execution Logs")

        # Parse output
        # The handler may output debug messages before the JSON
        # The JSON is typically the last complete JSON object in the output
        stdout_text = result.stdout.strip()
        json_output = None
        
        # Find the JSON by looking for a '{' that's likely the start of JSON
        # (not a Python dict in debug output like {'key': 'value'})
        # Strategy: Find all '{' positions and check which ones look like JSON
        brace_positions = []
        for i, char in enumerate(stdout_text):
            if char == '{':
                # Check if this looks like JSON:
                # 1. Followed by newline and then whitespace and a quote (pretty-printed JSON)
                # 2. Followed by whitespace and a quote (compact JSON)
                # 3. At the start of a line (after newline)
                looks_like_json = False
                if i + 1 < len(stdout_text):
                    # Check for pretty-printed JSON: {\n  "
                    if i > 0 and stdout_text[i-1] == '\n':
                        # This '{' is at the start of a line - likely JSON
                        looks_like_json = True
                    elif i + 2 < len(stdout_text):
                        next_part = stdout_text[i+1:i+20].lstrip()
                        # Check if followed by quote (JSON key) or newline then quote
                        if next_part.startswith('"') or (next_part.startswith('\n') and '"' in next_part[:30]):
                            looks_like_json = True
                
                if looks_like_json:
                    brace_positions.append(i)
        
        # If no JSON-like braces found, fall back to finding the last '{' (JSON is usually at the end)
        if not brace_positions:
            last_brace = stdout_text.rfind('{')
            if last_brace >= 0:
                brace_positions = [last_brace]

        # Try parsing from each potential JSON start position (last first: handler prints
        # logs then the final JSON response, so the last complete object is the Lambda response)
        for first_brace in reversed(brace_positions):
            if first_brace >= 0:
                # Strategy 1: Try to parse from this '{' to the end
                json_text = stdout_text[first_brace:].strip()
                try:
                    parsed = json.loads(json_text)
                    if isinstance(parsed, dict) and 'statusCode' in parsed:
                        json_output = parsed
                        break
                except json.JSONDecodeError:
                    pass
                if json_output is not None:
                    break
                brace_count = 0
                json_end = len(stdout_text)
                for i in range(first_brace, len(stdout_text)):
                    if stdout_text[i] == '{':
                        brace_count += 1
                    elif stdout_text[i] == '}':
                        brace_count -= 1
                        if brace_count == 0:
                            json_end = i + 1
                            break
                if brace_count == 0:
                    json_text = stdout_text[first_brace:json_end].strip()
                    try:
                        parsed = json.loads(json_text)
                        if isinstance(parsed, dict) and 'statusCode' in parsed:
                            json_output = parsed
                            break
                    except json.JSONDecodeError:
                        continue
        
        if json_output:
            # Convert Lambda handler response format to SchdLoader format
            if json_output.get('statusCode') == 200 and json_output.get('success'):
                return {
                    'success': True,
                    'output': json_output.get('body', {})
                }
            else:
                return {
                    'success': False,
                    'output': json_output.get('error') or json_output.get('body', {}),
                    'error': json_output.get('error', 'Handler execution failed (EHRP)')
                }
        else:
            # Log the raw output for debugging
            _emit_docker_logs(result.stdout, result.stderr, "Could not parse JSON from Docker output", show_stdout_first=True)
            return {
                'success': False,
                'error': 'Could not parse handler output as JSON. Check server logs or response raw_stderr.',
                'raw_output': result.stdout,
                'raw_stderr': result.stderr
            }

    except subprocess.CalledProcessError as e:
        # Container exited non-zero: emit logs so you can see handler tracebacks/prints
        docker_stdout = getattr(e, 'stdout', None) or getattr(e, 'output', '')
        docker_stderr = getattr(e, 'stderr', None) or ''
        _emit_docker_logs(docker_stdout, docker_stderr, "Docker Execution Error (container exited non-zero)")
        return {
            'success': False,
            'error': f'Docker execution failed: {(docker_stderr or docker_stdout or str(e))[:500]}',
            'raw_output': docker_stdout,
            'raw_stderr': docker_stderr
        }


def _peer_emulator_url() -> str:
    """Local stand-in for a peer. Unset means call the deployed peer."""
    url = (os.getenv("PEER_EMULATOR_URL") or "").strip()
    if not url:
        try:
            from renglo.common import load_config

            cfg = load_config() or {}
            url = str(cfg.get("PEER_EMULATOR_URL") or "").strip()
        except Exception:
            url = ""
    return url.rstrip("/")


def invoke_peer_event(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any],
    completion: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Start a peer handler and return once the peer has accepted it.

    The hub does not wait. The peer writes the session when the handler finishes.
    """
    event = {
        'handler': handler_name,
        'payload': payload,
        'detached': True,
        'completion': completion or {},
    }
    emulator = _peer_emulator_url()
    if emulator:
        try:
            import requests

            response = requests.post(
                f"{emulator}/2015-03-31/functions/{extension_name}/invocations",
                json=event,
                headers={"X-Amz-Invocation-Type": "Event"},
                timeout=5,
            )
        except Exception as e:
            return {
                'success': False,
                'error': f'Failed to reach peer emulator: {e}',
            }
        if response.status_code not in (200, 202):
            detail = ""
            try:
                body = response.json()
                detail = str(body.get("error") or body)
            except Exception:
                detail = response.text[:300]
            return {
                'success': False,
                'error': f'Peer emulator rejected the call ({response.status_code}): {detail}',
            }
        return {'success': True, 'status': response.status_code}

    return _peer().start(get_peer_route(extension_name), event, extension_name)


def call_lambda_handler(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    """Run a handler on the peer and wait for its body."""
    event = {
        'handler': handler_name,
        'payload': payload,
    }
    return _peer().run(get_peer_route(extension_name), event, extension_name)


def call_ecs_handler(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    """Run a long task on the peer and wait for its body."""
    return _peer().run_long(extension_name, handler_name, payload)


def call_ecs_handler_async(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    """Start a long task and return request_id and task_id."""
    return _peer().start_long(extension_name, handler_name, payload)


def call_local_docker_handler_async_start(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    """Start a handler in local Docker and return once the container is running."""
    import uuid
    if not _peer().storage_config(extension_name):
        return {'success': False, 'error': 'No object store config for this batch'}
    config = get_local_config(extension_name)
    if not config:
        return {'success': False, 'error': f'No local Docker config for extension: {extension_name}'}

    workspace_root = None
    current = Path(__file__).resolve()
    for parent in current.parents:
        if (parent / "extensions").exists() and (parent / "dev").exists():
            workspace_root = str(parent)
            break
    if not workspace_root:
        return {'success': False, 'error': 'Could not determine workspace root'}

    request_id = str(uuid.uuid4())
    event = {'handler': handler_name, 'payload': payload}
    try:
        stored = _peer().put_async(extension_name, "payload", request_id, event)
    except Exception as e:
        return {'success': False, 'error': f'Failed to write payload: {e}'}
    if not stored.get("ok"):
        return {'success': False, 'error': 'No object store config for this batch'}
    keys = _peer().async_keys(extension_name, request_id)

    # The task image reads the payload object and writes the result.
    image_latest = config.get("task_image") or f"{extension_name}-task:latest"
    base = image_latest.rsplit(':', 1)[0]
    image_local = f"{base}:local"

    try:
        subprocess.run(['docker', '--version'], capture_output=True, check=True)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return {'success': False, 'error': 'Docker not available or not in PATH'}

    build_hint = f'python run.py <env> build --large --no-ecs'
    docker_image, run_platform = _select_local_docker_image(
        image_latest, image_local, build_hint=build_hint
    )
    if docker_image is None:
        if not prefer_local_docker_tag() and _docker_image_exists(image_local):
            return _windows_local_only_error(image_local, image_latest, build_hint)
        return {
            'success': False,
            'error': f'Docker image not found. Build the task image: {image_latest} or {image_local}',
        }

    package_path = config['package_path']
    full_package_path = os.path.join(workspace_root, package_path)
    docker_args = [
        'docker', 'run', '--rm',
        '--platform', run_platform,
        '-v', f'{full_package_path}:/package',
        '-w', '/package',
    ]
    for key, value in _peer().task_container_env(
        request_id, keys["storage"], keys["payload_key"], keys["result_key"], keys["status_key"]
    ):
        docker_args.extend(['-e', f'{key}={value}'])
    _append_peer_runtime(docker_args)
    config_env = load_config_for_docker()
    for key, value in config_env.items():
        if value is not None and value != '':
            docker_args.extend(['-e', f'{key}={shlex.quote(str(value))}'])
    docker_args.append(docker_image)
    # The container entrypoint reads the payload object and writes the result.
    try:
        subprocess.Popen(
            docker_args,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            cwd=workspace_root,
        )
    except Exception as e:
        return {'success': False, 'error': f'Failed to start Docker: {e}'}
    return {'success': True, 'request_id': request_id, 'task_id': None}


def _peer():
    from renglo.schd.peer_model import PeerModel

    return PeerModel()


def _append_peer_runtime(docker_args: list) -> None:
    """Mount and forward whatever credentials this cloud's laptop container needs."""
    peer = _peer()
    mount = peer.credential_mount()
    if mount:
        source, target = mount
        docker_args.extend(['-v', f'{source}:{target}'])
    for key, value in peer.credential_env():
        docker_args.extend(['-e', f'{key}={value}'])


def write_async_payload(extension_name: str, request_id: str, event: Dict[str, Any]) -> None:
    """Write the async payload. Raises when this peer has no result store."""
    stored = _peer().put_async(extension_name, "payload", request_id, event)
    if not stored.get("ok"):
        raise RuntimeError('No object store config for batch payload')


def write_async_result(extension_name: str, request_id: str, run_response: Dict[str, Any]) -> None:
    """Write the async result in the shape the poll reads."""
    success = run_response.get('success', False)
    output = run_response.get('output', run_response)
    body = {'statusCode': 200 if success else 500, 'success': success, 'body': output}
    if not success and run_response.get('error'):
        body['error'] = run_response['error']
    stored = _peer().put_async(extension_name, "result", request_id, body)
    if not stored.get("ok"):
        raise RuntimeError('No object store config for batch result')


def get_async_result(extension_name: str, request_id: str) -> Dict[str, Any]:
    """Read an async result. Returns pending when the object is not there yet."""
    found = _peer().read_async(extension_name, "result", request_id)
    if not found.get("ok"):
        return {'success': False, 'error': 'No object store config for batch results', 'status': 'error'}
    body = found.get("body")
    if body is None:
        return {'success': True, 'status': 'pending'}
    if body.get('statusCode') == 200 and body.get('success'):
        return {'success': True, 'status': 'completed', 'output': body.get('body', body)}
    return {
        'success': False,
        'status': 'completed',
        'output': body.get('error') or body.get('body', {}),
        'error': body.get('error', 'Handler failed'),
    }


def get_async_status(extension_name: str, request_id: str) -> Dict[str, Any]:
    """Read async progress. Returns pending when the status object is not there yet."""
    found = _peer().read_async(extension_name, "status", request_id)
    if not found.get("ok"):
        return {'success': False, 'error': 'No object store config for batch status', 'status': 'error', 'step': None}
    body = found.get("body")
    if body is None:
        return {'success': True, 'status': 'pending', 'step': None}
    return {'success': True, 'status': 'running', 'step': body.get('step'), 'trace': body.get('trace')}


def run_peer_handler(
    extension_name: str,
    handler_name: str,
    payload: Dict[str, Any]
    ) -> Dict[str, Any]:
    """Run one handler on the peer that owns this extension.

    A laptop listed in ``PEER_USE_DEV_DOCKER`` uses local Docker. Otherwise
    the call waits on the peer that owns this extension. The peer runs
    every handler in the extension; this function does not choose a second home.
    """
    if not peer_is_active(extension_name):
        return {
            'success': False,
            'error': f'{extension_name} is not placed on an active peer'
        }
    
    if is_running_locally() and use_dev_docker(extension_name):
        print(f'Calling peer handler: {extension_name}/{handler_name} in local docker. Payload:{payload}')
        response = call_local_docker_handler(extension_name, handler_name, payload)
        print(f'Response >> {response}')
        return response

    # A synchronous call waits on the peer. A start call is a separate path.
    print(f'Calling peer handler: {extension_name}/{handler_name} on the peer. Payload:{payload}')
    response = call_lambda_handler(extension_name, handler_name, payload)
    print(f'Response >> {response}')
    return response


call_local_docker_handler_batch_start = call_local_docker_handler_async_start
write_batch_payload = write_async_payload
write_batch_result = write_async_result
get_batch_result = get_async_result
get_batch_status = get_async_status
