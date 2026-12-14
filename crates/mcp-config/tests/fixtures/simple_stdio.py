import json
import sys

for raw in sys.stdin:
    request = json.loads(raw)
    method = request.get('method')
    request_id = request.get('id')
    if request_id is None:
        continue
    if method == 'initialize':
        result = {
            'protocolVersion': request['params']['protocolVersion'],
            'capabilities': {'tools': {}},
            'serverInfo': {'name': 'local-fixture', 'version': '0.1.0'},
        }
    elif method == 'tools/list':
        result = {'tools': [{'name': 'local_echo', 'inputSchema': {'type': 'object'}}]}
    elif method == 'ping':
        result = {}
    else:
        response = {'jsonrpc': '2.0', 'id': request_id,
                    'error': {'code': -32601, 'message': 'Method not found'}}
        sys.stdout.write(json.dumps(response) + '\n')
        sys.stdout.flush()
        continue
    response = {'jsonrpc': '2.0', 'id': request_id, 'result': result}
    sys.stdout.write(json.dumps(response) + '\n')
    sys.stdout.flush()
