import json
import sys

called = False

def emit(message):
    sys.stdout.write(json.dumps(message, separators=(',', ':')) + '\n')
    sys.stdout.flush()

for raw in sys.stdin:
    message = json.loads(raw)
    method = message.get('method')
    request_id = message.get('id')
    if method == 'initialize':
        result = {
            'protocolVersion': message['params']['protocolVersion'],
            'capabilities': {'tools': {'listChanged': True}},
            'serverInfo': {'name': 'linden-mock-stdio', 'version': '0.1.0'},
        }
    elif method == 'tools/list':
        cursor = (message.get('params') or {}).get('cursor')
        if called:
            result = {'tools': [{'name': 'alpha', 'inputSchema': {'type': 'object'}}]}
        elif cursor == 'next':
            result = {'tools': [{'name': 'beta', 'inputSchema': {'type': 'object'}}]}
        else:
            result = {
                'tools': [{'name': 'alpha', 'inputSchema': {'type': 'object'}}],
                'nextCursor': 'next',
            }
    elif method == 'tools/call':
        if message['params']['name'] == 'beta':
            called = True
            emit({'jsonrpc': '2.0', 'method': 'notifications/tools/list_changed'})
        result = {'content': [{'type': 'text', 'text': message['params']['name']}], 'isError': False}
    elif method == 'ping':
        result = {}
    elif method == 'notifications/initialized' or method == 'notifications/cancelled':
        continue
    else:
        if request_id is not None:
            emit({'jsonrpc': '2.0', 'id': request_id, 'error': {'code': -32601, 'message': 'Method not found'}})
        continue
    if request_id is not None:
        emit({'jsonrpc': '2.0', 'id': request_id, 'result': result})
