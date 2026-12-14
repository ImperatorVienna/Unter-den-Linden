import json
import sys
import time

list_count = 0


def emit(message):
    sys.stdout.write(json.dumps(message, separators=(",", ":")) + "\n")
    sys.stdout.flush()


for raw in sys.stdin:
    message = json.loads(raw)
    method = message.get("method")
    request_id = message.get("id")
    if method == "initialize":
        result = {
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {"listChanged": True}},
            "serverInfo": {"name": "linden-racing-stdio", "version": "0.1.0"},
        }
    elif method == "tools/list":
        list_count += 1
        if list_count == 2:
            emit({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})
            time.sleep(0.05)
        tool_name = "beta" if list_count >= 3 else "alpha"
        result = {"tools": [{"name": tool_name, "inputSchema": {"type": "object"}}]}
    elif method in ("notifications/initialized", "notifications/cancelled"):
        continue
    elif method == "ping":
        result = {}
    else:
        if request_id is not None:
            emit({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": "Method not found"}})
        continue
    if request_id is not None:
        emit({"jsonrpc": "2.0", "id": request_id, "result": result})
