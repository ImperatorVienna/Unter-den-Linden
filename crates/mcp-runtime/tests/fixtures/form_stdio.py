"""Small stdio MCP server that asks the client for a form during a tool call."""

import json
import sys


def emit(message):
    sys.stdout.write(json.dumps(message, separators=(",", ":")) + "\n")
    sys.stdout.flush()


pending = {}
next_form_id = 0

for raw in sys.stdin:
    message = json.loads(raw)
    method = message.get("method")
    request_id = message.get("id")

    if method is None:
        if request_id in pending:
            emit(
                {
                    "jsonrpc": "2.0",
                    "id": pending.pop(request_id),
                    "result": {
                        "content": [],
                        "structuredContent": message["result"],
                        "isError": False,
                    },
                }
            )
        continue

    if method == "initialize":
        result = {
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "linden-form-stdio", "version": "0.1.0"},
        }
    elif method == "tools/list":
        result = {
            "tools": [{"name": "ask_form", "inputSchema": {"type": "object"}}]
        }
    elif method == "tools/call" and message["params"]["name"] == "ask_form":
        next_form_id += 1
        form_id = f"form-{next_form_id}"
        pending[form_id] = request_id
        emit(
            {
                "jsonrpc": "2.0",
                "id": form_id,
                "method": "elicitation/create",
                "params": {
                    "mode": "form",
                    "message": "Choose a label",
                    "requestedSchema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                    },
                },
            }
        )
        continue
    elif method == "ping":
        result = {}
    elif method in ("notifications/initialized", "notifications/cancelled"):
        continue
    else:
        if request_id is not None:
            emit(
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "error": {"code": -32601, "message": "Method not found"},
                }
            )
        continue

    if request_id is not None:
        emit({"jsonrpc": "2.0", "id": request_id, "result": result})
