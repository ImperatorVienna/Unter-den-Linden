import json
import os
import signal
from pathlib import Path
import sys
import time

phase = sys.argv[1]
if phase in ("discovery_failed_ignores_term", "blocked_writer_once"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
list_count = 0
pid_path = Path(sys.argv[2])
if len(sys.argv) > 4 and pid_path.exists():
    previous_pid = int(pid_path.read_text())
    try:
        os.kill(previous_pid, 0)
    except ProcessLookupError:
        pass
    else:
        Path(sys.argv[4]).write_text(str(previous_pid))
pid_path.write_text(str(os.getpid()))

for raw in sys.stdin:
    message = json.loads(raw)
    method = message.get("method")
    if method == "initialize":
        if phase == "initialize" or (phase == "initialize_once" and not Path(sys.argv[3]).exists()):
            Path(sys.argv[3]).write_text("initialize")
            time.sleep(30)
        response = {
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "linden-abort-stdio", "version": "0.1.0"},
        }
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": response}) + "\n")
        sys.stdout.flush()
    elif method == "tools/list":
        if phase in ("discovery_failed", "discovery_failed_ignores_term"):
            list_count += 1
            if list_count == 1:
                result = {"tools": [{"name": "alpha", "inputSchema": {"type": "object"}}]}
                sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}) + "\n")
            else:
                error = {"code": -32603, "message": "fixture discovery failed"}
                sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": message["id"], "error": error}) + "\n")
            sys.stdout.flush()
        elif phase == "tools" or (phase in ("tools_once", "tools_ignores_term_once") and not Path(sys.argv[3]).exists()):
            if phase == "tools_ignores_term_once":
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
            Path(sys.argv[3]).write_text("tools/list")
            time.sleep(30)
        else:
            result = {"tools": [{"name": "alpha", "inputSchema": {"type": "object"}}]}
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}) + "\n")
            sys.stdout.flush()
            if phase == "blocked_writer_once" and not Path(sys.argv[3]).exists():
                Path(sys.argv[3]).write_text("stopped-reading")
                time.sleep(30)

if phase == "discovery_failed_ignores_term":
    time.sleep(30)
