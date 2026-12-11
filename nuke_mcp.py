#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MCP Socket for Nuke — stdio MCP server (mcp-socket family).

Chain: MCP client → this process → TCP 127.0.0.1:9897 → the TCP listener
inside Nuke (mcp_socket_nuke/server.py, autostarted via ~/.nuke/menu.py).
Wire protocol is the shared mcp-socket / blender-mcp 1.6.x one.

Run (registered in ZCode config → mcp.servers.nuke):
    python.exe nuke_mcp.py [--port 9897]

Hand-rolled MCP JSON-RPC (newline-delimited over stdio), stdlib only —
same proven pattern as the maya_mcp.py / houdini_mcp.py branches.
"""

from __future__ import annotations

import json
import os
import socket
import sys

_DEFAULT_PORT = 9897
_CALL_TIMEOUT = 180.0  # seconds; generous for heavy scene queries


def _bridge_port() -> int:
    for i, part in enumerate(sys.argv):
        if part == "--port" and i + 1 < len(sys.argv):
            return int(sys.argv[i + 1])
    env = os.environ.get("NUKE_MCP_SOCKET_PORT")
    if env:
        return int(env)
    return _DEFAULT_PORT


_MAX_RESPONSE_BYTES = 32 * 1024 * 1024  # runaway guard, replies are small


class _DocFramer:
    """Incremental JSON document boundary scanner (same wire as the bridge).

    No length prefix on the wire, so the reply boundary is found by tracking
    bracket depth over the bytes seen so far — linear, unlike re-parsing the
    whole buffer on every 8 KB chunk.
    """

    __slots__ = ("i", "depth", "in_string", "escaped", "started")

    def __init__(self) -> None:
        self.i = 0
        self.depth = 0
        self.in_string = False
        self.escaped = False
        self.started = False

    def scan(self, buf: bytes) -> int:
        i = self.i
        n = len(buf)
        while i < n:
            c = buf[i]
            if not self.started:
                if c in (0x20, 0x09, 0x0D, 0x0A):
                    i += 1
                    continue
                if c not in (0x7B, 0x5B):
                    self.i = n
                    return -2
                self.started = True
                self.depth = 0
            if self.in_string:
                if self.escaped:
                    self.escaped = False
                elif c == 0x5C:
                    self.escaped = True
                elif c == 0x22:
                    self.in_string = False
            elif c == 0x22:
                self.in_string = True
            elif c in (0x7B, 0x5B):
                self.depth += 1
            elif c in (0x7D, 0x5D):
                self.depth -= 1
                if self.depth == 0:
                    self.i = i + 1
                    return i + 1
            i += 1
        self.i = n
        return -1


def _bridge_call(cmd_type: str, params: dict, port: int) -> dict:
    """One bridge command: fresh socket, JSON in, JSON out.

    The bridge has no length prefix, so the reply boundary comes from the
    incremental bracket scanner — the buffer is never re-parsed per chunk.
    """
    with socket.create_connection(("127.0.0.1", port), timeout=_CALL_TIMEOUT) as sock:
        sock.settimeout(_CALL_TIMEOUT)
        sock.sendall(json.dumps({"type": cmd_type, "params": params}).encode("utf-8"))
        buf = b""
        framer = _DocFramer()
        while True:
            chunk = sock.recv(8192)
            if not chunk:
                break
            buf += chunk
            if len(buf) > _MAX_RESPONSE_BYTES:
                raise RuntimeError(
                    "Bridge reply exceeds %d bytes" % _MAX_RESPONSE_BYTES)
            end = framer.scan(buf)
            if end > 0:
                return json.loads(buf[:end].decode("utf-8"))
    raise RuntimeError("Bridge closed the connection before replying")


TOOLS = [
    {"name": "ping_nuke", "bridge": "ping", "params": [],
     "description": ("Check whether the Nuke MCP bridge is running and "
                     "reachable. Returns Nuke version, variant "
                     "(Nuke/NukeX/Studio/Indie/NC), pid, port, scene, counts.")},
    {"name": "execute_nuke_code", "bridge": "execute_nuke_code",
     "params": ["code", "undo_chunk"],
     "description": ("Execute a Python code inside the running Nuke instance. "
                     "Returns stdout output and/or the expression value. The "
                     "nuke and nukescripts modules are preinjected (plus os/"
                     "json/root=nuke.root()). Undo: each call runs inside one "
                     "'MCP Socket' undo group — undo_agent_session rolls "
                     "consecutive agent groups back in one call and stops at "
                     "the user's own work.")},
    {"name": "undo_agent_session", "bridge": "undo_agent_session", "params": [],
     "description": ("Walk the undo stack back over consecutive 'MCP Socket' "
                     "undo groups (max 200 steps), stopping at the first "
                     "foreign entry — the user's own work is never undone. "
                     "GUI sessions only (engine mode has no undo stack).")},
    {"name": "get_scene_info", "bridge": "get_scene_info", "params": [],
     "description": ("Scene overview: script path, frame range, fps, format "
                     "(name/width/height/pixel aspect), proxy flag, node "
                     "counts by class, selected nodes.")},
    {"name": "get_hierarchy", "bridge": "get_hierarchy",
     "params": ["max_nodes", "recurse_groups"],
     "description": ("Node graph tree: name, class, graph position, "
                     "disabled/selected flags, connected inputs. Capped at "
                     "max_nodes (default 800) вЂ” truncated flag tells when it "
                     "fired. recurse_groups=true descends into Group nodes.")},
    {"name": "get_comp_digest", "bridge": "get_comp_digest",
     "params": ["max_nodes", "include_knobs", "knob_limit",
                "max_value_chars", "recurse_groups"],
     "description": ("Read-only comp digest: nodes, class, graph position, "
                     "disabled/selected flags, connected inputs and "
                     "non-default knob values. Capped at max_nodes (default "
                     "300); truncated flag tells when it fired. "
                     "include_knobs=false returns topology only.")},
    {"name": "get_aovs", "bridge": "get_aovs", "params": ["max_channels"],
     "description": ("Read-only channel/AOV inventory: layers and their "
                     "channels, views, and Write nodes with datatype, "
                     "channels, file and colorspace. Capped at max_channels "
                     "(default 200); channels_truncated marks the cap.")},
    {"name": "get_render_state", "bridge": "get_render_state", "params": [],
     "description": ("Read-only render overview: every Write node with file, "
                     "file_type, datatype, channels, colorspace, use_limit/"
                     "first/last and the resolved range; root frame range, "
                     "fps, format and proxy.")},
    {"name": "render_write", "bridge": "render_write",
     "params": ["write_node", "frame_range", "step", "dry_run"],
     "description": ("DESTRUCTIVE: render ONE explicit Write node via "
                     "nuke.execute. write_node is required and must be a "
                     "Write node. Optional frame_range [first,last], step "
                     "(default 1) and dry_run=true (validate the plan without "
                     "writing). Blocks the Nuke UI while rendering; a long "
                     "render can exceed the client timeout.")},
    {"name": "get_color_management", "bridge": "get_color_management",
     "params": [],
     "description": ("Read-only color management/OCIO state: colorManagement, "
                     "OCIO name/config path, working space, viewer/monitor "
                     "LUTs, views and per-Write colorspace.")},
    {"name": "get_screenshot", "bridge": "get_screenshot",
     "params": ["filepath", "mode", "max_size", "focus"],
     "description": ("PHYSICAL screen capture (QScreen.grabWindow — the "
                     "CopyFromScreen class, correct on scaled monitors; do not "
                     "confuse with QWidget.grab which lies about DPI). "
                     "mode 'window' = cropped Nuke window, 'screen' = full "
                     "screen. focus=true raises Nuke first (steals focus — "
                     "use only when acceptable). Returns the filepath.")},
    {"name": "get_console_log", "bridge": "get_console_log",
     "params": ["last_n", "filter", "stream"],
     "description": ("Ring buffer of stdout/stderr of the whole Nuke session "
                     "(global tee + per-execution captures; last_n default "
                     "50; filter substring; stream 'stdout'/'stderr'/both).")},
    {"name": "clear_console_log", "bridge": "clear_console_log", "params": [],
     "description": "Clear the console ring buffer."},
    {"name": "list_instances", "bridge": "list_instances", "params": [],
     "description": ("Live Nuke instances from the %TEMP% registry "
                     "(pid, port, version, scene). Multi-Nuke aware: the "
                     "bridge auto-offsets the port for a second instance.")},
    {"name": "replay_last_session", "bridge": "replay_last_session",
     "params": [],
     "description": ("Re-run the modifying commands of the last recorded "
                     "agent session from the JSONL log (read-only steps are "
                     "skipped, a failed step does not stop the rest). "
                     "Audits what the agent did; replayed steps are marked "
                     "replay:true in the log.")},
    {"name": "get_session_log_path", "bridge": "get_session_log_path",
     "params": [],
     "description": ("Path of the newest JSONL agent-session log "
                     "(%TEMP%/mcp_socket_nuke/sessions).")},
]


def _tool_schema(tool: dict) -> dict:
    props: dict = {}
    required = []
    for param in tool["params"]:
        if param == "code":
            props[param] = {"type": "string",
                            "description": "Python code to execute in Nuke"}
            required.append(param)
        elif param == "undo_chunk":
            props[param] = {"type": "boolean",
                            "description": "wrap the snippet in one 'MCP "
                                           "Socket' undo group (default true)"}
        elif param == "mode":
            props[param] = {"type": "string", "enum": ["window", "screen"],
                            "description": "capture target (default window)"}
        elif param == "stream":
            props[param] = {"type": "string",
                            "description": '"stdout" | "stderr" | "" for both'}
        elif param in ("last_n", "max_nodes", "max_size",
                       "knob_limit", "max_value_chars", "max_channels"):
            props[param] = {"type": "integer"}
        elif param == "include_knobs":
            props[param] = {"type": "boolean",
                            "description": "include non-default knob values "
                                           "(default true)"}
        elif param == "recurse_groups":
            props[param] = {"type": "boolean",
                            "description": "descend into Group nodes "
                                           "(default false = root graph only)"}
        elif param == "focus":
            props[param] = {"type": "boolean",
                            "description": "raise Nuke before the grab"}
        elif param == "write_node":
            props[param] = {"type": "string",
                            "description": "exact Write node name"}
            required.append(param)
        elif param == "frame_range":
            props[param] = {"type": "array",
                            "items": {"type": "integer"},
                            "minItems": 2, "maxItems": 2,
                            "description": "[first, last] frame range"}
        elif param == "step":
            props[param] = {"type": "integer", "minimum": 1,
                            "description": "frame step (default 1)"}
        elif param == "dry_run":
            props[param] = {"type": "boolean",
                            "description": "validate the plan without rendering"}
        else:  # filepath
            props[param] = {"type": "string"}
    return {"type": "object", "properties": props, "required": required}


def _tool_definitions() -> list:
    return [{"name": t["name"], "description": t["description"],
             "inputSchema": _tool_schema(t)} for t in TOOLS]


def _call_tool(name: str, arguments: dict, port: int) -> tuple:
    tool = next((t for t in TOOLS if t["name"] == name), None)
    if tool is None:
        raise ValueError(f"Unknown tool: {name}")
    params = {k: v for k, v in (arguments or {}).items() if v is not None}
    reply = _bridge_call(tool["bridge"], params, port)
    if reply.get("status") == "success":
        result = reply.get("result", "")
        text = result if isinstance(result, str) else json.dumps(
            result, indent=2, ensure_ascii=False)
        return {"content": [{"type": "text", "text": text or "(no output)"}]}, False
    return {"content": [{"type": "text",
                         "text": f"Bridge error: {reply.get('message', 'unknown')}"}],
            "isError": True}, True


# ── MCP JSON-RPC loop (newline-delimited over stdio) ───────────────────────

def _send(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def _result(req_id, data: dict) -> None:
    _send({"jsonrpc": "2.0", "id": req_id, "result": data})


def _error(req_id, code: int, message: str) -> None:
    _send({"jsonrpc": "2.0", "id": req_id,
           "error": {"code": code, "message": message}})


def _handle(msg: dict, port: int) -> None:
    method = msg.get("method", "")
    req_id = msg.get("id")

    if method == "initialize":
        _result(req_id, {
            "protocolVersion": msg.get("params", {}).get("protocolVersion",
                                                         "2025-11-25"),
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "mcp-socket-nuke", "version": "0.4.0"},
        })
    elif method == "notifications/initialized":
        pass
    elif method == "tools/list":
        _result(req_id, {"tools": _tool_definitions()})
    elif method == "tools/call":
        try:
            name = msg["params"].get("name", "")
            content, is_error = _call_tool(name,
                                           msg["params"].get("arguments", {}),
                                           port)
            result = dict(content)
            if is_error:
                result["isError"] = True
            _result(req_id, result)
        except Exception as exc:  # noqa: BLE001 — report as tool error
            _result(req_id, {"content": [{"type": "text",
                                          "text": f"MCP Socket Nuke error: {exc}"}],
                             "isError": True})
    elif req_id is not None:
        _error(req_id, -32601, f"Method not found: {method}")


def main() -> None:
    port = _bridge_port()
    print(f"[MCP_Socket_Nuke_server] started, bridge port {port}",
          file=sys.stderr, flush=True)
    for raw_line in sys.stdin:
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        try:
            msg = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            print(f"[MCP_Socket_Nuke_server] JSON parse error: {exc}",
                  file=sys.stderr, flush=True)
            continue
        try:
            _handle(msg, port)
        except Exception:  # noqa: BLE001 — keep the server alive no matter what
            import traceback
            print(f"[MCP_Socket_Nuke_server] handler error:\n"
                  f"{traceback.format_exc()}", file=sys.stderr, flush=True)
            if msg.get("id") is not None:
                _error(msg["id"], -32603, "internal error")


if __name__ == "__main__":
    main()
