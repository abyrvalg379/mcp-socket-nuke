# -*- coding: utf-8 -*-
"""MCP Socket for Nuke — TCP bridge running inside Nuke (mcp-socket family).

Same two-process design as the Blender/Maya/Houdini branches; wire protocol
is the shared mcp-socket / blender-mcp 1.6.x one, so the stdio server
(nuke_mcp.py) talks to it like any other family member:

  client sends   {"type": "<command>", "params": {...}}
  server replies {"status": "success", "result": ...}
                 {"status": "error",   "message": "..."}

No framing byte — both sides accumulate bytes and try json.loads until the
document parses whole.

Commands
    ping                  versions, variant (Nuke/NukeX/Studio/Indie/NC), pid,
                          port, script, counts
    get_scene_info        script, frame range, fps, format, node counts by class
    get_hierarchy         node graph tree (name, class, inputs, positions,
                          disabled, selected; capped)
    get_screenshot        PHYSICAL screen capture (QScreen.grabWindow) —
                          mode "window" crops the Nuke window, "screen" keeps
                          the full screen. QWidget.grab() would lie on scaled
                          monitors; this is the family-wide canon.
    get_console_log       ring buffer of stdout/stderr (global tee + per-exec)
    clear_console_log
    execute_nuke_code     eval→exec in a fresh namespace with nuke/nukescripts
                          preinjected; captures stdout+stderr, returns the
                          optional ``result`` variable; wrapped in one named
                          undo group ("MCP Socket: ...")
    undo_agent_session    walks the undo stack back over consecutive
                          "MCP Socket" groups (nuke.Undo.undoDescribe) — stops
                          at the first foreign entry (honest, like Houdini)
    list_instances        live Nuke instances from the %TEMP% registry
    replay_last_session   re-run the modifying commands of the last recorded
                          session; read-only steps are skipped, a failed step
                          does not stop the rest
    get_session_log_path  path of the newest JSONL session log

Undo (Nuke flavor — per-call groups + label walk, the Houdini pattern):
every ``execute_nuke_code`` runs inside ``nuke.Undo.begin("MCP Socket: ...")``
/ ``end()``. Empty groups (read-only snippets) are discarded silently by
Nuke, so they never reach the undo stack. ``undo_agent_session`` loops
``nuke.Undo.undoDescribe(0)`` and calls ``nuke.Undo.undo()`` while the top
label starts with "MCP Socket" (max 200 steps), stopping at the first
non-MCP entry — the user's own work is never touched.

Threading: the socket lives on a daemon thread, but Nuke's Python API is
main-thread-only in GUI sessions. GUI mode marshals every command through
``nuke.executeInMainThread``; the reply is sent from inside the main-thread
closure (Maya pattern). ``nuke.executeInMainThread`` "returns immediately"
per its docstring, so the client thread waits on a ``threading.Event`` that
the closure sets — this serializes commands regardless of the return
semantics. In engine mode (``not nuke.GUI``, no event loop) commands run
directly on the socket thread.

Autostart chain: ``~/.nuke/menu.py`` → ``from mcp_socket_nuke import server``
→ ``server.start()`` + the "MCP Socket" menu item (see install script).
"""

from __future__ import annotations

import ast
import glob
import inspect
import io
import json
import os
import queue
import socket
import sys
import tempfile
import threading
import time
import traceback
from collections import deque
from typing import Any, Dict, Optional

import nuke

_TAG = "[MCP_Socket_Nuke]"
VERSION = "0.4.1"

_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_PORT = 9897          # Blender 9876, Maya 7777, Houdini 9877
_PORT_OFFSETS = 10            # busy port → try 9898, 9899, ... (second Nuke)
_ACCEPT_TIMEOUT = 1.0
_RECV_CHUNK = 8192
# Idle read timeout applies only between commands: while one runs the loop
# just re-arms it, so a long render/export keeps its socket.
_CLIENT_IDLE_TIMEOUT = 60.0
_HANDLER_WARN_SECONDS = 30.0

# Replies leave through the connection's own writer thread; keep one send
# attempt short so a stalled client cannot pin a thread.
_SEND_TIMEOUT = 5.0
# Hard cap on one request document (5 MB is far above any real snippet).
_MAX_REQUEST_BYTES = 5 * 1024 * 1024
# How long to wait for in-flight replies after the client half-closed.
_DRAIN_WAIT_SECONDS = 300.0

_SESSION_GAP = 10.0           # session-file border, seconds (family-wide)
_SESSIONS_KEEP = 30           # newest JSONL files kept
_HEARTBEAT_SECONDS = 10.0     # instance-registry heartbeat (daemon thread)
_STALE_SECONDS = 25.0         # registry entry older than this = dead instance
_UNDO_MAX_STEPS = 200         # undo_agent_session hard cap (Houdini parity)
_UNDO_PREFIX = "MCP Socket"

# Stateful globals survive importlib.reload (hot-reload through the bridge
# itself must not orphan the running server / registry / console history):
# on first import globals() lacks them; on reload the dict still holds the
# live objects, so they are picked up instead of reset.
_server = globals().get("_server")          # MCPSocketServer
_thread: Optional[threading.Thread] = globals().get("_thread")
_window = globals().get("_window")          # bridge window (owned by ui.py)
_heartbeat_thread: Optional[threading.Thread] = globals().get("_heartbeat_thread")
_tees: Dict[str, Any] = globals().get("_tees") or {}
_stop_event = globals().get("_stop_event") or threading.Event()
_record_lock = globals().get("_record_lock") or threading.Lock()

# ── console ring (global tee + per-execution captures) ───────────────────

_LOG_LOCK = globals().get("_LOG_LOCK") or threading.Lock()
_LOG_RING: deque = globals().get("_LOG_RING") or deque(maxlen=500)
# entries: {"ts", "stream", "text"}


def _log_append(stream: str, text: str) -> None:
    if not text:
        return
    with _LOG_LOCK:
        _LOG_RING.append({"ts": time.strftime("%H:%M:%S"),
                          "stream": stream, "text": text[:4000]})


class _Tee:
    """Write-through stream wrapper feeding the console ring.

    Snippet executions bypass it (redirect_stdout inside the handler), so a
    snippet's prints land in the ring exactly once; system messages and
    prints from other tools flow through the tee.
    """

    def __init__(self, original, stream: str):
        self._original = original
        self._stream = stream
        self._partial = ""

    def write(self, text):
        try:
            self._original.write(text)
        except Exception:  # noqa: BLE001 — never break the real stream
            pass
        self._partial += text
        while "\n" in self._partial:
            line, self._partial = self._partial.split("\n", 1)
            _log_append(self._stream, line)
        return len(text)

    def flush(self):
        try:
            self._original.flush()
        except Exception:  # noqa: BLE001
            pass

    def __getattr__(self, name):
        return getattr(self._original, name)


def _install_log_tee() -> None:
    """Idempotent; called on startup and re-checked by the heartbeat
    (self-heal — a reinstall may leave sys.stdout on a stale wrapper)."""
    for name in ("stdout", "stderr"):
        current = getattr(sys, name, None)
        if isinstance(current, _Tee) and current._stream == name:
            continue
        tee = _Tee(current, name)
        _tees[name] = tee
        setattr(sys, name, tee)


def _restore_streams() -> None:
    for name, tee in _tees.items():
        try:
            if getattr(sys, name, None) is tee:
                setattr(sys, name, tee._original)
        except Exception:  # noqa: BLE001
            pass
    _tees.clear()


# ── helpers ───────────────────────────────────────────────────────────────

def _jsonify(value: Any) -> Any:
    """Best-effort JSON-safe conversion of an execution result."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        return repr(value)


def _qt():
    """PySide6 first (Nuke 16+), PySide2 fallback (Nuke 11-15)."""
    try:
        from PySide6 import QtCore, QtGui, QtWidgets
        return QtCore, QtGui, QtWidgets
    except ImportError:
        from PySide2 import QtCore, QtGui, QtWidgets  # type: ignore
        return QtCore, QtGui, QtWidgets


def _main_window(QtWidgets):
    """The Nuke main window = the largest visible top-level widget.

    (nuke.mainWindow does not exist in the 17.1 Python API; scanning
    topLevelWidgets is version-proof and picks the full Nuke frame every
    time — it dwarfs any floating panel.)
    """
    app = QtWidgets.QApplication.instance()
    if app is None:
        return None
    candidates = [w for w in app.topLevelWidgets()
                  if w.isVisible() and w.isWindow()]
    if not candidates:
        return None
    return max(candidates, key=lambda w: w.width() * w.height())


def _nuke_variant() -> str:
    """Nuke / NukeX / Nuke Studio / Nuke Indie / Nuke Non-Commercial."""
    env = nuke.env
    if env.get("studio"):
        return "Nuke Studio"
    if env.get("nukex"):
        return "NukeX"
    if env.get("indie"):
        return "Nuke Indie"
    if env.get("nc"):
        return "Nuke Non-Commercial"
    return "Nuke"


# ── session log (JSONL, family architecture) ─────────────────────────────

_RECORD_SKIP = {"ping", "get_console_log", "clear_console_log",
                "list_instances", "get_session_log_path",
                "replay_last_session"}
_REPLAY_READONLY = {"ping", "get_scene_info", "get_hierarchy",
                    "get_comp_digest", "get_aovs",
                    "get_render_state", "get_color_management",
                    "get_3d_deep_summary",
                    "get_screenshot", "get_console_log", "clear_console_log",
                    "list_instances", "get_session_log_path",
                    "replay_last_session", "undo_agent_session"}
_REPLAY_NEVER = {"render_write"}

_record_state = globals().get("_record_state") or {"file": None, "last_ts": 0.0}


def _sessions_dir() -> str:
    return os.path.join(tempfile.gettempdir(), "mcp_socket_nuke", "sessions")


def _prune_sessions(keep: int) -> None:
    files = glob.glob(os.path.join(_sessions_dir(), "session_*.jsonl"))
    if len(files) <= keep:
        return
    files.sort(key=os.path.getmtime)
    for path in files[:-keep]:
        try:
            os.remove(path)
        except OSError:
            pass


def _record(command: dict, response: dict, replay: bool = False,
            reply_delivered: bool = True) -> None:
    ctype = command.get("type")
    if not isinstance(ctype, str) or ctype in _RECORD_SKIP:
        return
    now = time.time()
    with _record_lock:
        st = _record_state
        if st["file"] is None or (now - st["last_ts"]) > _SESSION_GAP:
            os.makedirs(_sessions_dir(), exist_ok=True)
            _prune_sessions(_SESSIONS_KEEP)
            base = os.path.join(_sessions_dir(),
                                "session_%s.jsonl" % time.strftime("%Y%m%d_%H%M%S"))
            path, n = base, 1
            while os.path.exists(path):     # same-second collision guard
                n += 1
                path = base.replace(".jsonl", "_%d.jsonl" % n)
            st["file"] = path
        st["last_ts"] = now
        entry = {"ts": time.strftime("%H:%M:%S"), "type": ctype,
                 "params": command.get("params") or {},
                 "status": response.get("status")}
        if response.get("status") != "success":
            entry["error"] = response.get("message", "")
        if replay:
            entry["replay"] = True
        if not reply_delivered:
            entry["reply_delivered"] = False
        try:
            with open(st["file"], "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except OSError as exc:
            print("%s session log write failed: %s" % (_TAG, exc))


def _last_session_file() -> Optional[str]:
    files = glob.glob(os.path.join(_sessions_dir(), "session_*.jsonl"))
    if not files:
        return None
    return max(files, key=os.path.getmtime)


# ── scene queries ─────────────────────────────────────────────────────────

def _script_name() -> str:
    try:
        return nuke.root().name() or ""
    except Exception:  # noqa: BLE001
        return ""


def _root_knob(name: str):
    try:
        return nuke.root().knob(name).value()
    except Exception:  # noqa: BLE001 — knob missing / wrong type
        return None


def _format_dict(fmt) -> dict:
    out = {}
    try:
        out = {"name": fmt.name() or "", "width": int(fmt.width()),
               "height": int(fmt.height()), "pixel_aspect": float(fmt.pixelAspect())}
    except Exception:  # noqa: BLE001 — defensive: format object surprises
        out = {"repr": repr(fmt)}
    return out


# ── comp inspection (read-only) ────────────────────────────────────────────

_SKIP_KNOBS = {"xpos", "ypos", "selected", "disable", "name"}


def _json_safe_knob_value(value):
    """Primitive / primitive-list knob value, or None when not representable."""
    if isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (list, tuple)):
        out = []
        for item in value:
            if isinstance(item, (bool, int, float, str)):
                out.append(item)
            else:
                return None
        return out
    return None


def _values_equal(a, b) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        try:
            fa, fb = float(a), float(b)
        except (TypeError, ValueError):
            return a == b
        return abs(fa - fb) <= 1e-9 * max(1.0, abs(fa), abs(fb))
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return (len(a) == len(b)
                and all(_values_equal(x, y) for x, y in zip(a, b)))
    return a == b


def _shorten(value, max_chars: int):
    if isinstance(value, str) and len(value) > max_chars:
        return value[:max_chars] + "…"
    return value


def _non_default_knobs(node, limit: int, max_value_chars: int) -> dict:
    """Visible knobs whose current value differs from the factory default."""
    out = {}
    try:
        knobs = node.knobs()
    except Exception:  # noqa: BLE001 — unusual node class
        return out
    for name, knob in knobs.items():
        if name in _SKIP_KNOBS or len(out) >= limit:
            continue
        try:
            if not knob.visible():
                continue
        except Exception:  # noqa: BLE001 — knob without visibility
            pass
        try:
            value = knob.value()
        except Exception:  # noqa: BLE001
            continue
        safe = _json_safe_knob_value(value)
        if safe is None:
            continue
        try:
            default = knob.defaultValue()
        except Exception:  # noqa: BLE001 — no factory default to compare
            continue
        if _values_equal(safe, default):
            continue
        out[name] = _shorten(safe, max_value_chars)
    return out


def _node_inputs(node) -> list:
    inputs = []
    try:
        count = node.maximumInputs()
    except Exception:  # noqa: BLE001
        count = 0
    for i in range(count):
        try:
            dep = node.input(i)
        except Exception:  # noqa: BLE001
            continue
        if dep is not None:
            inputs.append({"index": i, "node": dep.name()})
    return inputs


def _knob_flag(node, name: str) -> bool:
    try:
        knob = node.knob(name)
        return bool(knob.value()) if knob is not None else False
    except Exception:  # noqa: BLE001
        return False


def _h_get_comp_digest(params: dict) -> dict:
    """Structured comp digest: topology + non-default knob values."""
    max_nodes = max(1, min(int(params.get("max_nodes", 300)), 2000))
    knob_limit = max(0, min(int(params.get("knob_limit", 20)), 200))
    max_value_chars = max(16, min(int(params.get("max_value_chars", 160)), 2000))
    include_knobs = bool(params.get("include_knobs", True))
    recurse_groups = bool(params.get("recurse_groups", False))

    nodes = (nuke.allNodes(recurseGroups=True) if recurse_groups
             else nuke.allNodes())
    out, selected = [], []
    truncated = False
    for node in nodes:
        if len(out) >= max_nodes:
            truncated = True
            break
        try:
            entry = {
                "name": node.name(),
                "class": node.Class(),
                "disabled": _knob_flag(node, "disable"),
                "selected": _knob_flag(node, "selected"),
                "inputs": _node_inputs(node),
            }
        except Exception:  # noqa: BLE001 — skip unreadable node, keep digest
            continue
        try:
            entry["xpos"] = int(node["xpos"].value())
            entry["ypos"] = int(node["ypos"].value())
        except Exception:  # noqa: BLE001 — nodes without graph position
            pass
        if include_knobs and knob_limit:
            knobs = _non_default_knobs(node, knob_limit, max_value_chars)
            if knobs:
                entry["knobs"] = knobs
        if entry["selected"]:
            selected.append(entry["name"])
        out.append(entry)

    return {
        "scene": _script_name() or "(untitled)",
        "frame_range": [_root_knob("first_frame"), _root_knob("last_frame")],
        "fps": _root_knob("fps"),
        "format": _format_dict(_root_knob("format")),
        "views": _jsonify(_root_knob("views")),
        "total_nodes": len(nodes),
        "returned": len(out),
        "truncated": truncated,
        "include_knobs": include_knobs,
        "nodes": out,
        "selected": selected[:50],
        "selected_count": len(selected),
    }


def _h_get_aovs(params: dict) -> dict:
    """Channel/AOV inventory: layers, channels, views and Write outputs."""
    max_channels = max(1, min(int(params.get("max_channels", 200)), 5000))
    try:
        layers = list(nuke.layers())
    except Exception:  # noqa: BLE001 — old engine / stubbed API
        layers = []
    try:
        channels = list(nuke.channels())
    except Exception:  # noqa: BLE001
        channels = []

    layer_map = {name: [] for name in layers}
    unassigned = []
    for channel in channels:
        if "." in channel:
            layer = channel.split(".", 1)[0]
        elif channel in ("red", "green", "blue", "alpha"):
            layer = "rgba"
        else:
            layer = None
        if layer in layer_map:
            layer_map[layer].append(channel)
        else:
            unassigned.append(channel)

    writes = []
    try:
        write_nodes = nuke.allNodes("Write")
    except Exception:  # noqa: BLE001
        write_nodes = []
    for node in write_nodes:
        item = {"node": node.name()}
        for knob_name in ("datatype", "channels", "file", "colorspace"):
            try:
                knob = node.knob(knob_name)
                if knob is not None:
                    item[knob_name] = _shorten(_jsonify(knob.value()), 400)
            except Exception:  # noqa: BLE001 — knob missing on this version
                pass
        writes.append(item)

    return {
        "scene": _script_name() or "(untitled)",
        "views": _jsonify(_root_knob("views")),
        "layers": [
            {"name": name,
             "channels": layer_map[name][:max_channels],
             "channel_count": len(layer_map[name])}
            for name in layers
        ],
        "layer_count": len(layers),
        "channels_total": len(channels),
        "channels": channels[:max_channels],
        "channels_truncated": len(channels) > max_channels,
        "unassigned_channels": unassigned[:max_channels],
        "writes": writes,
    }


def _knob_value(node, name: str, default=None):
    try:
        knob = node.knob(name)
        return knob.value() if knob is not None else default
    except Exception:  # noqa: BLE001 — missing/odd knob
        return default


def _write_state(node) -> dict:
    item = {"node": node.name()}
    for name in ("file", "file_type", "datatype", "channels", "colorspace",
                 "first", "last", "use_limit", "create_directories", "views"):
        item[name] = _jsonify(_knob_value(node, name))
    try:
        use_limit = bool(_knob_value(node, "use_limit", False))
        if use_limit:
            first = int(_knob_value(node, "first", _root_knob("first_frame")))
            last = int(_knob_value(node, "last", _root_knob("last_frame")))
        else:
            first = int(_root_knob("first_frame"))
            last = int(_root_knob("last_frame"))
        item["resolved_range"] = [first, last]
    except Exception:  # noqa: BLE001 — malformed range knobs
        item["resolved_range"] = None
    file_path = item.get("file")
    if isinstance(file_path, str) and file_path:
        item["output_dir"] = os.path.dirname(file_path)
    return item


def _h_get_render_state(params: dict) -> dict:
    """Read-only render overview: Write nodes, resolved ranges and outputs."""
    try:
        current_frame = int(nuke.frame())
    except Exception:  # noqa: BLE001 — engine without playhead
        current_frame = None
    writes = [_write_state(node) for node in nuke.allNodes("Write")]
    return {
        "scene": _script_name() or "(untitled)",
        "frame": current_frame,
        "frame_range": [_root_knob("first_frame"), _root_knob("last_frame")],
        "fps": _root_knob("fps"),
        "format": _format_dict(_root_knob("format")),
        "proxy": bool(_root_knob("proxy")),
        "write_count": len(writes),
        "writes": writes,
    }


def _h_render_write(params: dict) -> dict:
    """Render one explicit Write node (destructive: writes files to disk)."""
    name = str(params.get("write_node") or "").strip()
    if not name:
        raise ValueError("write_node is required (explicit Write node name)")
    node = nuke.toNode(name)
    if node is None:
        raise ValueError("Write node not found: %s" % name)
    if node.Class() != "Write":
        raise ValueError("%s is %s, not a Write node" % (name, node.Class()))

    dry_run = bool(params.get("dry_run", False))
    try:
        step = int(params.get("step", 1))
    except (TypeError, ValueError):
        raise ValueError("step must be an integer")
    if step < 1:
        raise ValueError("step must be >= 1")

    frame_range = params.get("frame_range")
    if frame_range is not None:
        if not isinstance(frame_range, (list, tuple)) or len(frame_range) != 2:
            raise ValueError("frame_range must be [first, last]")
        try:
            first, last = int(frame_range[0]), int(frame_range[1])
        except (TypeError, ValueError):
            raise ValueError("frame_range values must be integers")
    else:
        use_limit = bool(_knob_value(node, "use_limit", False))
        if use_limit:
            first = int(_knob_value(node, "first", _root_knob("first_frame")))
            last = int(_knob_value(node, "last", _root_knob("last_frame")))
        else:
            first = int(_root_knob("first_frame"))
            last = int(_root_knob("last_frame"))
    if last < first:
        raise ValueError("invalid frame range: %d..%d" % (first, last))

    plan = {
        "write_node": node.name(),
        "frame_range": [first, last],
        "step": step,
        "file": _jsonify(_knob_value(node, "file")),
        "datatype": _jsonify(_knob_value(node, "datatype")),
        "dry_run": dry_run,
        "executed": False,
    }
    if dry_run:
        return plan

    started = time.monotonic()
    try:
        nuke.execute(node, first, last, step)
    except Exception as exc:  # noqa: BLE001 — cancelled / failed render
        raise RuntimeError("render failed or cancelled: %s" % exc) from exc
    plan["executed"] = True
    plan["elapsed_seconds"] = round(time.monotonic() - started, 3)
    return plan


def _h_get_color_management(params: dict) -> dict:
    """Read-only color management / OCIO state of the comp."""
    writes = []
    for node in nuke.allNodes("Write"):
        writes.append({
            "node": node.name(),
            "colorspace": _jsonify(_knob_value(node, "colorspace")),
            "datatype": _jsonify(_knob_value(node, "datatype")),
        })
    return {
        "color_management": _jsonify(_root_knob("colorManagement")),
        "ocio_config": _jsonify(_root_knob("OCIO_config")),
        "ocio_config_path": _jsonify(_root_knob("OCIOConfigPath")),
        "custom_ocio_config_path": _jsonify(
            _root_knob("customOCIOConfigPath")),
        "ocio_error": _jsonify(_root_knob("ocio_config_error_knob")),
        "working_space": _jsonify(_root_knob("workingSpaceLUT")),
        "default_viewer_lut": _jsonify(_root_knob("defaultViewerLUT")),
        "monitor_out_lut": _jsonify(_root_knob("monitorOutLUT")),
        "monitor_lut": _jsonify(_root_knob("monitorLut")),
        "views": _jsonify(_root_knob("views")),
        "float_lut": _jsonify(_root_knob("floatLut")),
        "int8_lut": _jsonify(_root_knob("int8Lut")),
        "int16_lut": _jsonify(_root_knob("int16Lut")),
        "log_lut": _jsonify(_root_knob("logLut")),
        "write_colorspaces": writes,
    }


def _h_get_3d_deep_summary(params: dict) -> dict:
    """Read-only 3D/deep inventory: cameras, lights, geometry, projections."""
    max_nodes = max(1, min(int(params.get("max_nodes", 300)), 2000))
    geometry_classes = {
        "Geo", "Card", "Sphere", "Cube", "Cylinder", "Cone", "Axis",
        "TransformGeo", "MergeGeo", "Scene", "EditGeo", "ModelBuilder",
        "SphericalTransform", "UVProject", "Relight", "Material", "Camera",
    }
    render_classes = {
        "ScanlineRender", "RayRender", "PrmanRender", "VRayRenderer",
        "RedshiftRender", "ArnoldRender", "UsdRender",
    }
    buckets = {"cameras": [], "lights": [], "geometry": [],
               "projections": [], "renders": [], "deep": []}
    truncated = False
    total = 0
    for node in nuke.allNodes():
        total += 1
        cls = node.Class()
        if "Deep" in cls:
            bucket = "deep"
        elif "Camera" in cls:
            bucket = "cameras"
        elif "Light" in cls:
            bucket = "lights"
        elif cls in ("Project3D", "ProjectionSolver"):
            bucket = "projections"
        elif cls in render_classes or cls.endswith("Render"):
            bucket = "renders"
        elif cls in geometry_classes:
            bucket = "geometry"
        else:
            continue
        if sum(len(items) for items in buckets.values()) >= max_nodes:
            truncated = True
            break
        entry = {"name": node.name(), "class": cls,
                 "inputs": _node_inputs(node)}
        if bucket == "cameras":
            entry["focal"] = _jsonify(_knob_value(node, "focal"))
            entry["near"] = _jsonify(_knob_value(node, "near"))
            entry["far"] = _jsonify(_knob_value(node, "far"))
        if bucket == "projections":
            entry["projection_type"] = _jsonify(
                _knob_value(node, "projection_type"))
        buckets[bucket].append(entry)
    counts = {name: len(items) for name, items in buckets.items()}
    return {
        "scene": _script_name() or "(untitled)",
        "total_nodes": total,
        "returned": sum(counts.values()),
        "truncated": truncated,
        "counts": counts,
        **buckets,
    }


def _h_ping(params: dict) -> dict:
    server = _server
    try:
        node_count = len(nuke.allNodes())
    except Exception:  # noqa: BLE001
        node_count = None
    return {
        "app": "nuke",
        "bridge_version": VERSION,
        "nuke_version": nuke.NUKE_VERSION_STRING,
        "variant": _nuke_variant(),
        "gui": bool(nuke.GUI),
        "pid": os.getpid(),
        "port": server.port if server else None,
        "scene": _script_name() or "(untitled)",
        "frames": [_root_knob("first_frame"), _root_knob("last_frame")],
        "nodes": node_count,
        "sessions_dir": _sessions_dir(),
    }


def _h_get_scene_info(params: dict) -> dict:
    nodes = nuke.allNodes()
    counts: Dict[str, int] = {}
    for n in nodes:
        counts[n.Class()] = counts.get(n.Class(), 0) + 1
    selected = [n.name() for n in nodes if n["selected"].value()]
    fmt = _format_dict(_root_knob("format"))
    try:
        root = nuke.root()
        modified = bool(root.knob("modified").value())
    except Exception:  # noqa: BLE001
        modified = None
    return {
        "scene": _script_name() or "(untitled)",
        "modified": modified,
        "variant": _nuke_variant(),
        "frame_range": [_root_knob("first_frame"), _root_knob("last_frame")],
        "fps": _root_knob("fps"),
        "format": fmt,
        "proxy": bool(_root_knob("proxy")),
        "total_nodes": len(nodes),
        "counts": counts,
        "selected": selected[:20],
        "selected_count": len(selected),
    }


def _h_get_hierarchy(params: dict) -> dict:
    max_nodes = int(params.get("max_nodes", 800))
    recurse_groups = bool(params.get("recurse_groups", False))
    if recurse_groups:
        nodes = nuke.allNodes(recurseGroups=True)
    else:
        nodes = nuke.allNodes()
    out, truncated = [], False
    for n in nodes:
        if len(out) >= max_nodes:
            truncated = True
            break
        inputs = []
        try:
            for i in range(n.maximumInputs()):
                dep = n.input(i)
                if dep is not None:
                    inputs.append({"index": i, "node": dep.name()})
        except Exception:  # noqa: BLE001 — unusual node classes
            pass
        entry = {
            "name": n.name(),
            "class": n.Class(),
            "xpos": None,
            "ypos": None,
            "disabled": bool(n.knob("disable").value()) if n.knob("disable") else False,
            "selected": bool(n.knob("selected").value()) if n.knob("selected") else False,
            "inputs": inputs,
        }
        try:
            entry["xpos"] = int(n["xpos"].value())
            entry["ypos"] = int(n["ypos"].value())
        except Exception:  # noqa: BLE001 — nodes without graph position
            pass
        out.append(entry)
    return {"total_nodes": len(nodes), "returned": len(out),
            "truncated": truncated, "nodes": out}


def _h_get_screenshot(params: dict) -> dict:
    """Physical capture of the screen/window — the family canon.

    grabWindow(0) grabs the QScreen's own buffer (physical pixels), unlike
    QWidget.grab() which re-renders offscreen in logical pixels and hides
    DPI artifacts. Mode "window" crops the Nuke window out of that grab.
    """
    _QtCore, QtGui, QtWidgets = _qt()

    mode = params.get("mode", "window")
    if mode not in ("window", "screen"):
        raise ValueError("mode must be 'window' or 'screen'")
    filepath = params.get("filepath") or os.path.join(
        tempfile.gettempdir(), "mcp_socket_nuke",
        "shot_%d.png" % int(time.time() * 1000))
    os.makedirs(os.path.dirname(filepath), exist_ok=True)

    main = _main_window(QtWidgets)
    if main is None:
        raise RuntimeError("no visible Nuke main window")

    if params.get("focus"):
        # Raise Nuke before grabbing — otherwise the window rect shows
        # whatever is actually on top. Qt's activateWindow() alone loses to
        # Windows foreground-lock; the ALT-key trick unlocks
        # SetForegroundWindow for our thread (Maya-proven).
        if main.isMinimized():
            main.showMaximized() if main.isMaximized() else main.showNormal()
        main.raise_()
        main.activateWindow()
        try:
            import ctypes
            user32 = ctypes.windll.user32
            user32.keybd_event(0x12, 0, 0, 0)       # ALT down
            user32.keybd_event(0x12, 0, 2, 0)       # ALT up
            user32.SetForegroundWindow(int(main.winId()))
        except Exception:  # noqa: BLE001 — non-Windows or hardening: Qt-only
            pass
        QtWidgets.QApplication.processEvents()
        main.update()
        time.sleep(1.2)
        QtWidgets.QApplication.processEvents()

    screen = main.screen() or QtWidgets.QApplication.primaryScreen()
    full = screen.grabWindow(0)          # physical pixels of that screen
    dpr = full.devicePixelRatio() or 1.0

    if mode == "window":
        geo = main.frameGeometry()
        origin = screen.geometry().topLeft()
        x = int((geo.x() - origin.x()) * dpr)
        y = int((geo.y() - origin.y()) * dpr)
        w = int(geo.width() * dpr)
        h = int(geo.height() * dpr)
        x, y = max(0, x), max(0, y)
        w = min(w, full.width() - x)
        h = min(h, full.height() - y)
        pix = full.copy(x, y, w, h)
    else:
        pix = full

    max_size = params.get("max_size")
    if max_size and max(pix.width(), pix.height()) > int(max_size):
        pix = pix.scaledToHeight(
            int(pix.height() * int(max_size) / max(pix.width(), pix.height())),
            QtGui.Qt.SmoothTransformation)

    ok = pix.save(filepath, "PNG")
    if not ok:
        raise RuntimeError("failed to save %s" % filepath)
    return {"filepath": filepath, "mode": mode,
            "width": pix.width(), "height": pix.height(), "dpr": dpr}


def _h_get_console_log(params: dict) -> dict:
    last_n = int(params.get("last_n", 50))
    text_filter = str(params.get("filter", "") or "")
    stream = str(params.get("stream", "") or "")
    with _LOG_LOCK:
        entries = list(_LOG_RING)
    if stream:
        entries = [e for e in entries if e["stream"] == stream]
    if text_filter:
        entries = [e for e in entries if text_filter.lower() in e["text"].lower()]
    return {"total": len(entries), "entries": entries[-last_n:]}


def _h_clear_console_log(params: dict) -> str:
    with _LOG_LOCK:
        _LOG_RING.clear()
    return "console log cleared"


class CodeExecutionError(RuntimeError):
    """User-code failure that keeps its captured output for the client."""

    def __init__(self, message: str, stdout: str = "", stderr: str = "",
                 traceback_text: str = "") -> None:
        super().__init__(message)
        self.mcp_stdout = stdout
        self.mcp_stderr = stderr
        self.mcp_traceback = traceback_text


def _h_execute_nuke_code(params: dict) -> dict:
    """Run Python inside Nuke with nuke/nukescripts preinjected.

    Behaves like a REPL: the trailing expression's value comes back as
    ``value`` (repr) and ``returned`` (JSON-safe); stdout and stderr are
    captured. A failure raises CodeExecutionError with the traceback, so the
    client sees what broke instead of a bare ``error: true`` flag.

    Undo: by default the snippet runs inside one named undo group
    ("MCP Socket: execute_nuke_code"). Read-only snippets produce an empty
    group, which Nuke discards silently — the undo stack stays clean.
    ``undo_chunk=False`` runs without a group.
    """
    code = params.get("code")
    if not code:
        raise ValueError("code is required")
    undo_chunk = params.get("undo_chunk", True)

    out_buf, err_buf = io.StringIO(), io.StringIO()
    namespace = {
        "__builtins__": __builtins__,
        "nuke": nuke,
        "os": os,
        "json": json,
        "root": nuke.root(),
    }
    try:
        import nukescripts
        namespace["nukescripts"] = nukescripts
    except Exception:  # noqa: BLE001 — stripped builds
        pass
    ret = None
    has_value = False

    def _run_full():
        nonlocal ret, has_value
        tree = ast.parse(code, "<mcp_socket>", "exec")
        last_expr = None
        if tree.body and isinstance(tree.body[-1], ast.Expr):
            last_expr = ast.Expression(tree.body.pop().value)
            ast.fix_missing_locations(last_expr)
        exec(compile(tree, "<mcp_socket>", "exec"), namespace)
        if last_expr is not None:
            ret = eval(compile(last_expr, "<mcp_socket>", "eval"), namespace)
            has_value = True
        else:
            ret = namespace.get("result")
            has_value = ret is not None

    undo_open = False
    if undo_chunk and nuke.GUI:
        try:
            nuke.Undo.begin("%s: execute_nuke_code" % _UNDO_PREFIX)
            undo_open = True
        except Exception as exc:  # noqa: BLE001 — undo disabled/nested group
            print("%s undo group unavailable: %s" % (_TAG, exc))

    failure = None
    try:
        import contextlib
        with contextlib.redirect_stdout(out_buf), \
             contextlib.redirect_stderr(err_buf):
            _run_full()
    except Exception as exc:  # noqa: BLE001 — reported to the client
        failure = exc
    finally:
        if undo_open:
            try:
                nuke.Undo.end()
            except Exception:  # noqa: BLE001
                pass
        _log_append("stdout", out_buf.getvalue())
        _log_append("stderr", err_buf.getvalue())

    if failure is not None:
        raise CodeExecutionError(
            str(failure) or type(failure).__name__,
            stdout=out_buf.getvalue(), stderr=err_buf.getvalue(),
            traceback_text="".join(traceback.format_exception(
                type(failure), failure, failure.__traceback__)),
        ) from failure

    try:
        value_repr = repr(ret) if has_value else None
    except Exception:  # noqa: BLE001 — exotic objects may fail repr
        value_repr = None
    return {
        "returned": _jsonify(ret),
        "stdout": out_buf.getvalue(),
        "stderr": err_buf.getvalue(),
        "error": False,
        "value": value_repr,
    }


def _h_undo_agent_session(params: dict) -> dict:
    """Walk the undo stack back over consecutive "MCP Socket" groups.

    ``nuke.Undo.undoDescribe(0)`` names the most recent undo entry; the walk
    stops at the first foreign label — the user's own work is never undone.
    Empty groups (read-only snippets) never reach the stack, so they don't
    stall the walk. Only meaningful in GUI mode (engine has no undo stack).
    """
    if not nuke.GUI:
        return {"undone": 0,
                "message": "engine mode has no undo stack (GUI sessions only)"}
    undone, stopped_at = 0, None
    while undone < _UNDO_MAX_STEPS:
        label = ""
        try:
            label = nuke.Undo.undoDescribe(0) or ""
        except Exception:  # noqa: BLE001
            break
        if not label.startswith(_UNDO_PREFIX):
            stopped_at = label or "(top of stack reached)"
            break
        nuke.Undo.undo()
        undone += 1
    result = {"undone": undone}
    if stopped_at and undone == 0:
        result["message"] = ("no MCP Socket undo groups on top of the stack "
                             "(top entry: %s)" % stopped_at)
    return result


# ── instance registry (multi-Nuke, family architecture) ──────────────────

def _registry_dir() -> str:
    return os.path.join(tempfile.gettempdir(), "mcp_socket_nuke_instances")


def _write_registry() -> None:
    try:
        os.makedirs(_registry_dir(), exist_ok=True)
        data = {"pid": os.getpid(),
                "port": _server.port if _server else None,
                "version": VERSION,
                "scene": _script_name(),
                "ts": time.time()}
        path = os.path.join(_registry_dir(), "pid_%d.json" % os.getpid())
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(data, fh)
    except OSError as exc:
        print("%s registry write failed: %s" % (_TAG, exc))


def _remove_registry() -> None:
    try:
        os.remove(os.path.join(_registry_dir(), "pid_%d.json" % os.getpid()))
    except OSError:
        pass


def _h_list_instances(params: dict) -> dict:
    fresh, stale = [], 0
    for path in glob.glob(os.path.join(_registry_dir(), "pid_*.json")):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError):
            continue
        entry = {"pid": data.get("pid"), "port": data.get("port"),
                 "version": data.get("version"), "scene": data.get("scene"),
                 "age_seconds": round(time.time() - data.get("ts", 0), 1)}
        if entry["age_seconds"] <= _STALE_SECONDS:
            fresh.append(entry)
        else:
            stale += 1
    fresh.sort(key=lambda e: (e["port"] or 0))
    return {"instances": fresh, "stale_seen": stale}


# ── session replay ────────────────────────────────────────────────────────

def _h_replay_last_session(params: dict) -> dict:
    path = _last_session_file()
    if not path:
        return {"replayed": 0, "message": "no session log found"}
    steps = []
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    steps.append(json.loads(line))
    except (OSError, ValueError) as exc:
        raise RuntimeError("cannot read session log: %s" % exc)

    summary = {"file": path, "total": len(steps), "replayed": 0,
               "skipped_readonly": 0, "skipped_replayed": 0,
               "skipped_side_effect": 0, "failed": []}
    will_run = any(e.get("type") not in _REPLAY_READONLY
                   and e.get("type") not in _REPLAY_NEVER
                   and not e.get("replay")
                   for e in steps)
    # One undo entry for the whole replay: a single Undo rolls back the run.
    # Code steps run with undo_chunk=False so they do not open nested groups.
    undo_open = False
    if will_run and nuke.GUI:
        try:
            nuke.Undo.begin("%s: replay" % _UNDO_PREFIX)
            undo_open = True
        except Exception as exc:  # noqa: BLE001 — undo disabled
            print("%s replay undo group unavailable: %s" % (_TAG, exc))
    try:
        for entry in steps:
            ctype = entry.get("type")
            if ctype in _REPLAY_READONLY:
                summary["skipped_readonly"] += 1
                continue
            if ctype in _REPLAY_NEVER:
                summary["skipped_side_effect"] += 1
                continue
            if entry.get("replay"):
                summary["skipped_replayed"] += 1
                continue
            params = dict(entry.get("params") or {})
            if ctype in ("execute_nuke_code", "execute_code"):
                params["undo_chunk"] = False
            command = {"type": ctype, "params": params}
            response = _execute_command(command, replay=True)
            if response.get("status") == "success":
                summary["replayed"] += 1
            else:
                summary["failed"].append({"type": ctype,
                                          "error": response.get("message", "")})
    finally:
        if undo_open:
            try:
                nuke.Undo.end()
            except Exception:  # noqa: BLE001
                pass
    return summary


def _h_get_session_log_path(params: dict) -> dict:
    return {"dir": _sessions_dir(), "last_file": _last_session_file()}


COMMANDS = {
    "ping": _h_ping,
    "get_scene_info": _h_get_scene_info,
    "get_hierarchy": _h_get_hierarchy,
    "get_comp_digest": _h_get_comp_digest,
    "get_aovs": _h_get_aovs,
    "get_render_state": _h_get_render_state,
    "render_write": _h_render_write,
    "get_color_management": _h_get_color_management,
    "get_3d_deep_summary": _h_get_3d_deep_summary,
    "get_screenshot": _h_get_screenshot,
    "get_console_log": _h_get_console_log,
    "clear_console_log": _h_clear_console_log,
    "execute_nuke_code": _h_execute_nuke_code,
    "undo_agent_session": _h_undo_agent_session,
    "list_instances": _h_list_instances,
    "replay_last_session": _h_replay_last_session,
    "get_session_log_path": _h_get_session_log_path,
}


# ── TCP server ────────────────────────────────────────────────────────────

_TRACEBACK_TAIL_LINES = 30


def _error_response(exc: BaseException) -> dict:
    """Protocol error payload: message, short traceback and captured stderr."""
    tb = getattr(exc, "mcp_traceback", None) or "".join(
        traceback.format_exception(type(exc), exc, exc.__traceback__))
    response = {
        "status": "error",
        "message": str(exc) or type(exc).__name__,
        "traceback": "\n".join(tb.splitlines()[-_TRACEBACK_TAIL_LINES:]),
    }
    stderr = getattr(exc, "mcp_stderr", "")
    if stderr:
        response["stderr"] = stderr
    return response


class _DocFramer:
    """Incremental JSON document boundary scanner (no length prefix on wire).

    Linear over the bytes received once, unlike the old parser that re-ran
    json.loads on every prefix.
    """

    __slots__ = ("i", "depth", "in_string", "escaped", "started")

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.i = 0
        self.depth = 0
        self.in_string = False
        self.escaped = False
        self.started = False

    def scan(self, buf: bytes) -> int:
        """Index just past the first complete document, -1 if incomplete,
        -2 if the buffer does not start with a JSON object/array."""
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


def _execute_command(command: dict, replay: bool = False,
                     record: bool = True) -> dict:
    cmd_type = command.get("type")
    params = command.get("params") or {}
    if not isinstance(cmd_type, str):
        return {"status": "error", "message": "Missing 'type' in command"}
    handler = COMMANDS.get(cmd_type)
    if handler is None:
        return {"status": "error",
                "message": "Unknown command type: %r. Known: %s"
                           % (cmd_type, sorted(COMMANDS))}
    # Bind before calling: a TypeError raised *inside* a handler is an
    # execution error, not a bad request.
    if isinstance(params, dict):
        try:
            inspect.signature(handler).bind(params)
        except TypeError as exc:
            return {"status": "error",
                    "message": "Bad params for %r: %s" % (cmd_type, exc)}
        except (ValueError, AttributeError):
            pass
    started = time.monotonic()
    try:
        result = handler(params) if isinstance(params, dict) else handler()
    except Exception as exc:  # noqa: BLE001 — protocol error, not a crash
        response = _error_response(exc)
        if record:
            _record(command, response, replay)
        return response
    elapsed = time.monotonic() - started
    if elapsed > _HANDLER_WARN_SECONDS:
        print("%s slow command %r: %.1fs" % (_TAG, cmd_type, elapsed))
    if record:
        _record(command, {"status": "success"}, replay)
    return {"status": "success", "result": result}


class _ClientConnection:
    """One accepted socket: reader thread (recv) + writer thread (sendall).

    Replies are produced on Nuke's main thread and queued here, so a slow or
    dead client can never block the UI; the session log is written only after
    the reply was actually sent.
    """

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.replies: "queue.Queue" = queue.Queue()
        self._lock = threading.Lock()
        self._pending = 0
        self._drained = threading.Event()
        self._drained.set()
        self.writer = threading.Thread(target=self._write_loop, daemon=True)

    def start(self) -> None:
        self.writer.start()

    @property
    def pending(self) -> int:
        with self._lock:
            return self._pending

    def expect_reply(self) -> None:
        with self._lock:
            self._pending += 1
            self._drained.clear()

    def deliver(self, response: dict, meta: dict) -> None:
        self.replies.put((response, meta))

    def wait_drained(self, timeout: float) -> bool:
        return self._drained.wait(timeout)

    def close(self) -> None:
        self.replies.put(None)
        try:
            self.sock.close()
        except OSError:
            pass

    def _write_loop(self) -> None:
        while True:
            item = self.replies.get()
            if item is None:
                return
            response, meta = item
            delivered = False
            try:
                self.sock.settimeout(_SEND_TIMEOUT)
                self.sock.sendall(json.dumps(response).encode("utf-8"))
                delivered = True
            except OSError as exc:
                print("%s reply not delivered: %s" % (_TAG, exc))
            finally:
                with self._lock:
                    self._pending = max(0, self._pending - 1)
                    if self._pending == 0:
                        self._drained.set()
                if meta.get("command"):
                    _record(meta["command"], meta["response"],
                            reply_delivered=delivered)


class MCPSocketServer:
    """Single-port TCP server marshalling commands to Nuke's main thread."""

    def __init__(self, host: str = _DEFAULT_HOST, port: int = _DEFAULT_PORT):
        self.host = host
        self.port = port
        self.preferred_port = port
        self.running = False
        self.socket: Optional[socket.socket] = None
        self._active_clients = 0
        self._total_commands = 0
        self._lock = threading.Lock()
        # Live connections: stop() closes their sockets so reader/writer
        # threads cannot outlive a reload holding an old socket.
        self._connections: set = set()
        self._connections_lock = threading.Lock()

    def start(self) -> bool:
        last_error: Optional[OSError] = None
        for offset in range(_PORT_OFFSETS + 1):
            candidate = self.preferred_port + offset
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            if os.name == 'nt':
                # Windows: SO_REUSEADDR lets a SECOND Nuke bind the same port
                # successfully (both listen, all connections go to the first
                # binder) so the multi-Nuke fallback to 9898+ never triggered.
                # An exclusive bind makes "port busy" honest and the port
                # offset actually work.
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            else:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((self.host, candidate))
            except OSError as exc:
                sock.close()
                last_error = exc
                continue
            self.port = candidate
            break
        else:
            print("%s failed to bind %s:%d-%d: %s"
                  % (_TAG, self.host, self.preferred_port,
                     self.preferred_port + _PORT_OFFSETS, last_error))
            return False
        sock.listen(1)
        sock.settimeout(_ACCEPT_TIMEOUT)
        self.socket = sock
        self.running = True
        print("%s server started on %s:%d (v%s, %s, gui=%s)"
              % (_TAG, self.host, self.port, VERSION, _nuke_variant(),
                 bool(nuke.GUI)))
        return True

    def stop(self) -> None:
        self.running = False
        if self.socket is not None:
            try:
                self.socket.close()
            except OSError:
                pass
            self.socket = None
        # Close live connections too: their reader/writer threads must not
        # survive a reload holding an old socket.
        with self._connections_lock:
            connections = list(self._connections)
        for conn in connections:
            conn.close()
        print("%s server stopped" % _TAG)

    def accept_loop(self) -> None:
        sock = self.socket
        if sock is None:
            return
        while self.running:
            try:
                client, address = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self.running:
                    break
                time.sleep(0.25)
                continue
            with self._lock:
                self._active_clients += 1
            threading.Thread(target=self._client_loop, args=(client,),
                             daemon=True).start()

    def _client_loop(self, client: socket.socket) -> None:
        # The idle timeout only applies between commands: while one runs the
        # loop re-arms it, so a long render/export keeps its socket.
        client.settimeout(_CLIENT_IDLE_TIMEOUT)
        conn = _ClientConnection(client)
        conn.start()
        with self._connections_lock:
            self._connections.add(conn)
        buffer = b""
        framer = _DocFramer()
        try:
            while self.running:
                try:
                    data = client.recv(_RECV_CHUNK)
                except socket.timeout:
                    if conn.pending:
                        continue  # command still running — not a zombie
                    print("%s client idle, closing" % _TAG)
                    break
                if not data:
                    if conn.pending:
                        conn.wait_drained(_DRAIN_WAIT_SECONDS)
                    break
                buffer += data
                if len(buffer) > _MAX_REQUEST_BYTES:
                    self._reject(conn, "Request too large: over %d bytes. "
                                       "Split it into several commands."
                                 % _MAX_REQUEST_BYTES)
                    break
                while buffer:
                    end = framer.scan(buffer)
                    if end == -1:
                        break
                    if end < 0:
                        self._reject(conn, "Expected a JSON object or array")
                        return
                    raw, buffer = buffer[:end], buffer[end:]
                    framer.reset()
                    try:
                        command = json.loads(raw.decode("utf-8"))
                    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                        self._reject(conn, "Malformed JSON: %s" % exc)
                        return
                    if not isinstance(command, dict):
                        self._reject(conn, "Command must be a JSON object")
                        return
                    with self._lock:
                        self._total_commands += 1
                    conn.expect_reply()
                    self._dispatch(conn, command)
        except (ConnectionError, OSError) as exc:
            print("%s connection error: %s" % (_TAG, exc))
        except Exception as exc:  # noqa: BLE001 — never die silently
            print("%s client thread crashed: %s" % (_TAG, exc))
            traceback.print_exc()
        finally:
            with self._connections_lock:
                self._connections.discard(conn)
            with self._lock:
                self._active_clients = max(0, self._active_clients - 1)
            conn.close()
            if conn.writer.is_alive() and conn.writer is not threading.current_thread():
                conn.writer.join(timeout=2.0)

    def _reject(self, conn: _ClientConnection, message: str) -> None:
        """Answer an unusable request with one clear error, then drop it."""
        conn.expect_reply()
        conn.deliver({"status": "error", "message": message},
                     {"command": None, "response": {"status": "error"}})
        conn.wait_drained(_SEND_TIMEOUT + 1.0)

    def _dispatch(self, conn: _ClientConnection, command: dict) -> None:
        """Run the command on Nuke's main thread (GUI) or inline (engine)."""
        if not nuke.GUI:
            # Engine mode: no event loop to marshal into — run directly.
            # (Headless smoke tests only; never the user's live session.)
            try:
                response = _execute_command(command, record=False)
            except Exception as exc:  # noqa: BLE001 — surface as protocol error
                response = {"status": "error",
                            "message": "%s: %s" % (type(exc).__name__, exc)}
            conn.deliver(response, {"command": command, "response": response})
            return

        def runner():
            try:
                response = _execute_command(command, record=False)
            except Exception as exc:  # noqa: BLE001 — main-thread marshalling
                response = {"status": "error",
                            "message": "main thread: %s" % exc}
            conn.deliver(response, {"command": command, "response": response})
            return response

        try:
            nuke.executeInMainThread(runner)
        except Exception as exc:  # noqa: BLE001 — Nuke busy/shutting down
            response = {"status": "error",
                        "message": "could not reach main thread: %s" % exc}
            conn.deliver(response, {"command": command, "response": response})

# ── UI (thin shell over ui.py; lazy import keeps headless runs clean) ─────

def show_window() -> None:
    global _window
    try:
        from mcp_socket_nuke import ui
    except Exception as exc:  # noqa: BLE001
        print("%s cannot open window: %s" % (_TAG, exc))
        return
    _window = ui.show_window(server_module=sys.modules[__name__],
                             current=_window)


# ── heartbeat (daemon thread — no QTimer; instance registry) ─────────────

def _heartbeat_loop() -> None:
    while not _stop_event.wait(timeout=_HEARTBEAT_SECONDS):
        _install_log_tee()      # self-heal: reinstall may leave stale wrappers
        if _server is not None and _server.running:
            _write_registry()


def _start_heartbeat() -> None:
    global _heartbeat_thread
    if _heartbeat_thread is not None and _heartbeat_thread.is_alive():
        return
    _stop_event.clear()
    _write_registry()
    _heartbeat_thread = threading.Thread(target=_heartbeat_loop, daemon=True)
    _heartbeat_thread.start()


def _stop_heartbeat() -> None:
    _stop_event.set()


# ── start/stop (called from menu.py — signature preserved) ────────────────

def start(port: int = _DEFAULT_PORT) -> bool:
    global _server, _thread
    if _server is not None and _server.running:
        print("%s already running on %s:%d" % (_TAG, _server.host, _server.port))
        return True
    _server = MCPSocketServer(port=port)
    if not _server.start():
        _server = None
        return False
    _thread = threading.Thread(target=_server.accept_loop, daemon=True)
    _thread.start()
    _install_log_tee()
    _start_heartbeat()
    return True


def stop() -> None:
    global _server, _thread
    if _server:
        _server.stop()
        _server = None
    _thread = None
    _stop_heartbeat()
    _remove_registry()
    _restore_streams()
    print("%s stopped" % _TAG)
