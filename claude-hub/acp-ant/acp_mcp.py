# -*- coding: utf-8 -*-
"""Loopback Streamable HTTP MCP bridge, tool virtualizer, spill store, and session registry for ACP-Ant.

Adapts Liftgate's tool-calling core to Python asyncio with zero external dependencies:
  - Loopback HTTP/1.1 MCP server on 127.0.0.1:0 (`POST /mcp/{token}`)
  - In-flight `session/prompt` suspension on client `tools/call` & instant resume on `tool_result`
  - 0-RTT local tools (`read_context_spill`, `search_client_tools`) + preflight argument healing
  - Adaptive tool virtualization (keeps `tools/list` <= 40 tools and <= 34 KiB below agy's ~55 KiB cliff)
  - SpillStore (spills tool results > 9,600 B below agy's ~10,163 B truncation cliff)
  - Selective `session/request_permission` allow-check for `lg` MCP calls only
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Callable, Awaitable

log = logging.getLogger("acp-ant.mcp")

MCP_SERVER_NAME = "lg"
MCP_CANCEL_SOCKET_GRACE = 0.05  # 50 ms grace so `session/cancel` closes agy's socket without spurious errors


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    v = os.environ.get(name)
    return default if v is None else v.strip().lower() not in ("0", "false", "no", "off", "")


MCP_TOOLS = _env_bool("AGY_MCP_TOOLS", True)
MCP_SUSPEND_TTL = max(30, _env_int("AGY_SUSPEND_TTL", 600))
MCP_MAX_SUSPENDED = max(1, _env_int("AGY_MAX_SUSPENDED", 32))
SPILL_BYTES = max(1024, _env_int("AGY_SPILL_BYTES", 9600))
MAX_PREFLIGHT_RETRIES = max(1, _env_int("AGY_MAX_PREFLIGHT_RETRIES", 3))

PASSTHROUGH_MAX_TOOLS = 36
PASSTHROUGH_MAX_BYTES = 28_672
VIRTUAL_MAX_TOOLS = 40
VIRTUAL_MAX_BYTES = 34_816
VIRTUAL_DIRECT_CAP = 16
VIRTUAL_DESC_CAP = 2048

_CORE_TOOL_HINTS = (
    "read", "read_file", "write", "write_file", "edit", "edit_file", "apply_patch",
    "bash", "execute_bash", "exec", "exec_command", "shell", "run_command",
    "grep", "search_files", "glob", "list_files", "webfetch", "web_fetch",
)


class McpCancelledError(Exception):
    """Raised when a parked MCP tool call is cancelled or the session closes."""


def strip_call_prefix(cid: str) -> str:
    s = str(cid or "").strip()
    for pfx in ("call_", "toolu_"):
        if s.startswith(pfx):
            return s[len(pfx):]
    return s


def sanitize_tool_name(raw: str, used: set[str]) -> str:
    """Convert arbitrary client tool name into an MCP-safe identifier (max 52 chars, unique)."""
    name = str(raw or "").strip()
    if name.startswith("__"):
        name = "lg_internal_" + name[2:]
    out = []
    for ch in name:
        if ch.isascii() and (ch.isalnum() or ch in ("_", "-")):
            out.append(ch)
        elif ch == ".":
            out.append("__")
        else:
            out.append("_")
    clean = "".join(out)
    if not clean or not (clean[0].isascii() and (clean[0].isalpha() or clean[0] == "_")):
        clean = "tool_" + clean
    clean = clean[:52]
    if clean not in used:
        used.add(clean)
        return clean
    stem = clean[:46]
    idx = 2
    while True:
        cand = f"{stem}_{idx}"[:52]
        if cand not in used:
            used.add(cand)
            return cand
        idx += 1


def normalize_schema(schema: Any) -> dict:
    """Ensure a valid JSON Schema object with top-level type=object and properties dict."""
    if not isinstance(schema, dict) or not schema:
        return {"type": "object", "properties": {}}
    s = copy.deepcopy(schema)
    s.pop("$schema", None)
    t = s.get("type")
    if t is not None and t != "object":
        return {"type": "object", "properties": {"value": s}, "required": ["value"]}
    s["type"] = "object"
    if not isinstance(s.get("properties"), dict):
        s["properties"] = {}
    return s


def _allows_type(prop: Any, target: str) -> bool:
    if not isinstance(prop, dict):
        return False
    t = prop.get("type")
    if t == target or (isinstance(t, list) and target in t):
        return True
    for comb in ("anyOf", "oneOf"):
        alts = prop.get(comb)
        if isinstance(alts, list) and any(_allows_type(a, target) for a in alts):
            return True
    return False


def _allows_null(prop: Any) -> bool:
    return _allows_type(prop, "null")


def coerce_stringified_container_fields(args: dict, schema: dict) -> dict:
    """Parse JSON-encoded string values for fields whose schema strictly expects array/object."""
    props = schema.get("properties")
    if not isinstance(props, dict) or not isinstance(args, dict):
        return args
    out = dict(args)
    for k, v in list(out.items()):
        if not isinstance(v, str):
            continue
        prop = props.get(k)
        if not isinstance(prop, dict):
            continue
        if _allows_type(prop, "string"):
            continue
        expects_arr = _allows_type(prop, "array")
        expects_obj = _allows_type(prop, "object")
        if not (expects_arr or expects_obj):
            continue
        sv = v.strip()
        if not ((expects_arr and sv.startswith("[")) or (expects_obj and sv.startswith("{"))):
            continue
        try:
            parsed = json.loads(sv)
        except ValueError:
            continue
        if (expects_arr and isinstance(parsed, list)) or (expects_obj and isinstance(parsed, dict)):
            out[k] = parsed
    return out


def _custom_preferred_key(name: str) -> str:
    low = name.lower()
    if "patch" in low:
        return "patch"
    if any(k in low for k in ("exec", "repl", "eval")):
        return "code"
    return "input"


def _unwrap_custom_args(args: Any, preferred_key: str) -> str:
    if isinstance(args, str):
        return args
    if isinstance(args, dict):
        for k in (preferred_key, "code", "patch", "input", "diff", "content"):
            val = args.get(k)
            if isinstance(val, str):
                return val
        return json.dumps(args, ensure_ascii=False)
    return str(args or "")


def _wire_size(name: str, desc: str, schema: dict) -> int:
    return len(name.encode("utf-8")) + len(desc.encode("utf-8")) + len(
        json.dumps(schema, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )


_READ_CONTEXT_SPILL_SCHEMA = {
    "type": "object",
    "properties": {
        "path": {"type": "string", "description": "Spill file path or filename referenced in a truncation notice."},
        "start_line": {"type": "integer", "description": "1-based starting line number (default 1)."},
        "byte_offset": {"type": "integer", "description": "0-based byte offset within start_line (default 0)."},
        "max_lines": {"type": "integer", "description": "Maximum lines to return (1..400, default 250; bounded to <= 9 KB)."},
        "query": {"type": "string", "description": "Optional case-insensitive substring filter."},
    },
    "required": ["path"],
}

_SEARCH_CLIENT_TOOLS_SCHEMA = {
    "type": "object",
    "properties": {
        "query": {"type": "string", "description": "Keyword(s) to match tool names or descriptions. Empty lists tools."},
        "limit": {"type": "integer", "description": "Maximum matching tools to return (1..25, default 10)."},
    },
}

_CALL_CLIENT_TOOL_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Exact client tool name returned by search_client_tools."},
        "arguments": {"type": "object", "description": "Arguments object matching the target tool's inputSchema."},
    },
    "required": ["name"],
}


@dataclass
class ToolEntry:
    client_name: str
    mcp_name: str
    description: str
    schema: dict
    is_custom: bool = False
    preferred_key: str = "input"
    wire_bytes: int = 0


class ToolCatalog:
    """Manages client tool normalization, adaptive virtualization, and 0-RTT preflight healing."""

    def __init__(self, tools: list[dict], custom_names: set[str] | None = None, include_spill: bool = True) -> None:
        custom_names = custom_names or set()
        used: set[str] = {"read_context_spill", "search_client_tools", "call_client_tool"}
        self.entries: list[ToolEntry] = []
        self.by_mcp: dict[str, ToolEntry] = {}
        self.by_client: dict[str, ToolEntry] = {}
        self.include_spill = include_spill
        self.virtualized = False
        self._direct: list[ToolEntry] = []
        self._hidden: list[ToolEntry] = []

        for t in tools or []:
            cname = str(t.get("name") or "").strip()
            if not cname:
                continue
            is_custom = bool(t.get("custom")) or (cname in custom_names)
            pref = _custom_preferred_key(cname)
            desc = str(t.get("description") or "").strip()
            if is_custom:
                schema = {
                    "type": "object",
                    "properties": {pref: {"type": "string", "description": "Free-form text payload."}},
                    "required": [pref],
                }
            else:
                schema = normalize_schema(t.get("parameters"))
            mname = sanitize_tool_name(cname, used)
            entry = ToolEntry(
                client_name=cname,
                mcp_name=mname,
                description=desc,
                schema=schema,
                is_custom=is_custom,
                preferred_key=pref,
                wire_bytes=_wire_size(mname, desc, schema),
            )
            self.entries.append(entry)
            self.by_mcp[mname] = entry
            self.by_client.setdefault(cname, entry)

        self._build_layout()

    def _build_layout(self) -> None:
        spill_bytes = _wire_size("read_context_spill", "Read truncated spill output saved by the gateway.", _READ_CONTEXT_SPILL_SCHEMA) if self.include_spill else 0
        total_bytes = spill_bytes + sum(e.wire_bytes for e in self.entries)
        if len(self.entries) <= PASSTHROUGH_MAX_TOOLS and total_bytes <= PASSTHROUGH_MAX_BYTES:
            self.virtualized = False
            self._direct = list(self.entries)
            self._hidden = []
            return

        self.virtualized = True
        reserve = spill_bytes + _wire_size(
            "search_client_tools", "Search hidden client tools by name or keyword.", _SEARCH_CLIENT_TOOLS_SCHEMA
        ) + _wire_size(
            "call_client_tool", "Invoke a hidden client tool found via search_client_tools.", _CALL_CLIENT_TOOL_SCHEMA
        )

        def rank(e: ToolEntry) -> tuple[int, int]:
            low = e.client_name.lower()
            is_core = 0 if (low in _CORE_TOOL_HINTS or any(low.endswith("_" + h) for h in _CORE_TOOL_HINTS)) else 1
            return (is_core, e.wire_bytes)

        ordered = sorted(self.entries, key=rank)
        used_bytes = reserve
        max_direct = min(VIRTUAL_DIRECT_CAP, VIRTUAL_MAX_TOOLS - (3 if self.include_spill else 2))
        direct: list[ToolEntry] = []
        hidden: list[ToolEntry] = []
        for e in ordered:
            desc = e.description[:VIRTUAL_DESC_CAP]
            cost = _wire_size(e.mcp_name, desc, e.schema)
            if len(direct) < max_direct and used_bytes + cost <= VIRTUAL_MAX_BYTES:
                if len(desc) < len(e.description):
                    e.description = desc
                    e.wire_bytes = cost
                direct.append(e)
                used_bytes += cost
            else:
                hidden.append(e)
        self._direct = direct
        self._hidden = hidden

    def mcp_tools(self) -> list[dict]:
        """Tool definitions exposed on MCP `tools/list`."""
        out: list[dict] = []
        for e in self._direct:
            item: dict[str, Any] = {"name": e.mcp_name, "inputSchema": e.schema}
            if e.description:
                item["description"] = e.description
            out.append(item)
        if self.virtualized:
            out.append({
                "name": "search_client_tools",
                "description": f"Search {len(self._hidden)} additional client tools by keyword and inspect their schemas.",
                "inputSchema": _SEARCH_CLIENT_TOOLS_SCHEMA,
            })
            out.append({
                "name": "call_client_tool",
                "description": "Call any client tool discovered via search_client_tools by its exact client name.",
                "inputSchema": _CALL_CLIENT_TOOL_SCHEMA,
            })
        if self.include_spill:
            out.append({
                "name": "read_context_spill",
                "description": "Read a slice of a truncated tool output saved to a spill file.",
                "inputSchema": _READ_CONTEXT_SPILL_SCHEMA,
            })
        return out

    def search(self, query: str = "", limit: int = 10) -> str:
        q = str(query or "").strip().lower()
        lim = max(1, min(25, int(limit or 10)))
        tokens = [tok for tok in re.split(r"\s+", q) if tok]
        scored: list[tuple[int, ToolEntry]] = []
        pool = self._hidden if self._hidden else self.entries
        for e in pool:
            hay_name = e.client_name.lower()
            hay_desc = e.description.lower()
            if not tokens:
                scored.append((0, e))
                continue
            score = 0
            for tok in tokens:
                if tok in hay_name:
                    score += 3
                elif tok in hay_desc:
                    score += 1
            if score > 0:
                scored.append((-score, e))
        scored.sort(key=lambda x: (x[0], x[1].client_name))
        hits = [e for _s, e in scored[:lim]]
        if not hits:
            return f"No hidden client tools matched {query!r}. Total tools: {len(self.entries)}."
        rows = [
            {
                "name": e.client_name,
                "description": e.description[:400],
                "inputSchema": e.schema,
            }
            for e in hits
        ]
        return json.dumps({"matched": len(hits), "total_hidden": len(self._hidden), "tools": rows}, ensure_ascii=False)

    def resolve_and_heal(self, mcp_name: str, raw_args: Any, spill_store: "SpillStore | None") -> tuple[str, Any, Any]:
        """Resolve an MCP `tools/call` into either:
        - `("local", text_str, is_error_bool)` for 0-RTT local tools or preflight rejections
        - `("client", ToolEntry, healed_args_or_str)` for suspended client execution
        """
        name = str(mcp_name or "").strip()
        pfx = f"mcp_{MCP_SERVER_NAME}_"
        if name.startswith(pfx):
            name = name[len(pfx):]
        args = raw_args
        if isinstance(args, str):
            try:
                parsed = json.loads(args) if args.strip() else {}
                if isinstance(parsed, dict):
                    args = parsed
            except ValueError:
                pass

        if name == "read_context_spill":
            if spill_store is None:
                return ("local", "Spill store is not enabled.", True)
            a = args if isinstance(args, dict) else {}
            path = str(a.get("path") or "").strip()
            if not path:
                return ("local", "Missing required parameter 'path' for read_context_spill.", True)
            try:
                text = spill_store.read_spill(
                    path=path,
                    start_line=int(a.get("start_line") or 1),
                    byte_offset=int(a.get("byte_offset") or 0),
                    max_lines=int(a.get("max_lines") or 250),
                    query=str(a.get("query") or ""),
                )
                return ("local", text, False)
            except Exception as e:  # noqa: BLE001
                return ("local", f"read_context_spill error: {e}", True)

        if name == "search_client_tools":
            a = args if isinstance(args, dict) else {}
            try:
                lim = int(a.get("limit") or 10)
            except (TypeError, ValueError):
                lim = 10
            return ("local", self.search(str(a.get("query") or ""), lim), False)

        if name == "call_client_tool":
            a = args if isinstance(args, dict) else {}
            target_name = str(a.get("name") or "").strip()
            if not target_name:
                return ("local", "Missing required parameter 'name' for call_client_tool.", True)
            entry = self.by_client.get(target_name) or self.by_mcp.get(target_name)
            if entry is None:
                return ("local", f"Unknown client tool {target_name!r}. Call search_client_tools first.", True)
            args = a.get("arguments")
            if args is None:
                args = {}
            elif isinstance(args, str):
                try:
                    parsed = json.loads(args)
                    if isinstance(parsed, dict):
                        args = parsed
                except ValueError:
                    if not entry.is_custom:
                        return ("local", f"Invalid JSON string in 'arguments' for {target_name!r}.", True)
        else:
            entry = self.by_mcp.get(name) or self.by_client.get(name)
            if entry is None:
                hint = " Use search_client_tools to discover available tools." if self.virtualized else ""
                return ("local", f"Unknown tool {name!r}.{hint}", True)

        if entry.is_custom and isinstance(args, str):
            args = {entry.preferred_key: args}
        if not isinstance(args, dict):
            return ("local", f"Tool {entry.client_name!r} expects a JSON object of arguments.", True)

        props = entry.schema.get("properties") if isinstance(entry.schema.get("properties"), dict) else {}
        healed = dict(args)
        if "toolSummary" in healed and "toolSummary" not in props:
            healed.pop("toolSummary", None)
        healed = coerce_stringified_container_fields(healed, entry.schema)

        if not any(k in entry.schema for k in ("oneOf", "anyOf", "allOf")):
            req = entry.schema.get("required")
            if isinstance(req, list) and req:
                missing = [
                    r for r in req
                    if r not in healed or (healed[r] is None and not _allows_null(props.get(r)))
                ]
                if missing:
                    compact_schema = json.dumps(entry.schema, ensure_ascii=False, separators=(",", ":"))
                    msg = (
                        f"Missing required parameter(s) {missing} for `{entry.client_name}` "
                        f"(provided keys: {list(healed.keys())}).\n"
                        f"Exact inputSchema:\n{compact_schema}\n"
                        f"Retry the call with all required parameters."
                    )
                    return ("local", msg, True)

        if entry.is_custom:
            return ("client", entry, _unwrap_custom_args(healed, entry.preferred_key))
        return ("client", entry, healed)


class SpillStore:
    """Stores oversized tool outputs (> SPILL_BYTES) on disk for 0-RTT sliced retrieval."""

    def __init__(self, root_dir: str) -> None:
        self.dir = os.path.join(root_dir, "spills")
        os.makedirs(self.dir, mode=0o700, exist_ok=True)

    def format_tool_result(self, text: str, spill_bytes: int = SPILL_BYTES) -> str:
        raw = (text or "").encode("utf-8", errors="replace")
        if len(raw) <= spill_bytes:
            return text
        os.makedirs(self.dir, mode=0o700, exist_ok=True)
        fname = f"spill_{secrets.token_hex(12)}.txt"
        fpath = os.path.join(self.dir, fname)
        fd = os.open(fpath, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(raw)
        head = text[:3500]
        tail = text[-1500:] if len(text) > 5000 else ""
        notice = (
            f"\n\n[... output truncated: {len(raw)} bytes saved to spill file '{fname}'. "
            f"Call read_context_spill(path='{fname}', start_line=1, max_lines=250) to inspect any section. ...]\n\n"
        )
        return head + notice + tail

    def read_spill(self, path: str, start_line: int = 1, byte_offset: int = 0, max_lines: int = 250, query: str = "") -> str:
        fname = os.path.basename(str(path or "").strip())
        if not fname or fname in (".", ".."):
            raise ValueError("invalid spill filename")
        fpath = os.path.join(self.dir, fname)
        if not os.path.isfile(fpath):
            raise FileNotFoundError(f"spill file {fname!r} not found or expired")
        sline = max(1, int(start_line or 1))
        boff = max(0, int(byte_offset or 0))
        mlines = max(1, min(400, int(max_lines or 250)))
        q = str(query or "").strip().lower()

        with open(fpath, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
        total_lines = len(lines)
        if q:
            matched = [(i + 1, ln) for i, ln in enumerate(lines) if i + 1 >= sline and q in ln.lower()]
            selected = matched[:mlines]
            chunks: list[str] = []
            used = 0
            last_ln = sline
            for ln_no, ln in selected:
                piece = f"{ln_no}: {ln}"
                b = len(piece.encode("utf-8"))
                if used + b > 9000 and chunks:
                    break
                chunks.append(piece)
                used += b
                last_ln = ln_no
            header = f"[spill={fname} query={query!r} matches={len(matched)} total_lines={total_lines}]\n"
            return header + "".join(chunks)

        idx = sline - 1
        if idx >= total_lines:
            return f"[spill={fname} total_lines={total_lines}: start_line {sline} is past EOF]"
        chunks = []
        used = 0
        end_line = idx
        for pos in range(idx, min(total_lines, idx + mlines)):
            ln = lines[pos]
            if pos == idx and boff > 0:
                ln_bytes = ln.encode("utf-8")
                ln = ln_bytes[boff:].decode("utf-8", errors="replace")
            piece = f"{pos + 1}: {ln}"
            b = len(piece.encode("utf-8"))
            if used + b > 9000 and chunks:
                break
            chunks.append(piece)
            used += b
            end_line = pos + 1
        more = f" next_start_line={end_line + 1}" if end_line < total_lines else " EOF"
        header = f"[spill={fname} lines={sline}..{end_line}/{total_lines}{more}]\n"
        return header + "".join(chunks)

    def cleanup_expired(self, max_age_s: float) -> int:
        if max_age_s <= 0 or not os.path.isdir(self.dir):
            return 0
        cutoff = time.time() - max_age_s
        removed = 0
        for fn in os.listdir(self.dir):
            fp = os.path.join(self.dir, fn)
            try:
                if os.path.isfile(fp) and os.path.getmtime(fp) < cutoff:
                    os.remove(fp)
                    removed += 1
            except OSError:
                pass
        return removed


@dataclass
class PendingMcpCall:
    call_id: str
    client_name: str
    arguments: Any
    is_custom: bool
    reply_fut: asyncio.Future


@dataclass
class McpToolReply:
    content: list[dict]
    is_error: bool = False


class McpSession:
    """Per-session MCP state registered with LoopbackMcpServer."""

    def __init__(self, token: str, catalog: ToolCatalog, spill_store: SpillStore | None) -> None:
        self.token = token
        self.catalog = catalog
        self.spill_store = spill_store
        self.call_queue: asyncio.Queue[PendingMcpCall] = asyncio.Queue()
        self.active_futures: set[asyncio.Future] = set()
        self.preflight_streak = 0
        self.closed = False

    async def handle_tool_call(self, mcp_name: str, raw_args: Any) -> dict:
        if self.closed:
            await asyncio.sleep(MCP_CANCEL_SOCKET_GRACE)
            raise McpCancelledError("Session closed")
        kind, payload, extra = self.catalog.resolve_and_heal(mcp_name, raw_args, self.spill_store)
        if kind == "local":
            is_err = bool(extra)
            if is_err:
                self.preflight_streak += 1
                if self.preflight_streak > MAX_PREFLIGHT_RETRIES:
                    return {
                        "content": [{"type": "text", "text": "Too many invalid tool calls in a row; stop retrying invalid parameters and explain or inspect schemas."}],
                        "isError": True,
                    }
            else:
                self.preflight_streak = 0
            return {"content": [{"type": "text", "text": str(payload)}], "isError": is_err}

        self.preflight_streak = 0
        entry: ToolEntry = payload
        loop = asyncio.get_running_loop()
        fut: asyncio.Future = loop.create_future()
        self.active_futures.add(fut)
        cid = "call_" + secrets.token_hex(12)
        pending = PendingMcpCall(
            call_id=cid,
            client_name=entry.client_name,
            arguments=extra,
            is_custom=entry.is_custom,
            reply_fut=fut,
        )
        self.call_queue.put_nowait(pending)
        try:
            reply: McpToolReply = await fut
            return {"content": reply.content, "isError": reply.is_error}
        except (asyncio.CancelledError, McpCancelledError):
            await asyncio.sleep(MCP_CANCEL_SOCKET_GRACE)
            raise McpCancelledError("Tool call cancelled")
        finally:
            self.active_futures.discard(fut)

    def cancel_pending(self, reason: str = "Session closed") -> None:
        self.closed = True
        for fut in list(self.active_futures):
            if not fut.done():
                fut.set_exception(McpCancelledError(reason))


class LoopbackMcpServer:
    """Lightweight asyncio HTTP/1.1 Streamable HTTP MCP server bound to 127.0.0.1:0."""

    def __init__(self, version: str = "1.5.9") -> None:
        self.version = version
        self._server: asyncio.AbstractServer | None = None
        self.port: int = 0
        self.sessions: dict[str, McpSession] = {}

    @property
    def running(self) -> bool:
        return self._server is not None and self.port > 0

    async def start(self) -> int:
        if self._server is not None:
            return self.port
        self._server = await asyncio.start_server(self._handle_conn, host="127.0.0.1", port=0, limit=16 * 1024 * 1024)
        sock = self._server.sockets[0]
        self.port = int(sock.getsockname()[1])
        log.info("Loopback MCP server listening on 127.0.0.1:%d", self.port)
        return self.port

    async def stop(self) -> None:
        for s in list(self.sessions.values()):
            s.cancel_pending("Server shutting down")
        self.sessions.clear()
        if self._server is not None:
            self._server.close()
            try:
                await asyncio.wait_for(self._server.wait_closed(), 5.0)
            except asyncio.TimeoutError:
                pass
            self._server = None
            self.port = 0

    def create_session(self, catalog: ToolCatalog, spill_store: SpillStore | None) -> McpSession:
        token = secrets.token_hex(32)
        sess = McpSession(token=token, catalog=catalog, spill_store=spill_store)
        self.sessions[token] = sess
        return sess

    def drop_session(self, token: str, reason: str = "Session closed") -> None:
        sess = self.sessions.pop(token, None)
        if sess is not None:
            sess.cancel_pending(reason)

    def _find_session(self, token: str) -> McpSession | None:
        if not token or len(token) < 32 or len(token) > 128:
            return None
        matched: McpSession | None = None
        for k, v in list(self.sessions.items()):
            if hmac.compare_digest(k, token):
                matched = v
        return matched

    async def _write_http(self, writer: asyncio.StreamWriter, status: int, reason: str, body: bytes = b"", ctype: str = "application/json") -> None:
        hdrs = [
            f"HTTP/1.1 {status} {reason}",
            f"Content-Length: {len(body)}",
            "Connection: close",
        ]
        if body:
            hdrs.append(f"Content-Type: {ctype}")
        raw = ("\r\n".join(hdrs) + "\r\n\r\n").encode("ascii") + body
        writer.write(raw)
        await writer.drain()

    async def _read_http_request(self, reader: asyncio.StreamReader) -> tuple[str, str, dict[str, str], bytes]:
        head_bytes = b""
        while b"\r\n\r\n" not in head_bytes:
            chunk = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 30.0)
            head_bytes += chunk
            if len(head_bytes) > 65536:
                raise ValueError("headers too large")
            break
        header_text = head_bytes.split(b"\r\n\r\n", 1)[0].decode("latin1")
        lines = header_text.split("\r\n")
        parts = lines[0].split(" ", 2)
        if len(parts) < 2:
            raise ValueError("malformed request line")
        method, raw_path = parts[0].upper(), parts[1].split("?", 1)[0]
        headers: dict[str, str] = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        if "chunked" in headers.get("transfer-encoding", "").lower():
            buf = bytearray()
            while True:
                sz_line = await asyncio.wait_for(reader.readline(), 30.0)
                sz = int(sz_line.strip().split(b";", 1)[0], 16)
                if sz == 0:
                    await asyncio.wait_for(reader.readline(), 30.0)
                    break
                if len(buf) + sz > 16 * 1024 * 1024:
                    raise ValueError("body too large")
                buf.extend(await asyncio.wait_for(reader.readexactly(sz), 30.0))
                await asyncio.wait_for(reader.readexactly(2), 30.0)
            body = bytes(buf)
        else:
            clen = int(headers.get("content-length") or "0")
            if clen < 0 or clen > 16 * 1024 * 1024:
                raise ValueError("invalid content-length")
            body = await asyncio.wait_for(reader.readexactly(clen), 30.0) if clen else b""
        return method, raw_path, headers, body

    async def _handle_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            try:
                method, path, _headers, body = await self._read_http_request(reader)
            except Exception:  # noqa: BLE001
                await self._write_http(writer, 400, "Bad Request", b'{"error":"bad request"}')
                return

            if method != "POST":
                await self._write_http(writer, 405, "Method Not Allowed", b'{"error":"method not allowed"}')
                return

            if not path.startswith("/mcp/"):
                await self._write_http(writer, 404, "Not Found", b'{"error":"not found"}')
                return

            token = path[5:].strip("/")
            sess = self._find_session(token)
            if sess is None:
                await self._write_http(writer, 401, "Unauthorized", b'{"error":"unauthorized"}')
                return

            try:
                rpc = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                await self._write_http(writer, 400, "Bad Request", b'{"error":"invalid json"}')
                return

            if not isinstance(rpc, dict):
                await self._write_http(writer, 400, "Bad Request", b'{"error":"jsonrpc must be object"}')
                return

            # Notification (no id) -> 202 Accepted
            if "id" not in rpc:
                await self._write_http(writer, 202, "Accepted")
                return

            rid = rpc["id"]
            rpc_method = str(rpc.get("method") or "")
            params = rpc.get("params") if isinstance(rpc.get("params"), dict) else {}

            def ok(result: Any) -> bytes:
                return json.dumps({"jsonrpc": "2.0", "id": rid, "result": result}, ensure_ascii=False).encode("utf-8")

            def err(code: int, message: str) -> bytes:
                return json.dumps({"jsonrpc": "2.0", "id": rid, "error": {"code": code, "message": message}}, ensure_ascii=False).encode("utf-8")

            if rpc_method == "initialize":
                payload = ok({
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "acp-ant", "version": self.version},
                    "instructions": (
                        f"Caller workspace tools are bridged on MCP server '{MCP_SERVER_NAME}'. "
                        "Use those tools directly when client actions are needed; do not claim missing tools."
                    ),
                })
                await self._write_http(writer, 200, "OK", payload)
            elif rpc_method == "ping":
                await self._write_http(writer, 200, "OK", ok({}))
            elif rpc_method == "tools/list":
                await self._write_http(writer, 200, "OK", ok({"tools": sess.catalog.mcp_tools()}))
            elif rpc_method == "tools/call":
                tname = params.get("name")
                if not isinstance(tname, str) or not tname:
                    await self._write_http(writer, 200, "OK", err(-32602, "Invalid params: missing tool name"))
                    return
                try:
                    res = await sess.handle_tool_call(tname, params.get("arguments") or {})
                    await self._write_http(writer, 200, "OK", ok(res))
                except McpCancelledError as ce:
                    await self._write_http(writer, 200, "OK", err(-32000, str(ce)))
            else:
                await self._write_http(writer, 200, "OK", err(-32601, "Method not found"))
        except Exception:  # noqa: BLE001
            log.debug("loopback mcp connection error", exc_info=True)
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass


def is_allowed_mcp_permission(params: dict) -> bool:
    """Strictly approve ONLY our `lg` MCP server tool calls; deny all built-in fs/shell/other tools."""
    if not isinstance(params, dict):
        return False
    tc = params.get("toolCall") if isinstance(params.get("toolCall"), dict) else {}
    name = str(tc.get("name") or tc.get("title") or "").strip()
    if name.startswith(f"mcp_{MCP_SERVER_NAME}_"):
        return True
    if name == "call_mcp_tool":
        for key in ("rawInput", "args", "arguments", "input"):
            raw = tc.get(key)
            if isinstance(raw, dict):
                for sk in ("ServerName", "server_name", "serverName"):
                    if str(raw.get(sk) or "").strip() == MCP_SERVER_NAME:
                        return True
    return False


def pick_allow_option(options: Any) -> str:
    if isinstance(options, list):
        for o in options:
            if isinstance(o, dict) and str(o.get("kind") or "") == "allow_once" and o.get("optionId"):
                return str(o["optionId"])
        for o in options:
            if isinstance(o, dict) and "allow" in str(o.get("kind") or "").lower() and o.get("optionId"):
                return str(o["optionId"])
        for o in options:
            if isinstance(o, dict) and o.get("optionId"):
                return str(o["optionId"])
    return "allow_once"


def conversation_hash(model: str, system: str, msgs: list[dict]) -> str:
    """Deterministic SHA-256 of normalized conversation prefix for stateless MCP turn continuation."""
    norm_msgs = []
    for m in msgs:
        norm_parts = []
        for p in m.get("parts") or []:
            t = p.get("type")
            if t == "text":
                norm_parts.append({"t": "text", "v": p.get("text") or ""})
            elif t == "tool_call":
                norm_parts.append({"t": "tc", "id": strip_call_prefix(p.get("id") or ""), "n": p.get("name") or ""})
            elif t == "tool_result":
                norm_parts.append({"t": "tr", "id": strip_call_prefix(p.get("id") or ""), "v": p.get("text") or "", "e": bool(p.get("is_error"))})
            elif t == "image":
                d = p.get("data") or ""
                norm_parts.append({"t": "img", "h": hashlib.sha256(d.encode("utf-8", "replace")[:2048]).hexdigest()})
        norm_msgs.append({"r": m.get("role"), "p": norm_parts})
    blob = json.dumps({"m": model, "s": system, "msgs": norm_msgs}, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def extract_trailing_tool_results(msgs: list[dict], require_assistant: bool = True) -> tuple[list[dict], dict[str, dict]] | None:
    """If `msgs` ends purely with tool result messages, return (prefix_msgs, {stripped_cid: result_dict})."""
    if not msgs or msgs[-1].get("role") != "tool":
        return None
    k = len(msgs)
    while k > 0 and msgs[k - 1].get("role") == "tool":
        k -= 1
    if require_assistant and (k == 0 or msgs[k - 1].get("role") != "assistant"):
        return None
    results: dict[str, dict] = {}
    for m in msgs[k:]:
        tr_parts = [p for p in m.get("parts") or [] if p.get("type") == "tool_result"]
        img_parts = [p for p in m.get("parts") or [] if p.get("type") == "image"]
        for idx, tr in enumerate(tr_parts):
            raw_id = str(tr.get("id") or "")
            key = strip_call_prefix(raw_id)
            if not key:
                continue
            results[key] = {
                "text": str(tr.get("text") or ""),
                "is_error": bool(tr.get("is_error")),
                "images": img_parts if idx == 0 else [],
            }
    return (msgs[:k], results) if results else None


@dataclass
class SuspendedTurn:
    response_id: str
    conv_hash: str
    account_name: str
    acp: Any
    session_id: str
    mcp_session: McpSession
    prompt_task: asyncio.Task
    turn: Any
    pending_calls: dict[str, PendingMcpCall]   # stripped_call_id -> PendingMcpCall
    model: str
    effort: str | None
    created_at: float = field(default_factory=time.time)
    last_active_at: float = field(default_factory=time.time)


class McpSessionRegistry:
    """Stores suspended MCP turns awaiting client tool_result continuation."""

    def __init__(self, mcp_server: LoopbackMcpServer, max_suspended: int = MCP_MAX_SUSPENDED, ttl: int = MCP_SUSPEND_TTL) -> None:
        self.mcp_server = mcp_server
        self.max_suspended = max_suspended
        self.ttl = ttl
        self._by_resp: OrderedDict[str, SuspendedTurn] = OrderedDict()
        self._by_hash: dict[str, str] = {}
        self._unwinding: set[asyncio.Task] = set()

    def register(self, st: SuspendedTurn) -> None:
        st.last_active_at = time.time()
        self._by_resp[st.response_id] = st
        self._by_resp.move_to_end(st.response_id)
        if st.conv_hash:
            self._by_hash[st.conv_hash] = st.response_id
        while len(self._by_resp) > self.max_suspended:
            _rid, evicted = self._by_resp.popitem(last=False)
            self._drop_hash(evicted)
            self.schedule_unwind(evicted, "evicted by LRU")

    def _drop_hash(self, st: SuspendedTurn) -> None:
        if st.conv_hash and self._by_hash.get(st.conv_hash) == st.response_id:
            self._by_hash.pop(st.conv_hash, None)

    def has_active_for_process(self, acp: Any) -> bool:
        return any(st.acp is acp for st in self._by_resp.values())

    def pop_matching(self, previous_response_id: str | None, prefix_hash: str, incoming_results: dict[str, dict]) -> SuspendedTurn | None:
        rid = str(previous_response_id or "").strip()
        st: SuspendedTurn | None = None
        if rid:
            st = self._by_resp.pop(rid, None)
            if st is not None:
                self._drop_hash(st)
        elif prefix_hash:
            mapped_rid = self._by_hash.pop(prefix_hash, None)
            if mapped_rid:
                st = self._by_resp.pop(mapped_rid, None)
        if st is None:
            return None
        if not st.acp.alive or st.prompt_task.done() or (time.time() - st.last_active_at) > self.ttl:
            self.schedule_unwind(st, "expired or dead")
            return None
        needed = set(st.pending_calls.keys())
        if not needed.issubset(set(incoming_results.keys())):
            self.schedule_unwind(st, "client tool_result mismatch")
            return None
        return st

    def schedule_unwind(self, st: SuspendedTurn, reason: str = "unwind") -> None:
        t = asyncio.create_task(self.unwind(st, reason))
        self._unwinding.add(t)
        t.add_done_callback(self._unwinding.discard)

    async def unwind(self, st: SuspendedTurn, reason: str = "unwind") -> None:
        log.debug("unwinding suspended MCP session %s (%s)", st.session_id, reason)
        st.mcp_session.cancel_pending(reason)
        self.mcp_server.drop_session(st.mcp_session.token, reason)
        if hasattr(st.acp, "mcp_sessions"):
            st.acp.mcp_sessions.pop(st.session_id, None)
        if hasattr(st.acp, "turns"):
            st.acp.turns.pop(st.session_id, None)
        try:
            if st.acp.alive:
                await st.acp.notify("session/cancel", {"sessionId": st.session_id})
        except Exception:  # noqa: BLE001
            pass
        if not st.prompt_task.done():
            st.prompt_task.cancel()
            try:
                await asyncio.wait_for(st.prompt_task, 2.0)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):  # noqa: BLE001
                pass
        try:
            if st.acp.alive:
                await st.acp.request("session/close", {"sessionId": st.session_id}, 15)
        except Exception:  # noqa: BLE001
            pass

    async def reap_expired(self) -> int:
        now = time.time()
        expired = [st for st in list(self._by_resp.values()) if (now - st.last_active_at) > self.ttl or not st.acp.alive]
        for st in expired:
            self._by_resp.pop(st.response_id, None)
            self._drop_hash(st)
            await self.unwind(st, "ttl expired")
        return len(expired)

    async def unwind_all(self) -> None:
        items = list(self._by_resp.values())
        self._by_resp.clear()
        self._by_hash.clear()
        if items:
            await asyncio.gather(*(self.unwind(st, "shutdown") for st in items), return_exceptions=True)


class AffinityCache:
    """Short-lived LRU mapping conversation prefix hashes to the last successful account."""

    def __init__(self, max_entries: int = 512, ttl_s: float = 1800.0) -> None:
        self.max_entries = max_entries
        self.ttl_s = ttl_s
        self._data: OrderedDict[str, tuple[str, float]] = OrderedDict()

    def get(self, key: str) -> str:
        if not key:
            return ""
        item = self._data.get(key)
        if item is None:
            return ""
        acc_name, ts = item
        if time.time() - ts > self.ttl_s:
            self._data.pop(key, None)
            return ""
        self._data.move_to_end(key)
        return acc_name

    def put(self, key: str, account_name: str) -> None:
        if not key or not account_name:
            return
        self._data[key] = (account_name, time.time())
        self._data.move_to_end(key)
        while len(self._data) > self.max_entries:
            self._data.popitem(last=False)
