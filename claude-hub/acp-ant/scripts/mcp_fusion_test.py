# -*- coding: utf-8 -*-
"""Offline integration test for Liftgate-fused MCP bridge, tool virtualization, spill store,
preflight healing, thought streaming, pre-first-byte error failover, and XML fallback hardening.

    python3 scripts/mcp_fusion_test.py
"""
from __future__ import annotations

import asyncio
import atexit
import json
import os
import shutil
import sys
import tempfile
import time

os.environ["AGY_ROOT"] = tempfile.mkdtemp(prefix="acp-ant-mcp-test-")
atexit.register(shutil.rmtree, os.environ["AGY_ROOT"], True)
os.environ["AGY_GATEWAY_KEY"] = "test-key"
os.environ["AGY_REQUIRE_PROXY"] = "0"
os.environ["AGY_HEARTBEAT"] = "0"
os.environ["AGY_MCP_TOOLS"] = "1"

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(HERE)]

import httpx  # noqa: E402
import acp_mcp  # noqa: E402
import acp_ant as gw  # noqa: E402

results: list[bool] = []


def check(name: str, got, want) -> None:
    ok = got == want
    results.append(ok)
    print("%s  %s%s" % ("PASS" if ok else "FAIL", name, "" if ok else "  -> got %r, want %r" % (got, want)))


def check_true(name: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    print("%s  %s%s" % ("PASS" if cond else "FAIL", name, "" if cond else (f"  -> {detail}" if detail else "")))


async def mcp_http_post(port: int, token: str, payload: dict) -> tuple[int, dict | None]:
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.post(f"http://127.0.0.1:{port}/mcp/{token}", json=payload)
        if r.status_code == 202:
            return 202, None
        try:
            return r.status_code, r.json()
        except Exception:  # noqa: BLE001
            return r.status_code, {"raw": r.text}


class FakeMcpAcp:
    """Simulates `agy acp` speaking JSON-RPC to LoopbackMcpServer over real HTTP."""

    def __init__(self, acc, scenario_fn):
        self.acc = acc
        self.cwd = acc.home
        self.alive = True
        self.sessions = 0
        self.turns = {}
        self.mcp_sessions = {}
        self.cancelled = []
        self.closed = []
        self.scenario_fn = scenario_fn
        self._sid_counter = 0

    async def ensure(self) -> None:
        self.alive = True

    async def notify(self, method: str, params: dict) -> None:
        if method == "session/cancel":
            self.cancelled.append(params.get("sessionId"))

    async def request(self, method: str, params: dict, timeout: float) -> dict:
        if method == "session/new":
            self._sid_counter += 1
            sid = f"sid-mcp-{self._sid_counter}"
            self._last_mcp_url = ((params.get("mcpServers") or [{}])[0]).get("url", "")
            return {
                "sessionId": sid,
                "configOptions": [
                    {"id": "model", "currentValue": "gemini-4-neon", "options": [{"value": "gemini-4-neon"}]},
                    {"id": "thought_level", "currentValue": "high", "options": [{"value": "low"}, {"value": "medium"}, {"value": "high"}]},
                ],
            }
        if method == "session/set_config_option":
            return {"configOptions": [{"id": "thought_level", "currentValue": "high", "options": [{"value": "high"}]}]}
        if method == "session/close":
            self.closed.append(params.get("sessionId"))
            return {}
        if method == "session/prompt":
            sid = params["sessionId"]
            turn = self.turns[sid]
            return await self.scenario_fn(self, sid, turn, self._last_mcp_url)
        return {}


async def test_unit_components():
    # 1. Selective permission checks
    check("perm: allows mcp_lg_*", acp_mcp.is_allowed_mcp_permission({"toolCall": {"name": "mcp_lg_read_file"}}), True)
    check("perm: allows call_mcp_tool ServerName=lg",
          acp_mcp.is_allowed_mcp_permission({"toolCall": {"name": "call_mcp_tool", "rawInput": {"ServerName": "lg", "ToolName": "bash"}}}), True)
    check("perm: denies built-in read_file", acp_mcp.is_allowed_mcp_permission({"toolCall": {"name": "read_file"}}), False)
    check("perm: denies call_mcp_tool other server",
          acp_mcp.is_allowed_mcp_permission({"toolCall": {"name": "call_mcp_tool", "rawInput": {"ServerName": "other", "ToolName": "x"}}}), False)

    # 2. ToolCatalog virtualization + 0-RTT preflight healing
    many_tools = [
        {"name": f"custom_tool_{i}", "description": "D" * 1100, "parameters": {"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]}}
        for i in range(42)
    ]
    many_tools[0]["name"] = "read"
    cat = acp_mcp.ToolCatalog(many_tools)
    listed = cat.mcp_tools()
    wire = sum(len(json.dumps(x, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) for x in listed)
    check_true("virtualization keeps tools <= 40", len(listed) <= 40, f"len={len(listed)}")
    check_true("virtualization keeps wire <= 34 KiB", wire <= 34816, f"wire={wire}")
    names = {x["name"] for x in listed}
    check_true("virtualization includes search/call/spill", {"search_client_tools", "call_client_tool", "read_context_spill"}.issubset(names))
    check_true("virtualization prioritizes core tool read", "read" in names)

    kind, payload, err = cat.resolve_and_heal("search_client_tools", {"query": "custom_tool_39"}, None)
    check("search_client_tools local 0-RTT", (kind, err, "custom_tool_39" in payload), ("local", False, True))

    # Preflight healing: missing required field -> local error with schema
    small_cat = acp_mcp.ToolCatalog([
        {"name": "edit_items", "description": "edit", "parameters": {
            "type": "object",
            "properties": {
                "items": {"type": "array", "items": {"type": "string"}},
                "meta": {"type": "object"},
                "label": {"type": "string"},
                "path": {"type": "string"},
            },
            "required": ["path", "items"],
        }},
        {"name": "apply_patch", "description": "patch", "parameters": {}, "custom": True},
    ])
    k1, p1, e1 = small_cat.resolve_and_heal("mcp_lg_edit_items", {"items": "[\"a\",\"b\"]", "label": "{\"not_parsed\":1}", "toolSummary": "dropme"}, None)
    check("preflight missing required field returns local schema error", (k1, e1, "'path'" in p1 and "Exact inputSchema" in p1), ("local", True, True))

    k2, entry2, healed2 = small_cat.resolve_and_heal("edit_items", {
        "path": "/tmp/x",
        "items": '["a", "b"]',
        "meta": '{"k": 1}',
        "label": '{"keep": "as_string"}',
        "toolSummary": "should_be_stripped",
    }, None)
    check("preflight coerces array/object & keeps string field & drops toolSummary",
          (k2, entry2.client_name, healed2),
          ("client", "edit_items", {"path": "/tmp/x", "items": ["a", "b"], "meta": {"k": 1}, "label": '{"keep": "as_string"}'}))

    k3, entry3, healed3 = small_cat.resolve_and_heal("apply_patch", {"patch": "*** Begin Patch\n*** End Patch"}, None)
    check("custom freeform tool unwrapped cleanly", (k3, entry3.is_custom, healed3), ("client", True, "*** Begin Patch\n*** End Patch"))

    # 3. SpillStore
    spill = acp_mcp.SpillStore(os.environ["AGY_ROOT"])
    big_txt = "\n".join(f"line-{i}: " + ("x" * 100) for i in range(150))
    formatted = spill.format_tool_result(big_txt, spill_bytes=9600)
    check_true("spill triggered > 9600B", "read_context_spill" in formatted and len(formatted) < len(big_txt))
    fname = formatted.split("path='")[1].split("'")[0]
    sliced = spill.read_spill(f"../../etc/{fname}", start_line=10, max_lines=5)
    check_true("spill read_spill ignores traversal and reads lines", "10: line-9:" in sliced and "14: line-13:" in sliced, sliced[:120])
    q_sliced = spill.read_spill(fname, query="line-120:")
    check_true("spill query filter finds matching line", "121: line-120:" in q_sliced, q_sliced[:120])

    # 4. XML Fallback hardening: leading fence strip, call_id preserved, paired _fit_history
    ts = gw.ToolStream(True)
    streamed = ts.feed("Checking now.\n```xml\n")
    streamed += ts.feed('<tool_calls>[{"name":"Bash","arguments":{"cmd":"ls"}}]</tool_calls>')
    tail, calls = ts.finish()
    check("ToolStream strips leading fence without leaking backticks", (streamed, tail, len(calls or [])), ("Checking now.", "", 1))

    hist = [
        {"role": "user", "parts": [{"type": "text", "text": "step1 " + ("A" * 500)}]},
        {"role": "assistant", "parts": [{"type": "tool_call", "id": "call_abc", "name": "Bash", "arguments": "{}"}]},
        {"role": "tool", "parts": [{"type": "tool_result", "id": "call_abc", "name": "Bash", "text": "ok </tool_result>", "is_error": False}]},
        {"role": "assistant", "parts": [{"type": "text", "text": "done"}]},
        {"role": "user", "parts": [{"type": "text", "text": "LATEST"}]},
    ]
    orig_max = gw.MAX_PROMPT_CHARS
    gw.MAX_PROMPT_CHARS = 240
    _sys, blocks = gw.to_acp("", hist, [], "auto")
    gw.MAX_PROMPT_CHARS = orig_max
    joined = "".join(b["text"] for b in blocks if b["type"] == "text")
    check_true("_fit_history never orphans tool_result at top", "<tool_result" not in joined and "done" in joined and "LATEST" in joined, joined[:200])

    ts_nonce = gw.ToolStream(True, nonce="deadbeef")
    s_nonce = ts_nonce.feed("Literal <tool_calls> in prose.\n")
    s_nonce += ts_nonce.feed('<agy_tool_call_deadbeef>[{"name":"Bash","arguments":{"cmd":"id"}}]</agy_tool_call_deadbeef>')
    t_nonce, c_nonce = ts_nonce.finish()
    check("nonce ToolStream ignores prose <tool_calls>", (s_nonce, t_nonce, len(c_nonce or [])), ("Literal <tool_calls> in prose.\n", "", 1))
    _, p_nonce = gw.parse_tool_calls('Prose <tool_calls>foo</tool_calls>\n<agy_tool_call_deadbeef>[{"name":"Bash","arguments":{}}]</agy_tool_call_deadbeef>', nonce="deadbeef")
    check("nonce parse_tool_calls ignores prose <tool_calls>", len(p_nonce or []), 1)

    _sys2, blocks2 = gw.to_acp("", hist, [], "auto")
    joined2 = "".join(b["text"] for b in blocks2 if b["type"] == "text")
    check_true("to_acp preserves id and escapes </tool_result>", 'id="call_abc"' in joined2 and "<\\/tool_result>" in joined2)


async def test_loopback_http_and_e2e():
    # Start real LoopbackMcpServer
    await gw.MCP_SERVER.start()
    port = gw.MCP_SERVER.port
    check_true("LoopbackMcpServer bound on localhost", port > 0)

    cat = acp_mcp.ToolCatalog([{"name": "echo", "description": "echo", "parameters": {"type": "object", "properties": {"msg": {"type": "string"}}, "required": ["msg"]}}])
    sess = gw.MCP_SERVER.create_session(cat, gw.SPILL_STORE)

    st_unauth, _ = await mcp_http_post(port, "0" * 64, {"jsonrpc": "2.0", "id": 1, "method": "ping"})
    check("MCP rejects wrong token with 401", st_unauth, 401)
    st_disc, res_disc = await mcp_http_post(port, sess.token, {"jsonrpc": "2.0", "id": 1, "method": "server/discover"})
    check("MCP server/discover returns -32601", (st_disc, (res_disc or {}).get("error", {}).get("code")), (200, -32601))
    st_init, res_init = await mcp_http_post(port, sess.token, {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {}})
    check("MCP initialize succeeds", (st_init, (res_init or {}).get("result", {}).get("protocolVersion")), (200, "2025-11-25"))
    st_notif, _ = await mcp_http_post(port, sess.token, {"jsonrpc": "2.0", "method": "notifications/initialized"})
    check("MCP notification returns 202", st_notif, 202)
    st_list, res_list = await mcp_http_post(port, sess.token, {"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
    check("MCP tools/list returns echo + read_context_spill", (st_list, [t["name"] for t in (res_list or {}).get("result", {}).get("tools", [])]),
          (200, ["echo", "read_context_spill"]))
    gw.MCP_SERVER.drop_session(sess.token)

    # Set up fake account in POOL
    gw.POOL.scan = lambda: None
    acc_dir = os.path.join(os.environ["AGY_ROOT"], "acc1")
    os.makedirs(acc_dir, exist_ok=True)
    acc = gw.Account(name="acc1", home=acc_dir, models=["gemini-4-neon"])

    async def scenario_suspend_resume(acp, sid, turn, mcp_url):
        # Emit thought chunk first
        turn.on_update({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "Thinking deeply..."}})
        await asyncio.sleep(0.01)
        # Invoke MCP tool over real HTTP -> suspends inside `mcp_http_post` until client resumes!
        token = mcp_url.split("/mcp/")[-1]
        st_call, res_call = await mcp_http_post(port, token, {
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {"name": "mcp_lg_get_weather", "arguments": {"city": "Tokyo"}},
        })
        assert st_call == 200
        tool_out = res_call["result"]["content"][0]["text"]
        turn.on_update({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"Weather reply: {tool_out}"}})
        return {"stopReason": "end_turn", "usage": {"inputTokens": 42, "outputTokens": 11, "thoughtTokens": 5, "cachedReadTokens": 0}}

    acc.acp = FakeMcpAcp(acc, scenario_suspend_resume)
    gw.POOL.accounts = {"acc1": acc}

    headers = {"Authorization": "Bearer test-key"}
    tools_payload = [{"type": "function", "name": "get_weather", "description": "get weather",
                      "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}]

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gw.app), base_url="http://test") as client:
        # 1. Pre-first-byte error check (unknown previous_response_id -> HTTP 400 unsupported_parameter)
        r_prev = await client.post("/v1/responses", headers=headers, json={
            "model": "gemini-4-neon", "input": "hi", "previous_response_id": "resp_missing", "stream": True,
        })
        check("unknown previous_response_id returns HTTP 400 unsupported_parameter",
              (r_prev.status_code, r_prev.json().get("error", {}).get("code")), (400, "unsupported_parameter"))

        # 2. Pre-first-byte failover check (no usable accounts -> real HTTP 503, not 200 SSE!)
        acc.enabled = False
        r_503 = await client.post("/v1/responses", headers=headers, json={"model": "gemini-4-neon", "input": "hi", "stream": True})
        check("stream error before first byte returns HTTP 503 JSON", r_503.status_code, 503)
        acc.enabled = True

        # 3. Turn 1: /v1/responses streaming -> thought + suspended MCP function_call
        r1 = await client.post("/v1/responses", headers=headers, json={
            "model": "gemini-4-neon",
            "input": "What is the weather in Tokyo?",
            "tools": tools_payload,
            "include": ["reasoning.encrypted_content"],
            "stream": True,
        })
        check("Turn 1 /v1/responses returns 200 SSE", r1.status_code, 200)
        body1 = r1.text
        check_true("Turn 1 streams reasoning summary delta + encrypted_content",
                   "response.reasoning_summary_text.delta" in body1 and "Thinking deeply..." in body1 and "agy_reasoning_v1" in body1)
        check_true("Turn 1 streams function_call delta",
                   "response.function_call_arguments.delta" in body1 and '\\"Tokyo\\"' in body1)
        check("acc.inflight released while suspended", acc.inflight, 0)

        # Extract response_id and call_id from response.completed
        comp1 = None
        for line in body1.splitlines():
            if line.startswith("data: ") and '"response.completed"' in line:
                comp1 = json.loads(line[6:])["response"]
        check_true("Turn 1 response.completed has reasoning + function_call", comp1 is not None and len(comp1["output"]) == 2)
        resp_id = comp1["id"]
        fc_item = [it for it in comp1["output"] if it["type"] == "function_call"][0]
        call_id = fc_item["call_id"]

        # 4. Turn 2: Resume suspended MCP turn via previous_response_id!
        r2 = await client.post("/v1/responses", headers=headers, json={
            "model": "gemini-4-neon",
            "previous_response_id": resp_id,
            "input": [{"type": "function_call_output", "call_id": call_id, "output": "Sunny 22C"}],
            "tools": tools_payload,
            "stream": True,
        })
        check("Turn 2 /v1/responses resume returns 200 SSE", r2.status_code, 200)
        body2 = r2.text
        check_true("Turn 2 resumed same session & got real tool result + real usage",
                   "Weather reply: Sunny 22C" in body2 and '"input_tokens": 42' in body2)
        check("Turn 2 reused single ACP session (only 1 session/new)", acc.acp._sid_counter, 1)
        check("acc.inflight is 0 after Turn 2", acc.inflight, 0)

        # 5. Hash-based resume on /v1/messages (without previous_response_id) + thinking_delta
        acc.acp = FakeMcpAcp(acc, scenario_suspend_resume)
        m1 = await client.post("/v1/messages", headers=headers, json={
            "model": "gemini-4-neon",
            "messages": [{"role": "user", "content": "Weather?"}],
            "tools": [{"name": "get_weather", "description": "get weather",
                       "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}],
            "stream": True,
        })
        check("Turn 1 /v1/messages returns 200 SSE", m1.status_code, 200)
        check_true("Turn 1 /v1/messages streams thinking_delta + signature_delta + tool_use",
                   "thinking_delta" in m1.text and "agy-acp-thought-v1" in m1.text and "toolu_" in m1.text)
        # Extract toolu_ id
        toolu_id = ""
        for line in m1.text.splitlines():
            if line.startswith("data: ") and '"content_block_start"' in line and '"tool_use"' in line:
                toolu_id = json.loads(line[6:])["content_block"]["id"]
        m2 = await client.post("/v1/messages", headers=headers, json={
            "model": "gemini-4-neon",
            "messages": [
                {"role": "user", "content": "Weather?"},
                {"role": "assistant", "content": [{"type": "tool_use", "id": toolu_id, "name": "get_weather", "input": {"city": "Tokyo"}}]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": toolu_id, "content": "Rainy 15C"}]},
            ],
            "tools": [{"name": "get_weather", "description": "get weather",
                       "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}],
            "stream": False,
        })
        check("Turn 2 /v1/messages hash-resume returns 200", m2.status_code, 200)
        m2_json = m2.json()
        check_true("Turn 2 /v1/messages resumed same session", "Rainy 15C" in json.dumps(m2_json) and acc.acp._sid_counter == 1)

        # 6. /v1/chat/completions reasoning_content + non-streaming MCP call
        acc.acp = FakeMcpAcp(acc, scenario_suspend_resume)
        c1 = await client.post("/v1/chat/completions", headers=headers, json={
            "model": "gemini-4-neon",
            "messages": [{"role": "user", "content": "Weather?"}],
            "tools": [{"type": "function", "function": {"name": "get_weather", "description": "get",
                                                        "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}}],
            "stream": False,
        })
        check("Turn 1 /v1/chat/completions returns 200", c1.status_code, 200)
        c1_msg = c1.json()["choices"][0]["message"]
        check("Turn 1 /v1/chat/completions has reasoning_content + tool_calls",
              (c1_msg.get("reasoning_content"), c1_msg["tool_calls"][0]["function"]["name"]),
              ("Thinking deeply...", "get_weather"))

        # Clean up suspended turn
        await gw.MCP_REGISTRY.unwind_all()

    await gw.MCP_SERVER.stop()


async def main():
    await test_unit_components()
    await test_loopback_http_and_e2e()


asyncio.run(main())
print("\n%d/%d passed" % (sum(results), len(results)))
sys.exit(0 if all(results) else 1)
