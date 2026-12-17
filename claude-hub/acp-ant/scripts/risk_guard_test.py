# -*- coding: utf-8 -*-
"""Offline test suite for anti-risk and account-stability hardening in acp_ant.py & acp_panel.py.

    python3 scripts/risk_guard_test.py

Zero network, zero real agy binary required (Linux / container environment).
"""
from __future__ import annotations

import asyncio
import atexit
from datetime import datetime, timedelta, timezone
import json
import os
import shutil
import sys
import tempfile
import time

os.environ["AGY_ROOT"] = tempfile.mkdtemp(prefix="acp-ant-risk-test-")
os.environ["AGY_ACCOUNTS"] = os.path.join(os.environ["AGY_ROOT"], "accounts")
os.makedirs(os.environ["AGY_ACCOUNTS"], exist_ok=True)
atexit.register(shutil.rmtree, os.environ["AGY_ROOT"], True)

os.environ["AGY_GATEWAY_KEY"] = "test-risk-key"
os.environ["AGY_REQUIRE_PROXY"] = "1"
os.environ["AGY_STRICT_UNIQUE_EXIT_IP"] = "1"
os.environ["AGY_BLOCK_CLAUDE_CODE"] = "1"
os.environ["AGY_QUARANTINE_ON_VERIFY"] = "1"
os.environ["AGY_QUOTA_MIN_REMAINING"] = "0.05"
os.environ["AGY_MIN_INTERVAL_S"] = "0.15"
os.environ["AGY_PREWARM_STAGGER_S"] = "0.02"
os.environ["AGY_PREWARM_CONCURRENCY"] = "2"

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(HERE)]

from fastapi import HTTPException  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
import acp_ant as gw  # noqa: E402
import acp_panel as panel  # noqa: E402

results: list[bool] = []


def check(name: str, got, want) -> None:
    ok = got == want
    results.append(ok)
    print("%s  %s%s" % ("PASS" if ok else "FAIL", name, "" if ok else "  -> got %r, want %r" % (got, want)))


def check_true(name: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    print("%s  %s%s" % ("PASS" if cond else "FAIL", name, "" if cond else ("  -> " + detail if detail else "")))


# ------------------------------------------------------------------ 1. SOCKS5 DNS normalization & read_proxy compat
check(
    "normalize_proxy_url upgrades socks5:// to socks5h://",
    gw.normalize_proxy_url("socks5://u:p@1.2.3.4:1080"),
    "socks5h://u:p@1.2.3.4:1080",
)
check(
    "normalize_proxy_url leaves http:// untouched",
    gw.normalize_proxy_url("http://1.2.3.4:8080"),
    "http://1.2.3.4:8080",
)

h_socks = os.path.join(gw.ACCOUNTS_DIR, "socks_compat")
os.makedirs(h_socks, exist_ok=True)
with open(os.path.join(h_socks, "proxy.env"), "w") as f:
    f.write("HTTPS_PROXY='socks5://u:p@1.2.3.4:1080'\nHTTP_PROXY='socks5://u:p@1.2.3.4:1080'\n")

raw_px = gw.read_proxy(h_socks)
check("read_proxy() keeps raw socks5:// for same_exit/studio compat", raw_px.get("HTTPS_PROXY"), "socks5://u:p@1.2.3.4:1080")
rt_px = gw.require_proxy_env(h_socks, "socks_compat")
check("require_proxy_env() upgrades HTTPS_PROXY to socks5h://", rt_px.get("HTTPS_PROXY"), "socks5h://u:p@1.2.3.4:1080")
check("require_proxy_env() sets ALL_PROXY to socks5h://", rt_px.get("ALL_PROXY"), "socks5h://u:p@1.2.3.4:1080")
check("require_proxy_env() sets lowercase all_proxy", rt_px.get("all_proxy"), "socks5h://u:p@1.2.3.4:1080")
shutil.rmtree(h_socks, ignore_errors=True)


# ------------------------------------------------------------------ 2. Fail-closed direct-IP leak guard (REQUIRE_PROXY=1)
async def _test_fail_closed_direct_ip() -> None:
    h_missing = os.path.join(gw.ACCOUNTS_DIR, "no_proxy_dir")
    h_corrupt = os.path.join(gw.ACCOUNTS_DIR, "corrupt_proxy_dir")
    os.makedirs(os.path.join(h_missing, ".gemini"), exist_ok=True)
    os.makedirs(os.path.join(h_corrupt, ".gemini"), exist_ok=True)
    with open(os.path.join(h_corrupt, "proxy.env"), "w") as f:
        f.write("HTTPS_PROXY=''\nHTTP_PROXY=''\n")

    for label, home in (("missing proxy.env", h_missing), ("corrupt empty proxy.env", h_corrupt)):
        raised_kind = ""
        try:
            gw.require_proxy_env(home, label)
        except gw.AcpError as e:
            raised_kind = e.kind
        check(f"require_proxy_env({label}) fails closed with CONFIG", raised_kind, "CONFIG")

        panel_err = ""
        try:
            panel.account_env(home)
        except gw.AcpError as e:
            panel_err = e.kind
        check(f"panel.account_env({label}) fails closed with CONFIG", panel_err, "CONFIG")

    orig_exec = asyncio.create_subprocess_exec
    spawn_calls = 0

    async def _forbid_exec(*args, **kwargs):
        nonlocal spawn_calls
        spawn_calls += 1
        raise AssertionError("subprocess must never spawn without valid proxy!")

    asyncio.create_subprocess_exec = _forbid_exec
    try:
        acc_missing = gw.Account(name="no_proxy_dir", home=h_missing)
        q_res = await gw.read_quota(acc_missing, force=True)
        check_true("read_quota without proxy.env returns error dict", isinstance(q_res, dict) and "proxy.env" in q_res.get("error", ""), str(q_res))

        acc_missing.acp = gw.AcpProcess(acc_missing)
        acp_kind = ""
        try:
            await acc_missing.acp._start()
        except gw.AcpError as e:
            acp_kind = e.kind
        check("AcpProcess._start without proxy.env fails closed with CONFIG", acp_kind, "CONFIG")

        chk = await panel.check_account(acc_missing)
        check("panel.check_account without proxy.env returns ok=False", chk.get("ok"), False)
        check("no subprocess spawned during direct-IP guard tests", spawn_calls, 0)
    finally:
        asyncio.create_subprocess_exec = orig_exec

    class _DummyReq:
        def __init__(self, data=None):
            self.data = data or {}

    async def _dummy_body(req):
        return req.data

    orig_req, orig_body = panel.require, panel.body_of
    panel.require = lambda request, write=False: None
    panel.body_of = _dummy_body
    try:
        for fn, args in (
            (panel.api_login_start, ("corrupt_proxy_dir", _DummyReq())),
            (panel.api_login_token, ("corrupt_proxy_dir", _DummyReq({"refresh_token": "1//" + "A" * 40}))),
        ):
            status_got = 0
            try:
                await fn(*args)
            except HTTPException as e:
                status_got = e.status_code
            check(f"{fn.__name__} rejects corrupt empty proxy.env with 400", status_got, 400)
    finally:
        panel.require, panel.body_of = orig_req, orig_body

    shutil.rmtree(h_missing, ignore_errors=True)
    shutil.rmtree(h_corrupt, ignore_errors=True)


asyncio.run(_test_fail_closed_direct_ip())


# ------------------------------------------------------------------ 3. Hard 1:1 Exclusive Exit IP (STRICT_UNIQUE_EXIT_IP=1)
async def _test_unique_exit_ip() -> None:
    class _Req:
        def __init__(self, data):
            self.data = data

    async def _body(req):
        return req.data

    ip_map = {
        "socks5://u1:p1@1.1.1.1:1080": ("203.0.113.10", "US"),
        "socks5://u2:p2@2.2.2.2:1080": ("203.0.113.10", "US"),  # different host, SAME egress IP
        "socks5h://u1:p1@1.1.1.1:1080": ("203.0.113.99", "US"), # SAME proxy user@host via socks5h
        "socks5://u4:p4@4.4.4.4:1080": ("203.0.113.20", "US"),  # distinct IP & proxy
    }

    async def _fake_proxy_test(proxy: str):
        return ip_map[proxy]

    orig_req, orig_body, orig_pt = panel.require, panel.body_of, panel.proxy_test
    panel.require = lambda request, write=False: None
    panel.body_of = _body
    panel.proxy_test = _fake_proxy_test
    try:
        r1 = await panel.api_create(_Req({"name": "acc1", "proxy": "socks5://u1:p1@1.1.1.1:1080"}))
        check("api_create acc1 unique proxy succeeds", r1.get("ok"), True)

        dup_ip_code = 0
        try:
            await panel.api_create(_Req({"name": "acc2", "proxy": "socks5://u2:p2@2.2.2.2:1080"}))
        except HTTPException as e:
            dup_ip_code = e.status_code
        check("api_create acc2 duplicate egress IP rejected with 400", dup_ip_code, 400)
        check("rejected acc2 directory not created on disk", os.path.exists(os.path.join(gw.ACCOUNTS_DIR, "acc2")), False)

        dup_px_code = 0
        try:
            await panel.api_create(_Req({"name": "acc3", "proxy": "socks5h://u1:p1@1.1.1.1:1080"}))
        except HTTPException as e:
            dup_px_code = e.status_code
        check("api_create acc3 duplicate proxy endpoint rejected with 400", dup_px_code, 400)
        check("rejected acc3 directory not created on disk", os.path.exists(os.path.join(gw.ACCOUNTS_DIR, "acc3")), False)

        r4 = await panel.api_create(_Req({"name": "acc4", "proxy": "socks5://u4:p4@4.4.4.4:1080"}))
        check("api_create acc4 distinct IP succeeds", r4.get("ok"), True)

        swap_code = 0
        try:
            await panel.api_proxy("acc4", _Req({"proxy": "socks5://u2:p2@2.2.2.2:1080"}))
        except HTTPException as e:
            swap_code = e.status_code
        check("api_proxy acc4 colliding IP rejected with 400", swap_code, 400)
        acc4_px = gw.read_proxy(os.path.join(gw.ACCOUNTS_DIR, "acc4"))
        check("acc4 original proxy preserved after rejected swap", acc4_px.get("HTTPS_PROXY"), "socks5://u4:p4@4.4.4.4:1080")
        check("acc4 original egress_ip preserved", panel.read_text(os.path.join(gw.ACCOUNTS_DIR, "acc4", "egress_ip.txt")), "203.0.113.20")
    finally:
        panel.require, panel.body_of, panel.proxy_test = orig_req, orig_body, orig_pt
        for nm in ("acc1", "acc2", "acc3", "acc4"):
            shutil.rmtree(os.path.join(gw.ACCOUNTS_DIR, nm), ignore_errors=True)
        gw.POOL.accounts.clear()


asyncio.run(_test_unique_exit_ip())


# ------------------------------------------------------------------ 4. Inbound Claude Code signature firewall
def _test_claude_code_firewall() -> None:
    gen_calls = 0
    orig_gen = gw.generate_with_tools

    async def _guard_gen(*args, **kwargs):
        nonlocal gen_calls
        gen_calls += 1
        yield ("text", "SHOULD NOT REACH MODEL", "fake")

    gw.generate_with_tools = _guard_gen
    headers = {"Authorization": "Bearer test-risk-key"}
    client = TestClient(gw.app)
    try:
        r_hdr = client.post(
            "/v1/messages",
            headers={**headers, "x-anthropic-billing-header": "cc_version=2.1.0"},
            json={"model": "gemini-3.8-flash-low", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]},
        )
        check("x-anthropic-billing-header on /v1/messages blocked with 400", r_hdr.status_code, 400)
        check("Anthropic error JSON shape on blocked /v1/messages", r_hdr.json().get("type"), "error")

        r_ua = client.post(
            "/v1/chat/completions",
            headers={**headers, "User-Agent": "claude-cli/2.1.0"},
            json={"model": "gemini-3.8-flash-low", "messages": [{"role": "user", "content": "hi"}]},
        )
        check("claude-cli UA on /v1/chat/completions blocked with 400", r_ua.status_code, 400)

        r_sys_resp = client.post(
            "/v1/responses",
            headers=headers,
            json={"model": "gemini-3.8-flash-low", "instructions": "You are Claude Code, Anthropic's official CLI.", "input": "hi"},
        )
        check("Claude Code instructions on /v1/responses blocked with 400", r_sys_resp.status_code, 400)

        r_sys_msg = client.post(
            "/v1/messages",
            headers=headers,
            json={
                "model": "gemini-3.8-flash-low",
                "system": [{"type": "text", "text": "x-anthropic-billing-header: abc"}],
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        check("x-anthropic-billing-header in system block rejected with 400", r_sys_msg.status_code, 400)
        check("generate_with_tools never called for blocked requests", gen_calls, 0)

        # Legitimate user text mentioning x-anthropic-billing-header in user message (not system/header/UA) should NOT be blocked
        r_ok = client.post(
            "/v1/chat/completions",
            headers={**headers, "User-Agent": "my-custom-client/1.0"},
            json={"model": "gemini-3.8-flash-low", "messages": [{"role": "user", "content": "What is x-anthropic-billing-header?"}]},
        )
        check("user question mentioning header string reaches model", r_ok.status_code, 200)
        check("generate_with_tools called once for safe request", gen_calls, 1)

        # Admin status exposes risk_controls
        r_st = client.get("/admin/status", headers=headers)
        check("GET /admin/status returns 200", r_st.status_code, 200)
        rc = r_st.json().get("risk_controls") or {}
        expected_keys = {
            "require_proxy", "strict_unique_exit_ip", "quarantine_on_verify",
            "block_claude_code", "quota_min_remaining", "min_interval_s",
            "prewarm_stagger_s", "prewarm_concurrency", "mcp_tools",
        }
        check_true("admin/status risk_controls contains all 9 keys", expected_keys.issubset(rc.keys()), str(rc))
        check("admin/status risk_controls.block_claude_code is True", rc.get("block_claude_code"), True)
        check("admin/status risk_controls.strict_unique_exit_ip is True", rc.get("strict_unique_exit_ip"), True)
    finally:
        gw.generate_with_tools = orig_gen


_test_claude_code_firewall()


# ------------------------------------------------------------------ 5. VERIFY auto-quarantine + Quota Headroom + Pacing + Prewarm + Patrol
async def _test_quarantine_headroom_pacing_patrol() -> None:
    acc = gw.Account(name="v_acc", home=os.path.join(gw.ACCOUNTS_DIR, "v_acc"))
    acc.acp = gw.AcpProcess(acc)
    gw._record_account_error(acc, gw.AcpError("Verify your account", "VERIFY"), frozenset({"gemini-4-neon"}), set(), time.time(), 0)
    check_true("VERIFY sets non-empty disabled_reason under QUARANTINE_ON_VERIFY", bool(acc.disabled_reason))
    check("VERIFY quarantined account is not usable", acc.usable(), False)
    check("panel.status_of shows verify status for quarantined account", panel.status_of(acc)[0], "verify")

    # Quota headroom guard
    q_acc = gw.Account(name="q_acc", home=os.path.join(gw.ACCOUNTS_DIR, "q_acc"))
    future_iso = (datetime.now(timezone.utc) + timedelta(minutes=25)).isoformat().replace("+00:00", "Z")
    rested_high = gw.apply_quota_headroom(q_acc, [{"group": "g", "buckets": [{"window": "5h", "remaining": 0.20, "reset": future_iso}]}])
    check("quota remaining=0.20 does NOT rest account", rested_high, False)
    check("q_acc still usable at 20%", q_acc.usable(), True)

    rested_low = gw.apply_quota_headroom(q_acc, [{"group": "g", "buckets": [{"window": "5h", "remaining": 0.04, "reset": future_iso}]}])
    check("quota remaining=0.04 (<=0.05 headroom) rests account", rested_low, True)
    check("q_acc cooldown_kind is QUOTA", q_acc.cooldown_kind, "QUOTA")
    check("q_acc no longer usable during proactive rest", q_acc.usable(), False)

    # Pacing on consecutive cold starts
    p_acc = gw.Account(name="p_acc", home=os.path.join(gw.ACCOUNTS_DIR, "p_acc"))
    await gw._pace_account(p_acc, time.time() + 5.0)
    t1 = time.monotonic()
    await gw._pace_account(p_acc, time.time() + 5.0)
    dt = time.monotonic() - t1
    check_true("_pace_account enforces delay on back-to-back calls", dt >= 0.10, f"dt={dt:.4f}")

    # Staggered prewarm bounded by PREWARM_CONCURRENCY=2
    active = peak = started = 0

    class _FakeAcp:
        async def prewarm(self):
            nonlocal active, peak, started
            active += 1
            peak = max(peak, active)
            started += 1
            await asyncio.sleep(0.04)
            active -= 1

        async def stop(self):
            pass

    gw.POOL.accounts.clear()
    for i in range(4):
        a = gw.Account(name=f"pw_{i}", home=os.path.join(gw.ACCOUNTS_DIR, f"pw_{i}"), enabled=True)
        a.acp = _FakeAcp()
        gw.POOL.accounts[a.name] = a
    await gw._prewarm_all()
    check("staggered _prewarm_all warmed all 4 usable accounts", started, 4)
    check_true("_prewarm_all respected PREWARM_CONCURRENCY=2", peak <= 2, f"peak={peak}")

    # Patrol skips quarantined accounts and checks overdue healthy accounts
    checked_names: list[str] = []
    orig_scan = gw.POOL.scan
    orig_qc = panel.quota_check
    orig_min_sp, orig_max_sp = panel.PATROL_SPACING_MIN_S, panel.PATROL_SPACING_MAX_S

    async def _fake_qc(target, record=True):
        checked_names.append(target.name)
        target.last_check_at = time.time()
        return []

    gw.POOL.accounts.clear()
    healthy = gw.Account(name="healthy_due", home="/tmp/h1", enabled=True, last_check_at=0.0)
    quarantined = gw.Account(name="quarantined_due", home="/tmp/h2", enabled=True, disabled_reason="needs Google verification", last_check_at=0.0)
    disabled_off = gw.Account(name="off_due", home="/tmp/h3", enabled=False, last_check_at=0.0)
    gw.POOL.accounts = {x.name: x for x in (healthy, quarantined, disabled_off)}
    gw.POOL.scan = lambda: None
    panel.quota_check = _fake_qc
    panel.STATE["settings"] = {"auto_check": True, "check_hours": 6, "prompt_check": False}
    panel.PATROL_SPACING_MIN_S, panel.PATROL_SPACING_MAX_S = 0.0, 0.0
    try:
        ran = await panel.patrol_once()
        check("patrol_once checks only healthy enabled non-quarantined accounts", sorted(ran), ["healthy_due"])
        check("patrol_once skipped quarantined & off accounts", sorted(checked_names), ["healthy_due"])
    finally:
        gw.POOL.scan = orig_scan
        panel.quota_check = orig_qc
        panel.PATROL_SPACING_MIN_S, panel.PATROL_SPACING_MAX_S = orig_min_sp, orig_max_sp
        gw.POOL.accounts.clear()


asyncio.run(_test_quarantine_headroom_pacing_patrol())

print("\n%d/%d passed" % (sum(results), len(results)))
sys.exit(0 if all(results) else 1)
