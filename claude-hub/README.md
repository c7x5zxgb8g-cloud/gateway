# Claude Hub (`Claude-Cage` + `gateway` + `ops-bff`)

统一的团队级 Claude 隔离账号管理与弹性调度平台：
- **`gateway/`**（`c7x5zxgb8g-cloud/gateway` `feat/antigravity-500-scale`）：团队 API 网关、多租户计费、独立代理池隔离、`max_sessions` / 5h-7d 阈值暂停与弹性调度。
- **`Claude-Cage`**（运行于宿主 KVM Linux VM）：为每个 Claude 账号提供内核级 `ip netns` 网络围栏（仅 IPv4 TCP + DoH，无直连回退）、独立账号浏览器与持久化 Cookie，保证“上号 IP === 转发 IP”。
- **`ops-bff/`**：轻量 Go 编排网关，打通 `gateway` 代理表到 Cage 的增量同源同步（`import` → `refresh`）、支持 **Claude / Anthropic**、**OpenAI / Codex**、**Google Gemini** 与 **Google Antigravity** 多平台 OAuth 一键隔离上号（同平台 1:1 静态代理独占）、安全交付单账号 noVNC 交互画面，以及 OAuth `code`/`state` 自动捕获与回填入池（零修改 Cage Go 源码）。
- **`cage-addon/`**：运行在 Cage 客机内的 MV3 通用 OAuth 回调扩展（`v2.0.0`）+ Native Messaging 桥，同时支持捕获 `platform.claude.com` / `console.anthropic.com` / `codeassist.google.com/authcode` HTTPS 回调与 `http://localhost:1455`、`http://localhost:8085` 等本地回环回调并写入客机 tmpfs 内存盘，由 `ops-bff` 读后即焚。
- **`acp-ant/`**：独立 Antigravity ACP 外部号池组件（融合 Liftgate Loopback HTTP MCP 原生工具桥接、自适应工具虚拟化与 SpillStore 大载荷外置，并启用全套防封控加固：`AGY_REQUIRE_PROXY=1` 强制代理与 `socks5h://` 远端 DNS 解析、`AGY_STRICT_UNIQUE_EXIT_IP=1` 一号一独享 IP、`AGY_BLOCK_CLAUDE_CODE=1` 入站 Claude Code 特征防火墙、`AGY_QUARANTINE_ON_VERIFY=1` VERIFY 自动隔离、`AGY_QUOTA_MIN_REMAINING=0.05` 额度安全余量、错峰预热/巡检与单号节奏限流），通过 Docker 内网 `http://acp-ant:8095` 以 `openai` `apikey` `pool_mode` 渠道外接到 `gateway`。

## 架构入口
- `/` → `gateway` 主后台与 `/v1/*` API 网关
- `/onboard/` → `ops-bff` 隔离上号与运维控制台（含嵌入式 noVNC）

## SSH-Only Local Testing Mode

生产 VPS 已收紧公网暴露：UFW 仅放行 `22/tcp`，`caddy`、`gateway`、`ops-bff` 与 `cage` 均仅监听宿主 `127.0.0.1` 回环地址。本地测试请通过 SSH 端口转发访问：

1. 在 Windows PowerShell 中启动自动重连隧道脚本：
   ```powershell
   .\scripts\start-ssh-tunnel.ps1 -VpsHost ubuntu@<YOUR_VPS_IP>
   ```
   （脚本使用 `$env:USERPROFILE\.ssh\id_ed25519` 连接 `ubuntu@<YOUR_VPS_IP>`，或通过 `$env:CLAUDE_HUB_VPS_HOST` 指定目标主机，断开后每 3 秒自动重连。）

2. 本地转发访问入口：
   - **主入口（Caddy 统一路由）**：`http://127.0.0.1:18880/`（映射到 VPS `127.0.0.1:8880`）
   - **隔离上号控制台（ops-bff + noVNC）**：`http://127.0.0.1:18880/onboard/`
   - **直连 ops-bff（调试）**：`http://127.0.0.1:28080/`（映射到 VPS `127.0.0.1:18080`）
   - **直连 gateway（调试）**：`http://127.0.0.1:28081/`（映射到 VPS `127.0.0.1:8080`）
   - **ACP-Ant 独立号池面板**：`http://127.0.0.1:18095/`（映射到 VPS `127.0.0.1:8095`）

## 安全红线
1. 入池账号**严禁**在 Cage 客机内运行官方 Claude Code CLI，`gateway` 为全网唯一 `refresh_token` 刷新源。
2. 遵循 **1 订阅账号 : 1 独享静态 IPv4 : 1 Cage 账号浏览器 Profile**。
3. 单号被封时，仅归档该账号的浏览器 Profile 并永久淘汰其静态 IPv4，**严禁**在单 Cage 多账号模式下点整机「一键换机」。
