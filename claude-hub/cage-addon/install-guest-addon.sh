#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EXT_SRC="${SCRIPT_DIR}/oauth-capture-ext"
EXT_DST="/usr/local/share/cage-oauth-capture"
BRIDGE_SRC="${SCRIPT_DIR}/cage-oauth-bridge.py"
BRIDGE_DST="/usr/local/lib/cage-oauth-bridge.py"
MANIFEST_SRC="${SCRIPT_DIR}/com.claudehub.oauth_bridge.json"
BROWSER_PY="/usr/local/lib/desktop-auth-browser.py"

if [[ ! -d "${EXT_SRC}" || ! -f "${BRIDGE_SRC}" || ! -f "${MANIFEST_SRC}" ]]; then
  echo "Missing cage-addon source files under ${SCRIPT_DIR}" >&2
  exit 1
fi

if ! command -v gnome-keyring-daemon >/dev/null 2>&1 || ! command -v gdbus >/dev/null 2>&1 || ! command -v secret-tool >/dev/null 2>&1; then
  sudo env DEBIAN_FRONTEND=noninteractive apt-get update -qq
  sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends gnome-keyring libglib2.0-bin libsecret-tools
fi

sudo rm -rf "${EXT_DST}"
sudo mkdir -p "${EXT_DST}"
sudo cp -r "${EXT_SRC}/." "${EXT_DST}/"
sudo chmod -R a+rX "${EXT_DST}"

sudo install -m 0755 "${BRIDGE_SRC}" "${BRIDGE_DST}"

for host_dir in \
  /etc/chromium/native-messaging-hosts \
  /etc/chromium-browser/native-messaging-hosts \
  /etc/opt/chrome/native-messaging-hosts; do
  sudo mkdir -p "${host_dir}"
  sudo install -m 0644 "${MANIFEST_SRC}" "${host_dir}/com.claudehub.oauth_bridge.json"
done

if [[ ! -f "${BROWSER_PY}" ]]; then
  echo "${BROWSER_PY} not found; ensure Cage guest tools are installed first." >&2
  exit 1
fi

if [[ ! -f "${BROWSER_PY}.orig" ]]; then
  sudo cp "${BROWSER_PY}" "${BROWSER_PY}.orig"
fi

sudo python3 - <<'PYEOF'
from pathlib import Path

path = Path("/usr/local/lib/desktop-auth-browser.py")
src = path.read_text(encoding="utf-8")
flag = '"--load-extension=/usr/local/share/cage-oauth-capture",'
if flag not in src:
    anchor = '"--lang=" + lang,'
    if anchor not in src:
        raise SystemExit("Could not find browser_flags anchor in desktop-auth-browser.py")
    updated = src.replace(anchor, f'{flag}\n        {anchor}', 1)
    path.write_text(updated, encoding="utf-8")
    print("Patched desktop-auth-browser.py")
else:
    print("desktop-auth-browser.py already patched")
PYEOF

sudo python3 -m py_compile "${BROWSER_PY}" "${BRIDGE_DST}"
echo "CAGE_ADDON_INSTALLED_OK"
