(() => {
  let sent = false;

  function extractFromUrl() {
    const u = new URL(window.location.href);
    const search = u.searchParams;
    let code = search.get("code") || "";
    let state = search.get("state") || "";

    if ((!code || !state) && u.hash && u.hash.length > 1) {
      const hashStr = u.hash.slice(1);
      if (hashStr.includes("=")) {
        const hp = new URLSearchParams(hashStr);
        code = code || hp.get("code") || "";
        state = state || hp.get("state") || "";
      }
    }

    if (code && code.includes("#")) {
      const parts = code.split("#");
      code = parts[0] || "";
      state = state || parts[1] || "";
    }
    return { code: code.trim(), state: state.trim() };
  }

  function extractFromDomFallback(existingState) {
    const selectors = ["code", "pre", "input[readonly]", "textarea[readonly]", "[data-testid*='code']"];
    for (const sel of selectors) {
      const els = document.querySelectorAll(sel);
      for (const el of els) {
        const raw = ((el.value !== undefined ? el.value : el.textContent) || "").trim();
        if (!raw || raw.length < 16 || raw.length > 512) continue;
        if (raw.includes("#")) {
          const [c, s] = raw.split("#");
          if (c && s) return { code: c.trim(), state: s.trim() };
        }
        if (/^[A-Za-z0-9./_-]{20,}$/.test(raw) && existingState) {
          return { code: raw, state: existingState };
        }
      }
    }
    return null;
  }

  function trySend() {
    if (sent) return true;
    let { code, state } = extractFromUrl();
    if (!code) {
      const domHit = extractFromDomFallback(state);
      if (domHit) {
        code = domHit.code;
        state = domHit.state;
      }
    }
    if (!code || !state) return false;
    sent = true;
    chrome.runtime.sendMessage(
      {
        type: "oauth_callback",
        code,
        state,
        url: window.location.href
      },
      () => {
        void chrome.runtime.lastError;
      }
    );
    return true;
  }

  if (!trySend()) {
    const observer = new MutationObserver(() => {
      if (trySend()) observer.disconnect();
    });
    observer.observe(document.documentElement || document.body, {
      childList: true,
      subtree: true,
      characterData: true
    });
    setTimeout(() => observer.disconnect(), 60000);
  }
})();
