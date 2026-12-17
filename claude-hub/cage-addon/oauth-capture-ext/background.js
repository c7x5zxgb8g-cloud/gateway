const HOST_NAME = "com.claudehub.oauth_bridge";
const sentKeys = new Set();

function extractCallbackFromUrl(rawUrl) {
  if (!rawUrl || typeof rawUrl !== "string") return null;
  let u;
  try {
    u = new URL(rawUrl);
  } catch {
    return null;
  }

  const isLocal =
    u.protocol === "http:" &&
    (u.hostname === "localhost" || u.hostname === "127.0.0.1");
  const isAnthropic =
    u.protocol === "https:" &&
    (u.hostname === "platform.claude.com" || u.hostname === "console.anthropic.com") &&
    u.pathname.startsWith("/oauth/code/callback");
  const isGeminiCodeAssist =
    u.protocol === "https:" &&
    u.hostname === "codeassist.google.com" &&
    u.pathname.startsWith("/authcode");

  const localMatches =
    isLocal &&
    (u.pathname.includes("callback") ||
      (u.searchParams.has("code") && u.searchParams.has("state")));

  if (!localMatches && !isAnthropic && !isGeminiCodeAssist) {
    return null;
  }

  let code = u.searchParams.get("code") || "";
  let state = u.searchParams.get("state") || "";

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

  code = code.trim();
  state = state.trim();
  if (!code || !state) {
    return null;
  }
  return { code, state, isLocalhost: isLocal };
}

function redirectToCaptured(tabId) {
  if (typeof tabId !== "number" || tabId < 0) return;
  try {
    chrome.tabs.update(tabId, { url: chrome.runtime.getURL("captured.html") }, () => {
      void chrome.runtime.lastError;
    });
  } catch {
    // Ignore if tab is already closed
  }
}

function forwardCallback({ code, state, url, tabId, redirectLocalhost }, done) {
  const cleanCode = String(code || "").trim();
  const cleanState = String(state || "").trim();
  if (!cleanCode || !cleanState) {
    done?.({ ok: false, error: "missing code or state" });
    return;
  }

  const key = `${cleanCode}#${cleanState}`;
  if (sentKeys.has(key)) {
    if (redirectLocalhost) {
      redirectToCaptured(tabId);
    }
    done?.({ ok: true });
    return;
  }

  sentKeys.add(key);
  chrome.runtime.sendNativeMessage(
    HOST_NAME,
    {
      code: cleanCode,
      state: cleanState,
      url: String(url || "")
    },
    (resp) => {
      if (chrome.runtime.lastError) {
        sentKeys.delete(key);
        done?.({ ok: false, error: chrome.runtime.lastError.message });
        return;
      }
      if (redirectLocalhost) {
        redirectToCaptured(tabId);
      }
      done?.(resp || { ok: true });
    }
  );
}

chrome.webNavigation.onBeforeNavigate.addListener((details) => {
  if (details.frameId !== 0 || !details.url) return;
  const hit = extractCallbackFromUrl(details.url);
  if (hit) {
    forwardCallback({
      code: hit.code,
      state: hit.state,
      url: details.url,
      tabId: details.tabId,
      redirectLocalhost: hit.isLocalhost
    });
  }
});

chrome.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
  const candidate = changeInfo.url || (tab && tab.url);
  if (!candidate) return;
  const hit = extractCallbackFromUrl(candidate);
  if (hit) {
    forwardCallback({
      code: hit.code,
      state: hit.state,
      url: candidate,
      tabId,
      redirectLocalhost: hit.isLocalhost
    });
  }
});

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (!msg || msg.type !== "oauth_callback" || !msg.code || !msg.state) {
    return false;
  }
  forwardCallback(
    {
      code: msg.code,
      state: msg.state,
      url: msg.url || "",
      tabId: sender?.tab?.id,
      redirectLocalhost: false
    },
    sendResponse
  );
  return true;
});
