package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

const pluginStoreID = "doubaowork"
const resourcePrefix = "/v0/resource/plugins/" + pluginStoreID

// The marks are packaged with the binary; no external resources are loaded.
const publicAssetBaseURL = resourcePrefix + "/"
const pluginLogo = "logo.png"
const doubaoWorkMark = "doubaowork.png"

//go:embed assets/panel.html
var panelHTML []byte

//go:embed assets/logo.png
var pluginLogoPNG []byte

//go:embed assets/doubaowork.png
var doubaoWorkMarkPNG []byte

func resourceAssetURL(name string) string {
	switch name {
	case pluginLogo, doubaoWorkMark:
		return publicAssetBaseURL + name
	default:
		return ""
	}
}

// handleManagementResource serves deployed public assets and passive read-only
// QR sign-in views for active in-memory login flows. It never invokes a host
// callback, reads AuthDir, or exposes cookies, tokens, or device identifiers.
func handleManagementResource(req pluginapi.ManagementRequest) (pluginapi.ManagementResponse, error) {
	switch req.Path {
	case resourcePrefix + "/" + pluginLogo:
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return staticResponse("image/png", "public, max-age=86400", pluginLogoPNG), nil
	case resourcePrefix + "/" + doubaoWorkMark:
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return staticResponse("image/png", "public, max-age=86400", doubaoWorkMarkPNG), nil
	case omcResourcePath:
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return staticResponse("application/json; charset=utf-8", "no-cache", []byte(omcDescriptorJSON)), nil
	case resourcePrefix + "/panel":
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		resp := staticResponse("text/html; charset=utf-8", "no-store", panelHTML)
		resp.Headers.Set("Content-Security-Policy", "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'self'; form-action 'none'")
		resp.Headers.Set("Referrer-Policy", "no-referrer")
		return resp, nil
	case resourcePrefix + "/login":
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return serveLoginPage(), nil
	case resourcePrefix + "/qr":
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return serveQRPage(req), nil
	case resourcePrefix + "/qr-image":
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return serveQRImage(req), nil
	case resourcePrefix + "/qr-status":
		if req.Method != http.MethodGet {
			return methodNotAllowed(), nil
		}
		return serveQRStatus(req), nil
	default:
		return passiveNotFound(), nil
	}
}

func passiveNotFound() pluginapi.ManagementResponse {
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusNotFound,
		Headers: http.Header{
			"Content-Type":           {"text/plain; charset=utf-8"},
			"Cache-Control":          {"no-store"},
			"X-Content-Type-Options": {"nosniff"},
		},
		Body: []byte("not found"),
	}
}

func methodNotAllowed() pluginapi.ManagementResponse {
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusMethodNotAllowed,
		Headers: http.Header{
			"Allow":                  {http.MethodGet},
			"Content-Type":           {"text/plain; charset=utf-8"},
			"Cache-Control":          {"no-store"},
			"X-Content-Type-Options": {"nosniff"},
		},
		Body: []byte("method not allowed"),
	}
}

func staticResponse(contentType, cacheControl string, body []byte) pluginapi.ManagementResponse {
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusOK,
		Headers: http.Header{
			"Content-Type":            {contentType},
			"Cache-Control":           {cacheControl},
			"X-Content-Type-Options":  {"nosniff"},
			"Content-Security-Policy": {"default-src 'none'; style-src 'unsafe-inline'"},
		},
		Body: append([]byte(nil), body...),
	}
}

func validFlowParam(req pluginapi.ManagementRequest) (string, bool) {
	flowID := strings.TrimSpace(req.Query.Get("flow"))
	if len(flowID) != 32 {
		return "", false
	}
	for i := 0; i < len(flowID); i++ {
		c := flowID[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", false
		}
	}
	return flowID, true
}

func serveQRImage(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	flowID, ok := validFlowParam(req)
	if !ok {
		return passiveNotFound()
	}
	snap, found := snapshotFlow(flowID)
	if !found || len(snap.QRPNG) == 0 {
		return passiveNotFound()
	}
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusOK,
		Headers: http.Header{
			"Content-Type":            {"image/png"},
			"Cache-Control":           {"no-store"},
			"X-Content-Type-Options":  {"nosniff"},
			"Content-Security-Policy": {"default-src 'none'"},
		},
		Body: snap.QRPNG,
	}
}

func serveQRStatus(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	flowID, ok := validFlowParam(req)
	if !ok {
		return passiveNotFound()
	}
	snap, found := snapshotFlow(flowID)
	if !found {
		return passiveNotFound()
	}
	raw, _ := json.Marshal(map[string]any{
		"status":     snap.Status,
		"message":    snap.Message,
		"qr_version": snap.QRVersion,
		"expires_at": snap.FlowExpireAt,
	})
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusOK,
		Headers: http.Header{
			"Content-Type":            {"application/json; charset=utf-8"},
			"Cache-Control":           {"no-store"},
			"X-Content-Type-Options":  {"nosniff"},
			"Content-Security-Policy": {"default-src 'none'"},
		},
		Body: raw,
	}
}

func serveLoginPage() pluginapi.ManagementResponse {
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusOK,
		Headers: http.Header{
			"Content-Type":            {"text/html; charset=utf-8"},
			"Cache-Control":           {"no-store"},
			"Referrer-Policy":         {"no-referrer"},
			"X-Content-Type-Options":  {"nosniff"},
			"Content-Security-Policy": {"default-src 'none'; img-src 'self' data:; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; frame-ancestors 'self'; form-action 'none'"},
		},
		Body: []byte(loginPageHTML),
	}
}

// loginPageHTML is a completely static, passive hosted plugin page served at
// /v0/resource/plugins/doubaowork/login. Serving it never invokes a
// host callback or creates a login flow. When the user explicitly clicks the
// sign-in button, browser JS calls CPA's authenticated management OAuth routes
// via relative paths (../../../../v8/management/... with v0 fallback) and loads
// ./qr-image + ./qr-status relatively, so it works behind any domain, IP,
// subpath reverse proxy, or OMC's /api/v1/plugin-host proxy with zero
// configuration and no 127.0.0.1 references. The script intentionally avoids
// location.pathname so OMC's HTML host adapter passes it through untouched.
const loginPageHTML = `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Doubao Work 登录</title>
  <style>
    :root {
      color-scheme: light dark;
      --bg: #f5f7fb;
      --card: #ffffff;
      --surface: #f8fafc;
      --text: #111827;
      --muted: #64748b;
      --border: #e2e8f0;
      --accent: #2563eb;
      --accent-hover: #1d4ed8;
      --accent-fg: #ffffff;
      --ok: #16a34a;
      --err: #dc2626;
      --shadow: 0 12px 32px rgba(15, 23, 42, .08);
    }
    @media (prefers-color-scheme: dark) {
      :root:not([data-theme="light"]) {
        --bg: #0f172a;
        --card: #1e293b;
        --surface: #0f172a;
        --text: #f8fafc;
        --muted: #94a3b8;
        --border: #334155;
        --accent: #3b82f6;
        --accent-hover: #2563eb;
        --accent-fg: #ffffff;
        --ok: #4ade80;
        --err: #f87171;
        --shadow: 0 16px 40px rgba(0, 0, 0, .35);
      }
    }
    :root[data-theme="dark"] {
      color-scheme: dark;
      --bg: #0f172a;
      --card: #1e293b;
      --surface: #0f172a;
      --text: #f8fafc;
      --muted: #94a3b8;
      --border: #334155;
      --accent: #3b82f6;
      --accent-hover: #2563eb;
      --accent-fg: #ffffff;
      --ok: #4ade80;
      --err: #f87171;
      --shadow: 0 16px 40px rgba(0, 0, 0, .35);
    }
    :root[data-theme="light"] { color-scheme: light; }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      display: grid;
      place-items: center;
      padding: 24px;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "PingFang SC", "Microsoft YaHei", sans-serif;
    }
    .card {
      width: 100%;
      max-width: 420px;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 20px;
      padding: 28px 24px;
      text-align: center;
      box-shadow: var(--shadow);
    }
    .brand { display: flex; align-items: center; justify-content: center; gap: 10px; margin-bottom: 8px; }
    .brand img { width: 34px; height: 34px; border-radius: 9px; }
    .brand h1 { font-size: 18px; margin: 0; font-weight: 600; }
    .sub { margin: 0 0 20px; color: var(--muted); font-size: 13px; line-height: 1.55; }
    .qr-wrap {
      width: 248px;
      height: 248px;
      margin: 0 auto 16px;
      padding: 12px;
      border-radius: 16px;
      background: #ffffff;
      border: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .qr-wrap.hidden { display: none; }
    .qr-wrap img { width: 224px; height: 224px; display: block; border-radius: 8px; }
    .status { font-size: 14px; font-weight: 500; min-height: 22px; margin: 0 0 16px; color: var(--accent); line-height: 1.5; }
    .status.muted { color: var(--muted); font-weight: 400; }
    .status.ok { color: var(--ok); }
    .status.err { color: var(--err); }
    .actions { display: flex; gap: 10px; justify-content: center; flex-wrap: wrap; margin-bottom: 14px; }
    button {
      appearance: none;
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 9px 18px;
      font-size: 14px;
      font-weight: 500;
      cursor: pointer;
      background: var(--surface);
      color: var(--text);
      transition: opacity .15s ease, background .15s ease;
    }
    button.primary { background: var(--accent); border-color: var(--accent); color: var(--accent-fg); }
    button.primary:hover:not(:disabled) { background: var(--accent-hover); }
    button:disabled { opacity: .55; cursor: not-allowed; }
    .key-box {
      margin: 0 0 16px;
      padding: 12px;
      border-radius: 12px;
      background: var(--surface);
      border: 1px solid var(--border);
      text-align: left;
    }
    .key-box label { display: block; font-size: 12px; color: var(--muted); margin-bottom: 6px; }
    .key-row { display: flex; gap: 8px; align-items: center; }
    .key-box input {
      flex: 1 1 auto;
      min-width: 0;
      padding: 8px 10px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--card);
      color: var(--text);
      font-size: 13px;
    }
    .key-box button { flex: 0 0 auto; padding: 8px 12px; font-size: 13px; }
    .key-note { margin: 6px 0 0; font-size: 11px; color: var(--muted); }
    .hint { font-size: 12px; color: var(--muted); margin: 0; line-height: 1.55; }
  </style>
</head>
<body>
  <main class="card">
    <div class="brand">
      <img src="./doubaowork.png" alt="Doubao Work">
      <h1 id="title">豆包工作 · Doubao Work</h1>
    </div>
    <p id="sub" class="sub">使用手机「豆包」App 扫码登录，凭证将直接保存至当前 CPA 网关，无需单独暴露端口。</p>
    <div id="keyBox" class="key-box">
      <label id="keyLabel" for="keyInput">CPA 管理密钥（仅保存在当前页面内存）</label>
      <div class="key-row">
        <input id="keyInput" type="password" autocomplete="off" placeholder="粘贴管理密钥后点击使用或生成二维码">
        <button id="useKeyBtn" type="button">使用管理密钥</button>
      </div>
      <p id="keyNote" class="key-note">若从管理面板打开会自动填入；也可直接在此输入。</p>
    </div>
    <div id="qrWrap" class="qr-wrap hidden">
      <img id="qrImg" alt="Doubao Work Login QR Code">
    </div>
    <p id="status" class="status muted">点击下方按钮发起扫码登录。</p>
    <div class="actions">
      <button id="startBtn" type="button" class="primary">生成登录二维码</button>
      <button id="cancelBtn" type="button" style="display:none">取消</button>
    </div>
    <p id="hint" class="hint">二维码每分钟自动刷新，5 分钟内有效；确认登录后可直接返回凭证列表查看。</p>
  </main>
  <script>
    (function () {
      var COPY = {
        zh: {
          title: "豆包工作 · Doubao Work",
          sub: "使用手机「豆包」App 扫码登录，凭证将直接保存至当前 CPA 网关，无需单独暴露端口。",
          keyLabel: "CPA 管理密钥（仅保存在当前页面内存）",
          keyPlaceholder: "粘贴管理密钥后点击使用或生成二维码",
          useKey: "使用管理密钥",
          keyNoteIdle: "若从管理面板打开会自动填入；也可直接在此输入。",
          keyNoteLoaded: "已从管理面板自动载入管理密钥（仅保存在内存，地址栏已清除）。",
          keyNoteUpdated: "已更新内存中的管理密钥。",
          idle: "点击下方按钮发起扫码登录。",
          start: "生成登录二维码",
          retry: "重试获取二维码",
          restart: "重新生成二维码",
          cancel: "取消",
          starting: "正在向豆包请求登录二维码…",
          waiting: "等待手机豆包 App 扫码登录…",
          scanned: "已扫码，请在手机豆包 App 中点击确认登录…",
          success: "登录成功！凭证已保存至当前网关，可返回凭证列表查看。",
          successNamed: "登录成功！账号：{name}，凭证已保存至当前网关，可返回凭证列表查看。",
          cancelled: "已取消本次扫码登录。",
          authRequired: "需要 CPA 管理密钥才能发起登录，请在上方输入后重试。",
          pollAuthFailed: "登录已失效或鉴权失败，请检查管理密钥后重新生成二维码。",
          pollNetworkFailed: "轮询登录状态连续失败，请检查网络或重新生成二维码。",
          qrExpiredGone: "二维码会话已失效或不存在，请重新生成二维码。",
          failed: "发起或完成扫码登录失败：",
          invalidFlow: "登录接口未返回有效的二维码流程标识。",
          hint: "二维码每分钟自动刷新，5 分钟内有效；确认登录后可直接返回凭证列表查看。"
        },
        en: {
          title: "Doubao Work Sign-In",
          sub: "Scan with the Doubao mobile app to save credentials directly to this CPA gateway without exposing a separate port.",
          keyLabel: "CPA management key (kept in page memory only)",
          keyPlaceholder: "Paste management key, then apply or generate QR",
          useKey: "Apply key",
          keyNoteIdle: "Auto-filled when opened from the panel; or enter it here.",
          keyNoteLoaded: "Management key loaded from panel into memory only (URL fragment cleared).",
          keyNoteUpdated: "In-memory management key updated.",
          idle: "Click below to start QR code sign-in.",
          start: "Generate QR Code",
          retry: "Retry QR Code",
          restart: "Generate New QR",
          cancel: "Cancel",
          starting: "Requesting Doubao QR code…",
          waiting: "Scan the QR code with the Doubao app…",
          scanned: "QR scanned — confirm sign-in in the Doubao app…",
          success: "Signed in! Credential saved to CPA. You can return to the credentials list.",
          successNamed: "Signed in as {name}! Credential saved to CPA. You can return to the credentials list.",
          cancelled: "Sign-in cancelled.",
          authRequired: "CPA management key required. Enter it above and try again.",
          pollAuthFailed: "Sign-in expired or unauthorized. Check the management key and generate a new QR code.",
          pollNetworkFailed: "Repeated polling errors. Check your connection and generate a new QR code.",
          qrExpiredGone: "QR session expired or missing. Please generate a new QR code.",
          failed: "Sign-in failed: ",
          invalidFlow: "OAuth start did not return a valid QR flow identifier.",
          hint: "QR codes refresh automatically every minute during the 5-minute sign-in window."
        }
      };

      var lang = "zh";
      var keyNoteKey = "keyNoteIdle";
      var memKey = "";
      loadKeyFromHash();

      function syncHostContext() {
        var hostTheme = "";
        var hostLang = "";
        try {
          if (window.parent && window.parent !== window && window.parent.document && window.parent.document.documentElement) {
            var root = window.parent.document.documentElement;
            hostTheme = root.getAttribute("data-theme") || "";
            hostLang = root.getAttribute("lang") || "";
          }
        } catch (e) {}
        if (hostTheme === "dark" || hostTheme === "light") {
          document.documentElement.setAttribute("data-theme", hostTheme);
        }
        var rawLang = (hostLang || navigator.language || "zh").toLowerCase();
        lang = rawLang.indexOf("zh") === 0 ? "zh" : "en";
        document.documentElement.setAttribute("lang", lang === "zh" ? "zh-CN" : "en");
        applyCopy();
      }

      var titleEl = document.getElementById("title");
      var subEl = document.getElementById("sub");
      var keyLabel = document.getElementById("keyLabel");
      var keyInput = document.getElementById("keyInput");
      var useKeyBtn = document.getElementById("useKeyBtn");
      var keyNote = document.getElementById("keyNote");
      var qrWrap = document.getElementById("qrWrap");
      var qrImg = document.getElementById("qrImg");
      var statusEl = document.getElementById("status");
      var startBtn = document.getElementById("startBtn");
      var cancelBtn = document.getElementById("cancelBtn");
      var hintEl = document.getElementById("hint");

      var activeGen = 0;
      var activeState = "";
      var activeFlow = "";
      var activeApiVersion = "v8";
      var activeQrVer = 1;
      var pollTimer = null;
      var qrTimer = null;
      var imageTimer = null;
      var expiryTimer = null;
      var phase = "idle";
      var hasQR = false;
      var MAX_POLL_FAILS = 5;

      function t(k) { return COPY[lang][k] || COPY.zh[k] || ""; }

      function loadKeyFromHash() {
        var rawHash = "";
        try { rawHash = window.location.hash || ""; } catch (e) { rawHash = ""; }
        if (!rawHash || rawHash.length < 2) return;
        try {
          window.history.replaceState(null, "", window.location.href.split("#")[0]);
        } catch (e) {
          window.location.replace(window.location.href.split("#")[0]);
          return;
        }
        var parsed = "";
        try {
          var params = new URLSearchParams(rawHash.slice(1));
          parsed = (params.get("mkey") || "").trim();
        } catch (e) {}
        if (parsed) {
          memKey = parsed;
          keyNoteKey = "keyNoteLoaded";
        }
      }

      function applyCopy() {
        titleEl.textContent = t("title");
        subEl.textContent = t("sub");
        keyLabel.textContent = t("keyLabel");
        keyInput.placeholder = t("keyPlaceholder");
        useKeyBtn.textContent = t("useKey");
        keyNote.textContent = t(keyNoteKey);
        cancelBtn.textContent = t("cancel");
        hintEl.textContent = t("hint");
        startBtn.textContent = hasQR ? t("restart") : (phase === "error" ? t("retry") : t("start"));
        if (phase === "idle") setStatus(t("idle"), "muted");
      }

      function setStatus(text, cls) {
        statusEl.textContent = memKey ? String(text).split(memKey).join("***") : text;
        statusEl.className = "status" + (cls ? " " + cls : "");
      }

      function clearTimers() {
        if (pollTimer) { clearTimeout(pollTimer); pollTimer = null; }
        if (qrTimer) { clearTimeout(qrTimer); qrTimer = null; }
        clearTimeout(imageTimer);
        clearTimeout(expiryTimer);
      }

      function mgmtFetch(relPath, options) {
        var opts = Object.assign({ cache: "no-store", credentials: "same-origin", redirect: "error" }, options || {});
        opts.headers = Object.assign({ "Accept": "application/json" }, opts.headers || {});
        var key = memKey;
        if (key) opts.headers.Authorization = "Bearer " + key;
        opts.signal = AbortSignal.timeout(30000);
        return fetch(relPath, opts);
      }

      function cancelSession(state, apiVer) {
        if (!state) return;
        var q = "?state=" + encodeURIComponent(state);
        var path = apiVer === "v0"
          ? "../../../../v0/management/oauth-session" + q
          : "../../../../v8/management/oauth/session" + q;
        mgmtFetch(path, { method: "DELETE" }).catch(function () {});
      }

      function stopActive(shouldCancel) {
        activeGen++;
        clearTimers();
        var prevState = activeState;
        var prevVer = activeApiVersion;
        activeState = "";
        activeFlow = "";
        cancelBtn.style.display = "none";
        if (shouldCancel && prevState) cancelSession(prevState, prevVer);
      }

      function notifyOpenerSuccess() {
        try {
          if (window.opener && typeof window.opener.postMessage === "function") {
            window.opener.postMessage({ type: "doubaowork-login-success" }, window.location.origin);
          }
        } catch (e) {}
      }

      function startSignIn() {
        stopActive(true);
        if (keyInput.value.trim()) {
          memKey = keyInput.value.trim();
          keyNoteKey = "keyNoteUpdated";
          keyNote.textContent = t(keyNoteKey);
        }
        keyInput.value = "";
        var gen = activeGen;
        phase = "starting";
        hasQR = false;
        startBtn.disabled = true;
        startBtn.textContent = t("start");
        qrWrap.classList.add("hidden");
        setStatus(t("starting"), "");

        var apiVer = "v8";
        mgmtFetch("../../../../v8/management/oauth/auth-url?provider=doubaowork")
          .then(function (r) {
            if (gen === activeGen && r.status === 404) {
              apiVer = "v0";
              return mgmtFetch("../../../../v0/management/doubaowork-auth-url");
            }
            return r;
          })
          .then(function (r) {
            if (gen !== activeGen) return null;
            if (r.status === 401 || r.status === 403) {
              keyInput.focus();
              throw new Error(t("authRequired"));
            }
            if (!r.ok) throw new Error("HTTP " + r.status);
            return r.json();
          })
          .then(function (data) {
            if (gen !== activeGen) return;
            if (!data) throw new Error(t("invalidFlow"));
            var flow = "";
            try {
              flow = new URL(String(data.url || ""), window.location.href).searchParams.get("flow") || "";
            } catch (e) {}
            if (!/^[0-9a-f]{32}$/.test(flow) || !data.state) {
              throw new Error(t("invalidFlow"));
            }
            activeState = String(data.state);
            activeFlow = flow;
            activeApiVersion = apiVer;
            activeQrVer = 1;
            expiryTimer = setTimeout(function () {
              if (gen === activeGen) failPolling(t("qrExpiredGone"), false);
            }, 300000);
            showQR(gen, 1);
          })
          .catch(function (err) {
            if (gen !== activeGen) return;
            phase = "error";
            hasQR = false;
            startBtn.disabled = false;
            startBtn.textContent = t("retry");
            cancelBtn.style.display = "none";
            var msg = err && err.message === t("authRequired") ? t("authRequired") : t("invalidFlow");
            setStatus(msg === t("authRequired") ? msg : (t("failed") + msg), "err");
          });
      }

      function showQR(gen, version) {
        var img = new Image();
        img.id = "qrImg";
        img.alt = qrImg.alt;
        img.onload = function () {
          if (gen !== activeGen || version !== activeQrVer) return;
          clearTimeout(imageTimer);
          qrImg.replaceWith(img);
          qrImg = img;
          qrWrap.classList.remove("hidden");
          if (hasQR) return;
          hasQR = true;
          phase = "waiting";
          startBtn.disabled = false;
          startBtn.textContent = t("restart");
          cancelBtn.style.display = "inline-block";
          setStatus(t("waiting"), "");
          scheduleStatusPoll(gen, 1500, 0);
          scheduleQrPoll(gen, 1500, 0);
        };
        img.onerror = function () {
          if (gen === activeGen && version === activeQrVer) failPolling(t("qrExpiredGone"), false);
        };
        clearTimeout(imageTimer);
        imageTimer = setTimeout(img.onerror, 30000);
        img.src = "./qr-image?flow=" + activeFlow + "&v=" + version;
      }

      function failPolling(msg, focusKey) {
        stopActive(false);
        phase = "error";
        hasQR = false;
        qrWrap.classList.add("hidden");
        startBtn.disabled = false;
        startBtn.textContent = t("retry");
        setStatus(msg, "err");
        if (focusKey) {
          try { keyInput.focus(); } catch (e) {}
        }
      }

      function scheduleStatusPoll(gen, delayMs, fails) {
        pollTimer = setTimeout(function () {
          if (gen !== activeGen || !activeState) return;
          var q = "?state=" + encodeURIComponent(activeState);
          var primary = activeApiVersion === "v0"
            ? "../../../../v0/management/get-auth-status" + q
            : "../../../../v8/management/oauth/status" + q;
          mgmtFetch(primary)
            .then(function (r) {
              if (gen === activeGen && r.status === 404 && activeApiVersion === "v8") {
                activeApiVersion = "v0";
                return mgmtFetch("../../../../v0/management/get-auth-status" + q);
              }
              return r;
            })
            .then(function (r) {
              if (gen !== activeGen) return null;
              if (r.status === 401 || r.status === 403 || r.status === 404 || r.status === 410) {
                failPolling(t("pollAuthFailed"), r.status === 401 || r.status === 403);
                return null;
              }
              if (!r.ok) {
                var nextFails = fails + 1;
                if (nextFails >= MAX_POLL_FAILS) {
                  failPolling(t("pollNetworkFailed") + " (HTTP " + r.status + ")", false);
                  return null;
                }
                scheduleStatusPoll(gen, 2000, nextFails);
                return null;
              }
              return r.json().then(function (body) {
                if (!body || typeof body.status !== "string") throw new Error("Invalid status");
                return body;
              });
            })
            .then(function (d) {
              if (!d || gen !== activeGen) return;
              var st = d.status.toLowerCase();
              if (st === "ok" || st === "success") {
                stopActive(false);
                phase = "success";
                qrWrap.classList.add("hidden");
                var acctName = String(d.nickname || d.name || d.label || d.account || "").trim();
                var okMsg = acctName ? t("successNamed").replace("{name}", acctName) : t("success");
                setStatus(okMsg, "ok");
                notifyOpenerSuccess();
                return;
              }
              if (st === "error" || st === "failed" || st === "failure") {
                stopActive(false);
                phase = "error";
                hasQR = false;
                qrWrap.classList.add("hidden");
                startBtn.textContent = t("retry");
                setStatus(t("failed") + t("qrExpiredGone"), "err");
                return;
              }
              if (st !== "wait" && st !== "pending") throw new Error("Invalid status");
              scheduleStatusPoll(gen, 2000, 0);
            })
            .catch(function () {
              if (gen !== activeGen) return;
              var nextFails = fails + 1;
              if (nextFails >= MAX_POLL_FAILS) {
                failPolling(t("pollNetworkFailed"), false);
                return;
              }
              scheduleStatusPoll(gen, 2500, nextFails);
            });
        }, delayMs);
      }

      function scheduleQrPoll(gen, delayMs, fails) {
        qrTimer = setTimeout(function () {
          if (gen !== activeGen || !activeFlow) return;
          fetch("./qr-status?flow=" + activeFlow, { cache: "no-store", credentials: "same-origin", redirect: "error", signal: AbortSignal.timeout(30000) })
            .then(function (r) {
              if (gen !== activeGen) return null;
              if (r.status === 401 || r.status === 403 || r.status === 404 || r.status === 410) {
                failPolling(t("qrExpiredGone"), r.status === 401 || r.status === 403);
                return null;
              }
              if (!r.ok) {
                var nextFails = fails + 1;
                if (nextFails >= MAX_POLL_FAILS) {
                  failPolling(t("pollNetworkFailed") + " (HTTP " + r.status + ")", false);
                  return null;
                }
                scheduleQrPoll(gen, 2000, nextFails);
                return null;
              }
              return r.json().then(function (body) {
                if (!body || typeof body.status !== "string") throw new Error("Invalid status");
                return body;
              });
            })
            .then(function (d) {
              if (!d || gen !== activeGen) return;
              if (d.status === "error") return failPolling(t("qrExpiredGone"), false);
              if (d.status === "success") return; // CPA must confirm that the credential was saved.
              if (d.status !== "pending" && d.status !== "scanned") throw new Error("Invalid QR status");
              if (typeof d.qr_version === "number" && d.qr_version !== activeQrVer) {
                activeQrVer = d.qr_version;
                showQR(gen, activeQrVer);
              }
              if (d.status === "scanned") {
                setStatus(lang === "zh" ? (d.message || t("scanned")) : t("scanned"), "");
              } else if (d.status === "pending" && d.message && lang === "zh") {
                setStatus(d.message, "");
              }
              scheduleQrPoll(gen, 1500, 0);
            })
            .catch(function () {
              if (gen !== activeGen) return;
              var nextFails = fails + 1;
              if (nextFails >= MAX_POLL_FAILS) {
                failPolling(t("pollNetworkFailed"), false);
                return;
              }
              scheduleQrPoll(gen, 2000, nextFails);
            });
        }, delayMs);
      }

      keyInput.addEventListener("keydown", function (e) {
        if (e.key === "Enter") {
          e.preventDefault();
          startSignIn();
        }
      });
      useKeyBtn.addEventListener("click", function () {
        startSignIn();
      });
      startBtn.addEventListener("click", startSignIn);
      cancelBtn.addEventListener("click", function () {
        stopActive(true);
        phase = "idle";
        hasQR = false;
        qrWrap.classList.add("hidden");
        startBtn.disabled = false;
        startBtn.textContent = t("start");
        setStatus(t("cancelled"), "muted");
      });
      window.addEventListener("pagehide", clearTimers);

      syncHostContext();
      try {
        if (window.parent && window.parent !== window && window.parent.document && window.parent.document.documentElement) {
          new MutationObserver(syncHostContext).observe(window.parent.document.documentElement, {
            attributes: true,
            attributeFilter: ["data-theme", "lang"]
          });
        }
      } catch (e) {}
    })();
  </script>
</body>
</html>`

func serveQRPage(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	flowID, ok := validFlowParam(req)
	if !ok {
		return passiveNotFound()
	}
	snap, found := snapshotFlow(flowID)
	if !found {
		return passiveNotFound()
	}
	doc := renderQRPageHTML(flowID, snap)
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusOK,
		Headers: http.Header{
			"Content-Type":            {"text/html; charset=utf-8"},
			"Cache-Control":           {"no-store"},
			"X-Content-Type-Options":  {"nosniff"},
			"Content-Security-Policy": {"default-src 'none'; img-src 'self' data:; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'"},
		},
		Body: []byte(doc),
	}
}

// renderQRPageHTML produces a self-contained QR login document. Relative paths
// (./doubaowork.png, ./qr-image, ./qr-status) ensure the page works directly on
// CPA, through OMC's /api/v1/plugin-host proxy, and behind subpath proxies, and
// the script avoids location.pathname so OMC's HTML host shim passes cleanly.
func renderQRPageHTML(flowID string, snap flowSnapshot) string {
	escapedFlow := html.EscapeString(flowID)
	initialMsg := html.EscapeString(firstNonEmpty(snap.Message, "请使用豆包 App 扫码登录 / Scan with the Doubao app"))
	return fmt.Sprintf(`<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Doubao Work 登录</title>
  <style>
    :root { color-scheme: light dark; --bg:#f5f7fb; --card:#ffffff; --text:#111827; --muted:#6b7280; --border:#e5e7eb; --accent:#2563eb; --ok:#16a34a; --err:#dc2626; }
    @media (prefers-color-scheme: dark) { :root { --bg:#0f172a; --card:#1e293b; --text:#f8fafc; --muted:#94a3b8; --border:#334155; --accent:#60a5fa; --ok:#4ade80; --err:#f87171; } }
    * { box-sizing: border-box; }
    body { margin: 0; min-height: 100vh; display: grid; place-items: center; padding: 24px; background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "PingFang SC", "Microsoft YaHei", sans-serif; }
    .card { width: 100%%; max-width: 380px; background: var(--card); border: 1px solid var(--border); border-radius: 20px; padding: 28px 24px; text-align: center; box-shadow: 0 12px 32px rgba(15,23,42,.08); }
    .brand { display: flex; align-items: center; justify-content: center; gap: 10px; margin-bottom: 8px; }
    .brand img { width: 32px; height: 32px; border-radius: 8px; }
    .brand h1 { font-size: 18px; margin: 0; font-weight: 600; }
    .sub { margin: 0 0 18px; color: var(--muted); font-size: 13px; line-height: 1.5; }
    .qr-box { width: 248px; height: 248px; margin: 0 auto 16px; padding: 12px; border-radius: 16px; background: #ffffff; border: 1px solid var(--border); display: flex; align-items: center; justify-content: center; }
    .qr-box img { width: 224px; height: 224px; display: block; border-radius: 8px; }
    .status { font-size: 14px; font-weight: 500; min-height: 22px; margin: 0 0 8px; color: var(--accent); }
    .status.ok { color: var(--ok); }
    .status.err { color: var(--err); }
    .hint { font-size: 12px; color: var(--muted); margin: 0; line-height: 1.5; }
  </style>
</head>
<body>
  <main class="card">
    <div class="brand">
      <img src="./doubaowork.png" alt="Doubao Work">
      <h1>豆包工作 · Doubao Work</h1>
    </div>
    <p class="sub">打开手机「豆包」App 扫一扫二维码确认登录</p>
    <div class="qr-box">
      <img id="qr" src="./qr-image?flow=%s&amp;v=%d" alt="Doubao Work Login QR Code">
    </div>
    <p id="status" class="status">%s</p>
    <p class="hint">二维码每分钟自动刷新；扫码确认后可关闭此窗口并返回控制台。</p>
  </main>
  <script>
    (function () {
      var flow = %q;
      var ver = %d;
      var qrEl = document.getElementById("qr");
      var stEl = document.getElementById("status");
      var stopped = false;
      function update(text, cls) {
        stEl.textContent = text;
        stEl.className = "status" + (cls ? " " + cls : "");
      }
      function tick() {
        if (stopped) return;
        fetch("./qr-status?flow=" + encodeURIComponent(flow), { cache: "no-store", credentials: "same-origin" })
          .then(function (r) {
            if (!r.ok) {
              stopped = true;
              update("登录会话已结束或已过期，请返回控制台重新发起。", "err");
              return null;
            }
            return r.json();
          })
          .then(function (d) {
            if (!d) return;
            if (typeof d.qr_version === "number" && d.qr_version !== ver) {
              ver = d.qr_version;
              qrEl.src = "./qr-image?flow=" + encodeURIComponent(flow) + "&v=" + ver;
            }
            if (d.status === "scanned") {
              update(d.message || "已扫码，请在手机豆包 App 中点击确认登录…", "");
            } else if (d.status === "success") {
              stopped = true;
              update("登录成功！请返回控制台。", "ok");
            } else if (d.status === "error") {
              stopped = true;
              update(d.message || "登录失败或已取消，请重新发起。", "err");
            } else {
              update(d.message || "等待扫码…", "");
            }
          })
          .catch(function () {});
        if (!stopped) setTimeout(tick, 1500);
      }
      setTimeout(tick, 1500);
    })();
  </script>
</body>
</html>`, escapedFlow, snap.QRVersion, initialMsg, flowID, snap.QRVersion)
}
