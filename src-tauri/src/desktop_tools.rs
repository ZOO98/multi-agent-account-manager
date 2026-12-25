use crate::storage::ComputerUseSettings;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use tokio::sync::oneshot;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopQueueStatus {
  pub busy: bool,
  pub active_tool: Option<String>,
  pub active_caller: Option<String>,
  pub waiting_count: usize,
}

pub fn needs_global_queue(tool_name: &str, settings: &ComputerUseSettings) -> bool {
  match tool_name {
    "desktop_mouse"
    | "desktop_keyboard"
    | "desktop_screenshot"
    | "desktop_ui_tree"
    | "desktop_clipboard"
    | "desktop_open" => true,
    "desktop_shell" | "desktop_file" => settings.serialize_shell_and_file,
    _ => false,
  }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopPermissionStatus {
  pub screen_recording: bool,
  pub accessibility: bool,
  pub platform: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopControlProgress {
  pub active: bool,
  pub step: u8,
  pub max_steps: u8,
  pub action: String,
  pub target_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesktopToolRisk {
  ReadOnly,
  Gui,
  HighRisk,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct DesktopToolOutput {
  pub text: String,
  pub screenshot_jpeg_b64: Option<String>,
  pub outbound_file: Option<(String, Option<String>)>,
}

static DESKTOP_STOP_FLAG: AtomicBool = AtomicBool::new(false);
static DESKTOP_APPROVAL_WAITERS: OnceLock<Mutex<HashMap<String, oneshot::Sender<String>>>> =
  OnceLock::new();

fn approval_waiters() -> &'static Mutex<HashMap<String, oneshot::Sender<String>>> {
  DESKTOP_APPROVAL_WAITERS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn reset_emergency_stop() {
  DESKTOP_STOP_FLAG.store(false, Ordering::SeqCst);
}

pub fn trigger_emergency_stop() {
  DESKTOP_STOP_FLAG.store(true, Ordering::SeqCst);
  cancel_all_pending_desktop_approvals();
}

pub fn is_emergency_stopped() -> bool {
  DESKTOP_STOP_FLAG.load(Ordering::SeqCst)
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn register_approval_waiter(approval_id: String) -> oneshot::Receiver<String> {
  let (tx, rx) = oneshot::channel();
  if let Ok(mut map) = approval_waiters().lock() {
    map.insert(approval_id, tx);
  }
  rx
}

pub fn resolve_pending_desktop_approval(approval_id: &str, decision: &str) -> bool {
  let sender = approval_waiters()
    .lock()
    .ok()
    .and_then(|mut map| map.remove(approval_id));
  if let Some(tx) = sender {
    let _ = tx.send(decision.to_string());
    true
  } else {
    false
  }
}

#[derive(Debug, Clone, Default)]
#[cfg_attr(not(desktop), allow(dead_code))]
struct DesktopChatSession {
  step: u8,
  allow_gui: bool,
  allow_high_risk: bool,
}

static CHAT_DESKTOP_SESSIONS: OnceLock<Mutex<HashMap<String, DesktopChatSession>>> =
  OnceLock::new();
static GROUP_DESKTOP_FOLLOWUP_ATTACHMENTS: OnceLock<
  Mutex<HashMap<String, Vec<crate::protocol_client::DirectUploadAttachment>>>,
> = OnceLock::new();

fn chat_sessions() -> &'static Mutex<HashMap<String, DesktopChatSession>> {
  CHAT_DESKTOP_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn group_followup_attachments(
) -> &'static Mutex<HashMap<String, Vec<crate::protocol_client::DirectUploadAttachment>>> {
  GROUP_DESKTOP_FOLLOWUP_ATTACHMENTS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn reset_chat_desktop_session(chat_key: &str) {
  reset_emergency_stop();
  if let Ok(mut map) = chat_sessions().lock() {
    map.insert(chat_key.to_string(), DesktopChatSession::default());
  }
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn next_chat_desktop_step(chat_key: &str, max_steps: u8) -> Option<u8> {
  let mut map = chat_sessions().lock().ok()?;
  let entry = map.entry(chat_key.to_string()).or_default();
  if max_steps == 0 {
    entry.step = entry.step.saturating_add(1);
    return Some(entry.step);
  }
  let cap = max_steps.clamp(1, 100);
  if entry.step >= cap {
    return None;
  }
  entry.step += 1;
  Some(entry.step)
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn get_chat_desktop_session_allows(chat_key: &str) -> (bool, bool) {
  chat_sessions()
    .lock()
    .ok()
    .and_then(|map| map.get(chat_key).map(|s| (s.allow_gui, s.allow_high_risk)))
    .unwrap_or((false, false))
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn set_chat_desktop_session_allow(chat_key: &str, high_risk: bool) {
  if let Ok(mut map) = chat_sessions().lock() {
    let entry = map.entry(chat_key.to_string()).or_default();
    if high_risk {
      entry.allow_high_risk = true;
    } else {
      entry.allow_gui = true;
    }
  }
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn push_group_followup_attachments(
  msg_id: String,
  atts: Vec<crate::protocol_client::DirectUploadAttachment>,
) {
  if atts.is_empty() {
    return;
  }
  if let Ok(mut map) = group_followup_attachments().lock() {
    if map.len() > 64 {
      map.clear();
    }
    map.insert(msg_id, atts);
  }
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn take_group_followup_attachments(
  msg_id: &str,
) -> Vec<crate::protocol_client::DirectUploadAttachment> {
  group_followup_attachments()
    .lock()
    .ok()
    .and_then(|mut map| map.remove(msg_id))
    .unwrap_or_default()
}

#[derive(Debug, Clone)]
#[cfg_attr(not(desktop), allow(dead_code))]
pub struct ParsedDesktopAction {
  pub tool: String,
  pub args: Value,
  pub target: Option<String>,
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn build_desktop_control_prompt_with_hosts(
  local_os: Option<&str>,
  remote_hosts: &[(String, String, String)],
) -> String {
  let host_os_label = local_os.or_else(|| {
    remote_hosts
      .first()
      .map(|(_, _, p)| p.as_str())
  }).unwrap_or("macOS / Windows");
  let mut host_lines: Vec<String> = Vec::new();
  if let Some(os) = local_os {
    host_lines.push(format!("- 本机（{os}）：默认不传 target 即控制本机"));
  }
  for (dev_id, dev_name, plat) in remote_hosts {
    host_lines.push(format!("- {dev_name}（{plat}，target=\"{dev_id}\"）"));
  }
  let host_section = if host_lines.is_empty() {
    format!("当前可用电脑：{host_os_label}。")
  } else {
    format!(
      "当前可操控的在线电脑设备：\n{}\n\
      说明：跨设备操作时在 JSON 中传入 \"target\"（可填设备 ID、设备名或 macOS/Windows）；仅有一台可用电脑时可省略 \"target\"。",
      host_lines.join("\n")
    )
  };
  format!(
    "[电脑控制协议]\n\
{host_section}\n\
重要：严禁只口头回复「我来看看/我来查一下」就结束！只要用户要求查看或操作电脑，必须在本次回复中直接输出 ```diehao-desktop 代码块，否则叠号不会执行任何工具。\n\
查看目录或读写文件优先使用 desktop_file，仅在必要时使用与目标系统匹配的 desktop_shell。\n\
你已连接用户授权的「叠号桌面控制器」，仅当用户明确要求查看或操作电脑时使用。如需调用工具，请在回复中输出一个或多个 ```diehao-desktop 代码块（每块内为 JSON，支持对象或对象数组），系统会自动执行并把结果/截图回传给你继续完成任务；普通问答请勿输出该代码块。\n\
非侵入优先原则：\n\
- 能用后台工具（desktop_file、desktop_shell / CLI / AppleScript、desktop_clipboard、desktop_send_file）完成时，优先后台完成，尽量不抢占用户当前窗口焦点、鼠标和键盘。\n\
- 严禁通过截屏、鼠标或键盘去操作「叠号」自身聊天窗口！需要将电脑文件/图片发回当前对话（或手机端）时，直接调用 desktop_send_file(path=\"...\")。\n\
- 仅在目标应用无后台/CLI 接口时才调用 desktop_open / desktop_mouse / desktop_keyboard，尽量用最少的快捷键步骤完成操作。\n\
发送附件/图片说明：\n\
- 用户的当前消息即明确指令（无需因截图中出现叠号聊天窗口而二次索要确认）。若消息附带 [本地附件文件路径]，表示用户发送的图片/文件已保存在这些绝对路径。\n\
- 向微信/聊天软件发送图片时：先调用 desktop_clipboard(action=\"write_image\", path=\"本地图片路径\") 将图片写入系统剪贴板，再用 desktop_open 打开应用并用快捷键（如 cmd+f 搜索联系人并回车）进入目标会话，最后粘贴（cmd+v / ctrl+v）并回车发送。\n\
格式：\n\
```diehao-desktop\n\
{{\"tool\":\"工具名\",\"target\":\"可选目标设备名或ID\",\"args\":{{参数}}}}\n\
```\n\
可用工具（屏幕坐标统一使用 0..1000 归一化坐标）：\n\
- desktop_ui_tree: {{\"max_nodes\":60}} — 读取前台窗口控件树与精确坐标（定位按钮前优先用它）\n\
- desktop_screenshot: {{\"display_index\":0}} — 截取当前屏幕画面\n\
- desktop_mouse: {{\"action\":\"move|click|double_click|right_click|drag|scroll\",\"x\":500,\"y\":500,\"to_x\":0,\"to_y\":0,\"delta\":3}}\n\
- desktop_keyboard: {{\"action\":\"type|hotkey\",\"text\":\"...\",\"keys\":[\"cmd\",\"c\"]}}\n\
- desktop_clipboard: {{\"action\":\"read|write|write_image\",\"text\":\"...\",\"path\":\"/abs/image.png\"}}\n\
- desktop_open: {{\"target\":\"应用名、文件路径或 https:// 链接\"}}\n\
- desktop_file: {{\"action\":\"list|read|write\",\"path\":\"~/Desktop\",\"content\":\"...\"}}\n\
- desktop_send_file: {{\"path\":\"/abs/file.zip\",\"name\":\"可选显示名\"}} — 将目标电脑上的本地文件/图片直接回传到当前聊天（远程时自动加密同步至手机）\n\
- desktop_shell: {{\"command\":\"...\",\"workdir\":\"...\",\"timeout_secs\":30}}（Windows 上已直接运行 UTF-8 PowerShell，直接写 PowerShell 命令即可，切勿再外包一层 powershell -Command）\n\
- desktop_browser: {{\"action\":\"fetch|search\",\"url\":\"https://...\",\"query\":\"...\",\"render_js\":false}} — 后台检索网页或抓取页面正文，不抢占用户前台浏览器焦点（查网页优先使用此工具）"
  )
}

#[allow(dead_code)]
pub fn build_desktop_control_prompt() -> String {
  let os_label = if cfg!(target_os = "macos") {
    "macOS"
  } else if cfg!(target_os = "windows") {
    "Windows"
  } else {
    "Linux"
  };
  build_desktop_control_prompt_with_hosts(Some(os_label), &[])
}

pub fn build_webview_desktop_bridge_js(
  local_os: Option<&str>,
  remote_hosts: &[(String, String, String)],
  is_desktop: bool,
) -> String {
  let mut host_items: Vec<Value> = Vec::new();
  if let Some(os) = local_os {
    host_items.push(json!({ "id": "__local__", "name": "本机", "platform": os }));
  }
  for (id, name, plat) in remote_hosts {
    host_items.push(json!({ "id": id, "name": name, "platform": plat }));
  }
  let hosts_json = serde_json::to_string(&host_items).unwrap_or_else(|_| "[]".to_string());
  let protocol_hint = build_desktop_control_prompt_with_hosts(local_os, remote_hosts);
  let protocol_json = serde_json::to_string(&protocol_hint).unwrap_or_else(|_| "\"\"".to_string());
  let desktop_flag = if is_desktop { "true" } else { "false" };
  format!(
    r#"(function() {{
  try {{
    var isTopFrame = false;
    try {{
      isTopFrame = (window.self === window.top) && (window.parent === window) && !window.frameElement;
    }} catch (_) {{
      isTopFrame = false;
    }}
    if (!isTopFrame) return;
    var pageProto = '';
    try {{ pageProto = String(window.location && window.location.protocol || '').toLowerCase(); }} catch (_) {{}}
    if (pageProto !== 'http:' && pageProto !== 'https:') return;
    var hosts = {hosts_json};
    var protocolHint = {protocol_json};
    var isDesktop = {desktop_flag};
    window.__diehaoDesktopHosts = hosts;
    window.__diehaoDesktopProtocolHint = protocolHint;
    if (window.__diehaoUpdateHosts) {{
      window.__diehaoUpdateHosts(hosts, protocolHint);
      return;
    }}

    var TOOL_RE = /^desktop_(ui_tree|screenshot|mouse|keyboard|clipboard|open|file|send_file|shell|browser)$/i;
    var READ_ONLY_TOOLS = new Set(['desktop_ui_tree', 'desktop_screenshot', 'desktop_browser']);
    var RESULT_MARKERS = ['[本机桌面控制执行结果]', '[远程电脑执行结果]'];
    var pendingRequests = new Map();
    var processedEls = new WeakSet();
    var baselineEls = new WeakSet();
    var blockTimers = new WeakMap();
    var executedFingerprints = new Set();
    var inFlightJson = new Set();
    var lastExecAtByJson = new Map();
    var lastHref = String(window.location && window.location.href || '');
    var baselineUntil = Date.now() + 2500;
    var loadedStorageKey = '';
    var reqSeq = 0;

    function getStorageKey() {{
      var p = '';
      try {{ p = String(window.location && window.location.pathname || ''); }} catch (_) {{}}
      return '__dh_desktop_exec_v1:' + p;
    }}

    function loadPersistedFingerprints() {{
      var key = getStorageKey();
      if (key === loadedStorageKey) return;
      loadedStorageKey = key;
      try {{
        var raw = window.sessionStorage && window.sessionStorage.getItem(key);
        if (!raw) return;
        var list = JSON.parse(raw);
        if (Array.isArray(list)) {{
          for (var i = 0; i < list.length; i++) {{
            if (typeof list[i] === 'string' && list[i]) executedFingerprints.add(list[i]);
          }}
        }}
      }} catch (_) {{}}
    }}

    function persistFingerprints() {{
      var key = getStorageKey();
      try {{
        if (!window.sessionStorage) return;
        var arr = Array.from(executedFingerprints);
        if (arr.length > 200) arr = arr.slice(arr.length - 200);
        window.sessionStorage.setItem(key, JSON.stringify(arr));
      }} catch (_) {{}}
    }}

    function markFingerprintExecuted(fp) {{
      if (!fp) return;
      loadPersistedFingerprints();
      executedFingerprints.add(fp);
      persistFingerprints();
    }}

    function syncRouteBaseline() {{
      var curHref = '';
      try {{ curHref = String(window.location && window.location.href || ''); }} catch (_) {{}}
      if (curHref && curHref !== lastHref) {{
        lastHref = curHref;
        baselineUntil = Date.now() + 2500;
      }}
      loadPersistedFingerprints();
    }}

    function findMessageAnchor(el) {{
      var cur = el ? el.parentElement : null;
      var msgBox = null;
      while (cur && cur !== document.body && cur !== document.documentElement) {{
        var mid = (cur.getAttribute && (
          cur.getAttribute('data-message-id') ||
          cur.getAttribute('data-msg-id') ||
          cur.getAttribute('data-turn-id') ||
          cur.getAttribute('data-id')
        )) || '';
        if (mid) return 'id:' + mid;
        if (!msgBox && cur.id && !/^dh_/.test(cur.id)) return 'domid:' + cur.id;
        var cls = typeof cur.className === 'string' ? cur.className : '';
        if (!msgBox && (/message|turn|chat-item|bubble|assistant|prose|markdown/i.test(cls) || cur.tagName === 'ARTICLE')) {{
          msgBox = cur;
        }}
        cur = cur.parentElement;
      }}
      var scope = msgBox || (el ? el.parentElement : null);
      if (scope) {{
        try {{
          var clone = scope.cloneNode(true);
          var rm = clone.querySelectorAll('pre, code, [data-dh-desktop-card], [data-dh-pill], button');
          for (var i = 0; i < rm.length; i++) rm[i].remove();
          var txt = (clone.textContent || '').replace(/\s+/g, ' ').trim().slice(0, 120);
          if (txt) return 'txt:' + txt;
        }} catch (_) {{}}
      }}
      return 'root';
    }}

    function computeFingerprint(el, rawJson) {{
      var path = '';
      try {{ path = String(window.location && window.location.pathname || ''); }} catch (_) {{}}
      return path + '|' + findMessageAnchor(el) + '|' + rawJson;
    }}

    function hasBridgeResultAfter(el) {{
      if (!el || !document.body || typeof document.createTreeWalker !== 'function') return false;
      try {{
        var walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT, null);
        var node;
        while ((node = walker.nextNode())) {{
          var val = node.nodeValue;
          if (!val) continue;
          var hit = false;
          for (var i = 0; i < RESULT_MARKERS.length; i++) {{
            if (val.indexOf(RESULT_MARKERS[i]) !== -1) {{ hit = true; break; }}
          }}
          if (!hit) continue;
          var parentEl = node.parentElement;
          if (!parentEl || isEditable(parentEl)) continue;
          if (parentEl.closest && parentEl.closest('[data-dh-desktop-card], [data-dh-pill]')) continue;
          if (el.compareDocumentPosition(parentEl) & Node.DOCUMENT_POSITION_FOLLOWING) {{
            return true;
          }}
        }}
      }} catch (_) {{}}
      return false;
    }}

    loadPersistedFingerprints();

    function isEditable(el) {{
      return !!(el && el.closest && el.closest('textarea, input, [contenteditable="true"]'));
    }}

    function extractPayload(el) {{
      if (!el || isEditable(el)) return null;
      var txt = (el.innerText || el.textContent || '').trim();
      if (!txt || txt.length > 20000) return null;
      txt = txt.replace(/^(diehao[-_]desktop|jsonc?|javascript|txt)\s*\n+/i, '').trim();
      var startIdx = -1;
      for (var i = 0; i < txt.length; i++) {{
        var ch = txt[i];
        if (ch === '{{' || ch === '[') {{
          startIdx = i;
          break;
        }}
      }}
      if (startIdx < 0) return null;
      var candidate = txt.slice(startIdx).trim();
      try {{
        var parsed = JSON.parse(candidate);
        var arr = Array.isArray(parsed) ? parsed : [parsed];
        if (!arr.length || arr.length > 6) return null;
        for (var j = 0; j < arr.length; j++) {{
          var item = arr[j];
          if (!item || typeof item !== 'object') return null;
          var tool = String(item.tool || item.name || '').trim();
          if (!TOOL_RE.test(tool)) return null;
        }}
        return {{ rawJson: candidate, items: arr }};
      }} catch (_) {{
        return null;
      }}
    }}

    function isReadOnlyBatch(items) {{
      for (var i = 0; i < items.length; i++) {{
        var tool = String(items[i].tool || items[i].name || '').trim().toLowerCase();
        var args = items[i].args || items[i].arguments || {{}};
        if (READ_ONLY_TOOLS.has(tool)) continue;
        if (tool === 'desktop_file' && String(args.action || 'read').toLowerCase() !== 'write') continue;
        if (tool === 'desktop_clipboard' && String(args.action || 'read').toLowerCase() === 'read') continue;
        return false;
      }}
      return true;
    }}

    function formatBatchSummary(items) {{
      return items.map(function(it) {{
        var t = String(it.tool || it.name || '').trim();
        var a = (it.args && typeof it.args === 'object')
          ? it.args
          : ((it.arguments && typeof it.arguments === 'object') ? it.arguments : it);
        var tgt = it.target || it.device || it.host ? (' @ ' + (it.target || it.device || it.host)) : '';
        if (t === 'desktop_shell') return t + tgt + ': ' + String(a.command || '').slice(0, 60);
        if (t === 'desktop_file' || t === 'desktop_send_file') return t + tgt + ': ' + String(a.path || '');
        return t + tgt;
      }}).join('；');
    }}

    function toUrlSafeB64(str) {{
      var utf8 = unescape(encodeURIComponent(str));
      return btoa(utf8).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
    }}

    function postToNative(requestId, rawJson, approved) {{
      if (isDesktop) {{
        try {{
          var url = 'diehao-desktop://action?id=' + encodeURIComponent(requestId)
            + '&approved=' + (approved ? '1' : '0')
            + '&payload=' + encodeURIComponent(toUrlSafeB64(rawJson));
          window.location.href = url;
          return true;
        }} catch (_) {{}}
      }}
      var payloadStr = JSON.stringify({{
        requestId: requestId,
        rawJson: rawJson,
        approved: !!approved
      }});
      if (window.webkit && window.webkit.messageHandlers && window.webkit.messageHandlers.diehaoDesktop) {{
        window.webkit.messageHandlers.diehaoDesktop.postMessage(payloadStr);
        return true;
      }}
      if (window.__diehaoDesktop && typeof window.__diehaoDesktop.postAction === 'function') {{
        window.__diehaoDesktop.postAction(requestId, rawJson, !!approved);
        return true;
      }}
      return false;
    }}

    function ensureCardHost(anchorEl) {{
      var wrap = anchorEl.closest('pre') || anchorEl;
      if (wrap._dhCard && wrap._dhCard.isConnected) return wrap._dhCard;
      var card = document.createElement('div');
      card.setAttribute('data-dh-desktop-card', '1');
      card.style.cssText = 'margin:6px 0 8px 0;padding:8px 10px;border-radius:10px;border:1px solid rgba(59,130,246,0.35);background:rgba(239,246,255,0.92);color:#1e293b;font-size:12px;line-height:1.45;font-family:-apple-system,BlinkMacSystemFont,sans-serif;';
      if (wrap.parentNode) {{
        wrap.parentNode.insertBefore(card, wrap.nextSibling);
      }}
      wrap._dhCard = card;
      return card;
    }}

    function triggerExecute(el, info, approved, isManual) {{
      var fp = computeFingerprint(el, info.rawJson);
      if (!isManual) {{
        if (hasBridgeResultAfter(el) || executedFingerprints.has(fp) || inFlightJson.has(info.rawJson)) {{
          renderManualOrApproval(el, info, true);
          return;
        }}
        var prevAt = lastExecAtByJson.get(info.rawJson) || 0;
        if (prevAt > 0 && Date.now() - prevAt < 15000) {{
          renderManualOrApproval(el, info, true);
          return;
        }}
      }}
      markFingerprintExecuted(fp);
      inFlightJson.add(info.rawJson);
      lastExecAtByJson.set(info.rawJson, Date.now());
      var reqId = 'dh_' + Date.now() + '_' + (++reqSeq);
      var card = ensureCardHost(el);
      card.innerHTML = '';
      var span = document.createElement('span');
      span.textContent = (isDesktop ? '💻 正在本机执行：' : '💻 正在远程电脑执行：') + formatBatchSummary(info.items) + ' …';
      card.appendChild(span);
      pendingRequests.set(reqId, {{ el: el, card: card, info: info, fp: fp }});
      if (!postToNative(reqId, info.rawJson, approved)) {{
        pendingRequests.delete(reqId);
        inFlightJson.delete(info.rawJson);
        card.textContent = '❌ 无法连接叠号原生控制桥';
      }}
    }}

    function renderManualOrApproval(el, info, isBaseline) {{
      var card = ensureCardHost(el);
      card.innerHTML = '';
      var label = document.createElement('div');
      label.style.cssText = 'font-weight:600;margin-bottom:6px;word-break:break-word;';
      label.textContent = (isBaseline ? '💻 电脑操作指令：' : '⚠️ 需确认在电脑执行：') + formatBatchSummary(info.items);
      card.appendChild(label);
      var row = document.createElement('div');
      row.style.cssText = 'display:flex;gap:8px;flex-wrap:wrap;';
      var btnOk = document.createElement('button');
      btnOk.type = 'button';
      btnOk.textContent = isBaseline ? '在电脑上执行' : '允许执行';
      btnOk.style.cssText = 'padding:5px 10px;border:none;border-radius:7px;background:#2563eb;color:#fff;font-size:12px;font-weight:600;cursor:pointer;';
      btnOk.onclick = function() {{
        triggerExecute(el, info, true, true);
      }};
      var btnCancel = document.createElement('button');
      btnCancel.type = 'button';
      btnCancel.textContent = '忽略';
      btnCancel.style.cssText = 'padding:5px 10px;border:1px solid #cbd5e1;border-radius:7px;background:#fff;color:#475569;font-size:12px;cursor:pointer;';
      btnCancel.onclick = function() {{
        card.textContent = '已忽略该电脑指令';
      }};
      row.appendChild(btnOk);
      row.appendChild(btnCancel);
      card.appendChild(row);
    }}

    function handleBlock(el, isInitialScan) {{
      if (!window.__diehaoDesktopHosts || !window.__diehaoDesktopHosts.length) return;
      syncRouteBaseline();
      if (processedEls.has(el)) return;
      var info = extractPayload(el);
      if (!info) return;
      var fp = computeFingerprint(el, info.rawJson);
      if (isInitialScan || baselineEls.has(el) || Date.now() < baselineUntil || hasBridgeResultAfter(el) || executedFingerprints.has(fp)) {{
        baselineEls.add(el);
        processedEls.add(el);
        markFingerprintExecuted(fp);
        renderManualOrApproval(el, info, true);
        return;
      }}
      if (blockTimers.has(el)) {{
        clearTimeout(blockTimers.get(el));
      }}
      var timer = setTimeout(function() {{
        blockTimers.delete(el);
        if (processedEls.has(el) || !el.isConnected) return;
        syncRouteBaseline();
        var latest = extractPayload(el);
        if (!latest) return;
        var latestFp = computeFingerprint(el, latest.rawJson);
        if (Date.now() < baselineUntil || hasBridgeResultAfter(el) || executedFingerprints.has(latestFp)) {{
          baselineEls.add(el);
          processedEls.add(el);
          markFingerprintExecuted(latestFp);
          renderManualOrApproval(el, latest, true);
          return;
        }}
        processedEls.add(el);
        if (isDesktop || isReadOnlyBatch(latest.items)) {{
          triggerExecute(el, latest, isDesktop ? true : false, false);
        }} else {{
          renderManualOrApproval(el, latest, false);
        }}
      }}, isDesktop ? 650 : 900);
      blockTimers.set(el, timer);
    }}

    function scanAll(isInitial) {{
      var nodes = document.querySelectorAll('pre, code');
      for (var i = 0; i < nodes.length; i++) {{
        var n = nodes[i];
        if (n.tagName === 'CODE' && n.closest('pre')) continue;
        handleBlock(n, isInitial);
      }}
    }}

    function findChatInput() {{
      var cands = Array.from(document.querySelectorAll('textarea, [contenteditable="true"], input[type="text"], input:not([type])'));
      var best = null;
      var bestTop = -1;
      for (var i = 0; i < cands.length; i++) {{
        var el = cands[i];
        if (el.disabled || el.readOnly) continue;
        var rect = el.getBoundingClientRect();
        if (rect.width < 80 || rect.height < 18 || rect.bottom <= 0) continue;
        if (rect.top >= bestTop) {{
          bestTop = rect.top;
          best = el;
        }}
      }}
      return best;
    }}

    function fillInputElement(el, text) {{
      if (!el) return false;
      try {{
        el.focus();
        if (el.tagName === 'TEXTAREA' || el.tagName === 'INPUT') {{
          var proto = el.tagName === 'TEXTAREA' ? window.HTMLTextAreaElement.prototype : window.HTMLInputElement.prototype;
          var setter = Object.getOwnPropertyDescriptor(proto, 'value');
          if (setter && setter.set) {{
            setter.set.call(el, text);
          }} else {{
            el.value = text;
          }}
          el.dispatchEvent(new Event('input', {{ bubbles: true }}));
          el.dispatchEvent(new Event('change', {{ bubbles: true }}));
          return true;
        }}
        if (el.isContentEditable) {{
          el.textContent = '';
          try {{
            document.execCommand('insertText', false, text);
          }} catch (_) {{
            el.textContent = text;
          }}
          el.dispatchEvent(new InputEvent('input', {{ bubbles: true, data: text, inputType: 'insertText' }}));
          return true;
        }}
      }} catch (_) {{}}
      return false;
    }}

    function findSendButton(inputEl) {{
      var root = (inputEl && inputEl.closest('form')) || (inputEl && inputEl.parentElement && inputEl.parentElement.parentElement) || document.body;
      var btns = Array.from(root.querySelectorAll('button, [role="button"]'));
      for (var i = btns.length - 1; i >= 0; i--) {{
        var b = btns[i];
        if (b.disabled || b.getAttribute('aria-disabled') === 'true') continue;
        if (b.closest('[data-dh-desktop-card]') || b.closest('[data-dh-pill]')) continue;
        var rect = b.getBoundingClientRect();
        if (rect.width < 16 || rect.height < 16) continue;
        var hint = ((b.getAttribute('aria-label') || '') + ' ' + (b.getAttribute('title') || '') + ' ' + (b.textContent || '')).toLowerCase();
        if (b.type === 'submit' || /send|submit|发送|确认/.test(hint)) return b;
      }}
      var inRect = inputEl ? inputEl.getBoundingClientRect() : null;
      if (inRect) {{
        for (var j = btns.length - 1; j >= 0; j--) {{
          var c = btns[j];
          if (c.disabled || c.closest('[data-dh-desktop-card]') || c.closest('[data-dh-pill]')) continue;
          var r = c.getBoundingClientRect();
          if (r.width >= 20 && r.height >= 20 && r.left >= inRect.left && Math.abs(r.top - inRect.top) < 100 && c.querySelector('svg')) {{
            return c;
          }}
        }}
      }}
      return null;
    }}

    function fillAndSubmitReply(text) {{
      var inp = findChatInput();
      if (!inp || !fillInputElement(inp, text)) return false;
      setTimeout(function() {{
        var btn = findSendButton(inp);
        if (btn && !btn.disabled) {{
          btn.click();
        }} else {{
          inp.dispatchEvent(new KeyboardEvent('keydown', {{ key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true }}));
        }}
      }}, 180);
      return true;
    }}

    window.__diehaoOnDesktopResult = function(requestId, res) {{
      var entry = pendingRequests.get(requestId);
      pendingRequests.delete(requestId);
      if (entry && entry.info && entry.info.rawJson) {{
        inFlightJson.delete(entry.info.rawJson);
        lastExecAtByJson.set(entry.info.rawJson, Date.now());
      }}
      if (res && res.needsApproval && entry && entry.el && entry.info) {{
        renderManualOrApproval(entry.el, entry.info, false);
        return;
      }}
      var summary = (res && res.summaryText) ? String(res.summaryText) : '已执行完成';
      var ok = !!(res && res.ok);
      var hostName = (res && res.hostName) ? String(res.hostName) : (isDesktop ? '本机' : '远程电脑');
      if (entry && entry.card) {{
        var card = entry.card;
        card.innerHTML = '';
        card.style.borderColor = ok ? 'rgba(22,163,74,0.45)' : 'rgba(220,38,38,0.45)';
        card.style.background = ok ? 'rgba(240,253,244,0.95)' : 'rgba(254,242,242,0.95)';
        var head = document.createElement('div');
        head.style.cssText = 'font-weight:600;margin-bottom:4px;';
        head.textContent = ok ? ('✓ 已在 ' + hostName + ' 执行') : ('✗ ' + hostName + ' 执行失败');
        card.appendChild(head);
        var pre = document.createElement('pre');
        pre.style.cssText = 'margin:4px 0;padding:6px;border-radius:6px;background:rgba(15,23,42,0.06);white-space:pre-wrap;word-break:break-word;max-height:140px;overflow:auto;font-size:11px;';
        pre.textContent = summary;
        card.appendChild(pre);
        var autoFilled = fillAndSubmitReply(summary);
        var tip = document.createElement('div');
        tip.style.cssText = 'display:flex;gap:8px;align-items:center;margin-top:4px;';
        var statusTxt = document.createElement('span');
        statusTxt.style.cssText = 'font-size:11px;color:#475569;flex:1;';
        statusTxt.textContent = autoFilled ? '已回传给当前对话继续分析' : '未识别到发送按钮，请点右侧按钮填入';
        var fillBtn = document.createElement('button');
        fillBtn.type = 'button';
        fillBtn.textContent = '填入输入框';
        fillBtn.style.cssText = 'padding:3px 8px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;font-size:11px;cursor:pointer;';
        fillBtn.onclick = function() {{ fillInputElement(findChatInput(), summary); }};
        tip.appendChild(statusTxt);
        tip.appendChild(fillBtn);
        card.appendChild(tip);
      }}
    }};

    function ensureBadge() {{
      var olds = document.querySelectorAll('[data-dh-pill]');
      for (var oi = 0; oi < olds.length; oi++) olds[oi].remove();
    }}

    window.__diehaoInjectProtocolHint = function() {{
      var inp = findChatInput();
      if (!inp) return false;
      var curVal = (inp.value || inp.textContent || '').trim();
      var combined = window.__diehaoDesktopProtocolHint + (curVal ? ('\n\n我的指令：' + curVal) : '\n\n请先等待我描述具体要电脑做的事。');
      fillInputElement(inp, combined);
      return true;
    }};

    window.__diehaoUpdateHosts = function(newHosts, newHint) {{
      window.__diehaoDesktopHosts = newHosts || [];
      if (typeof newHint === 'string') window.__diehaoDesktopProtocolHint = newHint;
      ensureBadge();
      scanAll(true);
    }};

    function start() {{
      ensureBadge();
      scanAll(true);
      var pendingBlocks = new Set();
      var flushTimer = null;
      var scheduleBlock = function(el) {{
        if (!el || !el.isConnected) return;
        pendingBlocks.add(el);
        if (flushTimer) return;
        flushTimer = setTimeout(function() {{
          flushTimer = null;
          var list = Array.from(pendingBlocks);
          pendingBlocks.clear();
          for (var i = 0; i < list.length; i++) {{
            if (list[i] && list[i].isConnected) {{
              handleBlock(list[i], false);
            }}
          }}
        }}, 150);
      }};
      var observer = new MutationObserver(function(mutations) {{
        if (!window.__diehaoDesktopHosts || !window.__diehaoDesktopHosts.length) return;
        for (var i = 0; i < mutations.length; i++) {{
          var m = mutations[i];
          if (m.type === 'characterData') {{
            var p = m.target && m.target.parentElement;
            var block = p && p.closest ? p.closest('pre, code') : null;
            if (block) scheduleBlock(block.closest('pre') || block);
          }} else if (m.addedNodes && m.addedNodes.length) {{
            for (var j = 0; j < m.addedNodes.length; j++) {{
              var node = m.addedNodes[j];
              if (node.nodeType !== 1) continue;
              if (node.matches && node.matches('pre, code')) {{
                scheduleBlock(node.closest('pre') || node);
              }}
              var inner = node.querySelectorAll ? node.querySelectorAll('pre, code') : [];
              for (var k = 0; k < inner.length; k++) {{
                if (inner[k].tagName === 'CODE' && inner[k].closest('pre')) continue;
                scheduleBlock(inner[k]);
              }}
            }}
          }}
        }}
      }});
      if (document.body) {{
        observer.observe(document.body, {{ childList: true, subtree: true, characterData: true }});
      }}
    }}

    window.__diehaoDesktopInstalled = true;
    if (document.readyState === 'loading') {{
      document.addEventListener('DOMContentLoaded', start, {{ once: true }});
    }} else {{
      start();
    }}
  }} catch (_) {{}}
}})();"#,
  )
}

#[cfg_attr(desktop, allow(dead_code))]
pub fn build_mobile_webview_desktop_bridge_js(remote_hosts: &[(String, String, String)]) -> String {
  build_webview_desktop_bridge_js(None, remote_hosts, false)
}

fn is_known_desktop_tool(name: &str) -> bool {
  matches!(
    name,
    "desktop_ui_tree"
      | "desktop_screenshot"
      | "desktop_mouse"
      | "desktop_keyboard"
      | "desktop_clipboard"
      | "desktop_open"
      | "desktop_file"
      | "desktop_send_file"
      | "desktop_shell"
      | "desktop_browser"
  )
}

fn push_parsed_desktop_value(val: Value, out: &mut Vec<ParsedDesktopAction>) {
  let items: Vec<Value> = match val {
    Value::Array(arr) => arr,
    other => vec![other],
  };
  for item in items {
    let tool = item
      .get("tool")
      .or_else(|| item.get("name"))
      .and_then(|v| v.as_str())
      .map(str::trim)
      .unwrap_or("")
      .to_string();
    if tool.is_empty() {
      continue;
    }
    let args = match item
      .get("args")
      .or_else(|| item.get("arguments"))
      .filter(|v| v.is_object())
      .cloned()
    {
      Some(obj) => obj,
      None => {
        let mut flat = serde_json::Map::new();
        if let Some(obj) = item.as_object() {
          for (k, v) in obj {
            if !matches!(
              k.as_str(),
              "tool" | "name" | "target" | "device" | "host" | "args" | "arguments"
            ) {
              flat.insert(k.clone(), v.clone());
            }
          }
        }
        Value::Object(flat)
      }
    };
    let target = item
      .get("target")
      .or_else(|| item.get("device"))
      .or_else(|| item.get("host"))
      .and_then(|v| v.as_str())
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .map(str::to_string);
    out.push(ParsedDesktopAction { tool, args, target });
    if out.len() >= 6 {
      break;
    }
  }
}

pub fn parse_desktop_action_json(raw_json: &str) -> Vec<ParsedDesktopAction> {
  let trimmed = raw_json.trim();
  if trimmed.is_empty() {
    return Vec::new();
  }
  let mut out = Vec::new();
  if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
    push_parsed_desktop_value(val, &mut out);
    return out;
  }
  for val in serde_json::Deserializer::from_str(trimmed)
    .into_iter::<Value>()
    .flatten()
  {
    push_parsed_desktop_value(val, &mut out);
    if out.len() >= 6 {
      break;
    }
  }
  out
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn parse_desktop_action_blocks(reply: &str) -> Vec<ParsedDesktopAction> {
  let mut out = Vec::new();
  let mut fallback = Vec::new();
  let mut rest = reply;
  while let Some(start_rel) = rest.find("```") {
    let after_ticks = &rest[start_rel + 3..];
    let Some(line_end_rel) = after_ticks.find('\n') else {
      break;
    };
    let tag = after_ticks[..line_end_rel].trim().to_ascii_lowercase();
    let is_explicit = tag == "diehao-desktop"
      || tag == "diehao_desktop"
      || tag.starts_with("diehao-desktop ")
      || tag.starts_with("diehao_desktop ");
    let is_generic_json = tag.is_empty() || tag == "json" || tag == "jsonc";
    let body = &after_ticks[line_end_rel + 1..];
    let (block_end, next_offset) =
      if let Some((line_start, line_end)) = crate::note_agent::find_closing_fence_line(body) {
        (line_start, line_end)
      } else if let Some(fallback_end) = body.find("```") {
        (fallback_end, fallback_end + 3)
      } else if is_explicit {
        (body.len(), body.len())
      } else {
        break;
      };
    let block_text = body[..block_end].trim();
    rest = &body[next_offset..];
    if block_text.is_empty() {
      continue;
    }
    if is_explicit {
      for act in parse_desktop_action_json(block_text) {
        out.push(act);
        if out.len() >= 6 {
          return out;
        }
      }
    } else if out.is_empty() && is_generic_json {
      let parsed = parse_desktop_action_json(block_text);
      if !parsed.is_empty() && parsed.iter().all(|a| is_known_desktop_tool(&a.tool)) {
        for act in parsed {
          fallback.push(act);
          if fallback.len() >= 6 {
            break;
          }
        }
      }
    }
  }
  if !out.is_empty() {
    out
  } else {
    fallback
  }
}

pub fn cancel_all_pending_desktop_approvals() {
  if let Ok(mut map) = approval_waiters().lock() {
    for (_, tx) in map.drain() {
      let _ = tx.send("deny".to_string());
    }
  }
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn desktop_tool_schemas() -> Vec<Value> {
  vec![
    json!({
      "type": "function",
      "function": {
        "name": "desktop_ui_tree",
        "description": "Read the foreground application's native UI accessibility tree (window name, buttons, inputs, labels, and normalized 0..1000 bounding boxes). Prefer calling this before desktop_screenshot to locate controls accurately.",
        "parameters": {
          "type": "object",
          "properties": {
            "max_nodes": { "type": "integer", "description": "Maximum UI elements to return (10-120, default 60)." }
          }
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_screenshot",
        "description": "Capture the current screen as a JPEG image along with screen bounds and foreground app info.",
        "parameters": {
          "type": "object",
          "properties": {
            "display_index": { "type": "integer", "description": "0-based display index (default 0 / primary display)." }
          }
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_mouse",
        "description": "Control mouse cursor and clicks using normalized 0..1000 coordinates relative to the target display.",
        "parameters": {
          "type": "object",
          "properties": {
            "action": { "type": "string", "enum": ["move", "click", "double_click", "right_click", "drag", "scroll"] },
            "x": { "type": "number", "description": "Normalized X coordinate (0..1000)." },
            "y": { "type": "number", "description": "Normalized Y coordinate (0..1000)." },
            "to_x": { "type": "number", "description": "Target normalized X coordinate for drag (0..1000)." },
            "to_y": { "type": "number", "description": "Target normalized Y coordinate for drag (0..1000)." },
            "delta": { "type": "integer", "description": "Scroll wheel ticks (positive=down/right, negative=up/left)." },
            "display_index": { "type": "integer", "description": "0-based display index matching desktop_screenshot (default 0)." }
          },
          "required": ["action", "x", "y"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_keyboard",
        "description": "Type text or trigger keyboard shortcuts (e.g. [\"cmd\", \"c\"], [\"ctrl\", \"v\"], [\"enter\"]).",
        "parameters": {
          "type": "object",
          "properties": {
            "action": { "type": "string", "enum": ["type", "hotkey"] },
            "text": { "type": "string", "description": "Text to type when action is 'type'." },
            "keys": {
              "type": "array",
              "items": { "type": "string" },
              "description": "Key sequence for 'hotkey', e.g. [\"cmd\", \"space\"] or [\"enter\"]."
            }
          },
          "required": ["action"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_clipboard",
        "description": "Read text or write text/image to the system clipboard.",
        "parameters": {
          "type": "object",
          "properties": {
            "action": { "type": "string", "enum": ["read", "write", "write_image"] },
            "text": { "type": "string", "description": "Text to write when action is 'write'." },
            "path": { "type": "string", "description": "Local image file path to copy to clipboard when action is 'write_image'." }
          },
          "required": ["action"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_open",
        "description": "Open an application, file path, or URL using the OS launcher.",
        "parameters": {
          "type": "object",
          "properties": {
            "target": { "type": "string", "description": "Application path/name, file path, or https:// URL." }
          },
          "required": ["target"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_file",
        "description": "List directory contents, read text files, or write text files on the local machine.",
        "parameters": {
          "type": "object",
          "properties": {
            "action": { "type": "string", "enum": ["list", "read", "write"] },
            "path": { "type": "string", "description": "Absolute or ~/ file/directory path." },
            "content": { "type": "string", "description": "File content when action is 'write'." }
          },
          "required": ["action", "path"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_shell",
        "description": "Execute a local shell command with timeout and output capture. On Windows, commands already run inside a UTF-8 PowerShell session — pass the PowerShell command directly without wrapping another `powershell -Command`.",
        "parameters": {
          "type": "object",
          "properties": {
            "command": { "type": "string", "description": "Shell command to execute." },
            "workdir": { "type": "string", "description": "Optional working directory." },
            "timeout_secs": { "type": "integer", "description": "Timeout in seconds (1-120, default 30)." }
          },
          "required": ["command"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_browser",
        "description": "Silently fetch a web page (optionally rendering JS headlessly) or run a web search in the background without stealing the user's foreground focus. Prefer this over desktop_open for reading web docs, links, or searching.",
        "parameters": {
          "type": "object",
          "properties": {
            "action": { "type": "string", "enum": ["fetch", "search"] },
            "url": { "type": "string", "description": "HTTP/HTTPS URL to fetch when action is 'fetch'." },
            "query": { "type": "string", "description": "Search query keywords when action is 'search'." },
            "render_js": { "type": "boolean", "description": "Optional: render dynamic SPA/JS pages using local headless Chromium when true (default false)." }
          },
          "required": ["action"]
        }
      }
    }),
    json!({
      "type": "function",
      "function": {
        "name": "desktop_send_file",
        "description": "Send a local file or image from this computer directly back into the current Diehao chat (automatically synced encrypted to mobile during remote control). NEVER use screenshot/mouse/keyboard to operate Diehao's own window.",
        "parameters": {
          "type": "object",
          "properties": {
            "path": { "type": "string", "description": "Local file path to send back (<= 50MB; <= 14MB for remote mobile sync)." },
            "name": { "type": "string", "description": "Optional display filename override." }
          },
          "required": ["path"]
        }
      }
    }),
  ]
}

pub fn detect_sensitive_file_path(path: &std::path::Path) -> Option<&'static str> {
  let components: Vec<String> = path
    .components()
    .filter_map(|c| c.as_os_str().to_str())
    .map(|s| s.to_ascii_lowercase())
    .collect();

  for seg in &components {
    match seg.as_str() {
      ".ssh" => return Some("SSH 密钥目录"),
      ".gnupg" => return Some("GPG 密钥目录"),
      ".aws" => return Some("AWS 凭据目录"),
      ".kube" => return Some("Kubernetes 配置目录"),
      ".azure" => return Some("Azure 凭据目录"),
      ".docker" => return Some("Docker 凭据目录"),
      "keychains" => return Some("系统钥匙串目录"),
      _ => {}
    }
  }

  let normalized = components.join("/");
  if normalized.ends_with("etc/shadow")
    || normalized.ends_with("etc/gshadow")
    || normalized.ends_with("etc/sudoers")
  {
    return Some("系统敏感权限文件");
  }

  if let Some(fname) = path
    .file_name()
    .and_then(|s| s.to_str())
    .map(|s| s.to_ascii_lowercase())
  {
    if matches!(
      fname.as_str(),
      "id_rsa"
        | "id_ed25519"
        | "id_ecdsa"
        | "id_dsa"
        | ".netrc"
        | ".npmrc"
        | ".pypirc"
        | ".git-credentials"
        | "credentials.json"
        | "login data"
        | "cookies"
    ) {
      return Some("敏感凭据或密钥文件");
    }
    if fname == ".env"
      || (fname.starts_with(".env.")
        && !matches!(
          fname.as_str(),
          ".env.example" | ".env.sample" | ".env.template"
        ))
    {
      return Some("环境变量密钥文件 (.env)");
    }
  }
  None
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn classify_tool_risk(name: &str, args: &Value) -> DesktopToolRisk {
  match name {
    "desktop_ui_tree"
    | "desktop_screenshot"
    | "desktop_browser" => DesktopToolRisk::ReadOnly,
    "desktop_send_file" => DesktopToolRisk::HighRisk,
    "desktop_clipboard" => {
      let action = args.get("action").and_then(|v| v.as_str()).unwrap_or("read");
      if matches!(action, "write" | "write_image") {
        DesktopToolRisk::Gui
      } else {
        DesktopToolRisk::ReadOnly
      }
    }
    "desktop_file" => {
      if args.get("action").and_then(|v| v.as_str()) == Some("write") {
        DesktopToolRisk::HighRisk
      } else {
        DesktopToolRisk::ReadOnly
      }
    }
    "desktop_shell" => DesktopToolRisk::HighRisk,
    "desktop_mouse" | "desktop_keyboard" | "desktop_open" => DesktopToolRisk::Gui,
    _ => DesktopToolRisk::HighRisk,
  }
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn summarize_tool_call(name: &str, args: &Value) -> String {
  match name {
    "desktop_mouse" => {
      let action = args.get("action").and_then(|v| v.as_str()).unwrap_or("click");
      let x = args.get("x").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let y = args.get("y").and_then(|v| v.as_f64()).unwrap_or(0.0);
      format!("鼠标操作 {action} ({x:.0}, {y:.0})")
    }
    "desktop_keyboard" => {
      let action = args.get("action").and_then(|v| v.as_str()).unwrap_or("type");
      if action == "hotkey" {
        let keys: Vec<&str> = args
          .get("keys")
          .and_then(|v| v.as_array())
          .map(|arr| arr.iter().filter_map(|k| k.as_str()).collect())
          .unwrap_or_default();
        format!("快捷键 {}", keys.join(" + "))
      } else {
        let text: String = args
          .get("text")
          .and_then(|v| v.as_str())
          .unwrap_or("")
          .chars()
          .take(40)
          .collect();
        format!("键盘输入「{text}」")
      }
    }
    "desktop_clipboard" => {
      let action = args.get("action").and_then(|v| v.as_str()).unwrap_or("read");
      if action == "write_image" {
        let path = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
        format!("写入图片到剪贴板：{path}")
      } else if action == "write" {
        let text: String = args
          .get("text")
          .and_then(|v| v.as_str())
          .unwrap_or("")
          .chars()
          .take(40)
          .collect();
        format!("写入剪贴板「{text}」")
      } else {
        "读取剪贴板".to_string()
      }
    }
    "desktop_open" => {
      let target = args.get("target").and_then(|v| v.as_str()).unwrap_or("");
      format!("打开应用/链接：{target}")
    }
    "desktop_file" => {
      let action = args.get("action").and_then(|v| v.as_str()).unwrap_or("read");
      let path = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
      format!("文件操作 {action}：{path}")
    }
    "desktop_browser" => {
      let action = args.get("action").and_then(|v| v.as_str()).unwrap_or("fetch");
      let detail = if action == "search" {
        args.get("query").and_then(|v| v.as_str()).unwrap_or("")
      } else {
        args.get("url").and_then(|v| v.as_str()).unwrap_or("")
      };
      format!("后台浏览 {action}：{detail}")
    }
    "desktop_shell" => {
      let cmd: String = args
        .get("command")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .chars()
        .take(120)
        .collect();
      format!("执行终端命令：\n{cmd}")
    }
    "desktop_ui_tree" => "读取前台控件树".to_string(),
    "desktop_screenshot" => "截取屏幕".to_string(),
    "desktop_send_file" => {
      let path = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
      format!("发送文件到当前聊天：{path}")
    }
    _ => format!("桌面工具 {name}"),
  }
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn normalized_to_screen_coord(norm: f64, origin: i32, size: u32) -> i32 {
  let clamped = norm.clamp(0.0, 1000.0) / 1000.0;
  let span = size.saturating_sub(1) as f64;
  origin.saturating_add((clamped * span).round() as i32)
}

#[cfg_attr(not(desktop), allow(dead_code))]
pub fn evaluate_app_guard(
  app_name: &str,
  app_id: &str,
  settings: &ComputerUseSettings,
) -> Result<(), String> {
  let name_l = app_name.trim().to_ascii_lowercase();
  let id_l = app_id.trim().to_ascii_lowercase();
  if name_l.is_empty() && id_l.is_empty() {
    return Ok(());
  }
  for blocked in &settings.app_blocklist {
    let b = blocked.trim().to_ascii_lowercase();
    if b.is_empty() {
      continue;
    }
    if (!name_l.is_empty() && name_l.contains(&b)) || (!id_l.is_empty() && id_l.contains(&b)) {
      return Err(format!(
        "前台应用「{app_name}」({app_id}) 命中安全黑名单「{blocked}」，已阻止操控"
      ));
    }
  }
  let non_empty_allows: Vec<String> = settings
    .app_allowlist
    .iter()
    .map(|s| s.trim().to_ascii_lowercase())
    .filter(|s| !s.is_empty())
    .collect();
  if !non_empty_allows.is_empty() {
    let matched = non_empty_allows.iter().any(|a| {
      (!name_l.is_empty() && name_l.contains(a)) || (!id_l.is_empty() && id_l.contains(a))
    });
    if !matched {
      return Err(format!(
        "前台应用「{app_name}」({app_id}) 不在允许操控白名单内，已阻止操控"
      ));
    }
  }
  Ok(())
}

#[cfg(not(desktop))]
pub fn check_permissions() -> DesktopPermissionStatus {
  DesktopPermissionStatus {
    screen_recording: false,
    accessibility: false,
    platform: std::env::consts::OS.to_string(),
  }
}

#[cfg(not(desktop))]
pub fn open_permission_settings(_kind: &str) -> Result<(), String> {
  Err("移动端不支持桌面控制权限设置".to_string())
}

#[cfg(desktop)]
mod desktop_impl {
  use super::*;
  use base64::Engine as _;
  use enigo::{Axis, Button, Coordinate, Direction, Enigo, Key, Keyboard, Mouse, Settings};
  use image::codecs::jpeg::JpegEncoder;
  use image::imageops::FilterType;
  use image::DynamicImage;
  use std::path::{Path, PathBuf};
  use std::process::Stdio;
  use std::time::Duration;

  #[cfg(target_os = "macos")]
  mod macos_ax {
    use objc2::rc::Retained;
    use objc2::runtime::{AnyClass, AnyObject};
    use objc2::{msg_send, sel};
    use objc2_foundation::NSString;
    use serde_json::{json, Value};
    use std::ffi::{c_char, c_void, CString};

    pub type CFTypeRef = *const c_void;
    pub type AXUIElementRef = *const c_void;
    pub type AXValueRef = *const c_void;
    pub type AXError = i32;
    type CFIndex = isize;

    const K_CF_STRING_ENCODING_UTF8: u32 = 0x0800_0100;
    const K_AX_VALUE_TYPE_CGPOINT: u32 = 1;
    const K_AX_VALUE_TYPE_CGSIZE: u32 = 2;
    const K_AX_ERROR_API_DISABLED: AXError = -25211;
    const K_AX_ERROR_CANNOT_COMPLETE: AXError = -25204;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct CGPoint {
      x: f64,
      y: f64,
    }

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct CGSize {
      width: f64,
      height: f64,
    }

    #[link(name = "CoreGraphics", kind = "framework")]
    extern "C" {
      pub fn CGPreflightScreenCaptureAccess() -> bool;
      pub fn CGRequestScreenCaptureAccess() -> bool;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    extern "C" {
      static kCFBooleanTrue: *const c_void;
      fn CFRelease(cf: CFTypeRef);
      fn CFGetTypeID(cf: CFTypeRef) -> usize;
      fn CFStringGetTypeID() -> usize;
      fn CFStringCreateWithCString(
        alloc: *const c_void,
        c_str: *const c_char,
        encoding: u32,
      ) -> CFTypeRef;
      fn CFStringGetLength(the_string: CFTypeRef) -> CFIndex;
      fn CFStringGetMaximumSizeForEncoding(length: CFIndex, encoding: u32) -> CFIndex;
      fn CFStringGetCString(
        the_string: CFTypeRef,
        buffer: *mut c_char,
        buffer_size: CFIndex,
        encoding: u32,
      ) -> bool;
      fn CFArrayGetTypeID() -> usize;
      fn CFArrayGetCount(the_array: CFTypeRef) -> CFIndex;
      fn CFArrayGetValueAtIndex(the_array: CFTypeRef, idx: CFIndex) -> CFTypeRef;
      fn CFNumberGetTypeID() -> usize;
      fn CFNumberGetValue(number: CFTypeRef, the_type: CFIndex, value_ptr: *mut c_void) -> bool;
      fn CFBooleanGetTypeID() -> usize;
      fn CFBooleanGetValue(boolean: CFTypeRef) -> bool;
    }

    #[link(name = "ApplicationServices", kind = "framework")]
    extern "C" {
      pub fn AXIsProcessTrusted() -> bool;
      fn AXIsProcessTrustedWithOptions(options: CFTypeRef) -> bool;
      fn AXUIElementCreateSystemWide() -> AXUIElementRef;
      fn AXUIElementCreateApplication(pid: i32) -> AXUIElementRef;
      fn AXUIElementCopyAttributeValue(
        element: AXUIElementRef,
        attribute: CFTypeRef,
        value: *mut CFTypeRef,
      ) -> AXError;
      fn AXValueGetTypeID() -> usize;
      fn AXValueGetValue(value: AXValueRef, value_type: u32, value_ptr: *mut c_void) -> bool;
    }

    struct CfOwned(CFTypeRef);

    impl Drop for CfOwned {
      fn drop(&mut self) {
        if !self.0.is_null() {
          unsafe { CFRelease(self.0) };
        }
      }
    }

    fn cf_str(s: &str) -> Option<CfOwned> {
      let c = CString::new(s).ok()?;
      let ptr = unsafe {
        CFStringCreateWithCString(std::ptr::null(), c.as_ptr(), K_CF_STRING_ENCODING_UTF8)
      };
      if ptr.is_null() {
        None
      } else {
        Some(CfOwned(ptr))
      }
    }

    fn cf_to_string(cf: CFTypeRef) -> Option<String> {
      if cf.is_null() || unsafe { CFGetTypeID(cf) != CFStringGetTypeID() } {
        return None;
      }
      let len = unsafe { CFStringGetLength(cf) };
      let max = unsafe { CFStringGetMaximumSizeForEncoding(len, K_CF_STRING_ENCODING_UTF8) };
      if max < 0 || max > 65536 {
        return None;
      }
      let mut buf = vec![0u8; (max as usize) + 1];
      let ok = unsafe {
        CFStringGetCString(
          cf,
          buf.as_mut_ptr().cast::<c_char>(),
          buf.len() as CFIndex,
          K_CF_STRING_ENCODING_UTF8,
        )
      };
      if !ok {
        return None;
      }
      let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
      Some(String::from_utf8_lossy(&buf[..nul]).into_owned())
    }

    fn ax_copy_attr(el: AXUIElementRef, attr: &str) -> Result<CfOwned, AXError> {
      let key = cf_str(attr).ok_or(-25200)?;
      let mut out: CFTypeRef = std::ptr::null();
      let err = unsafe { AXUIElementCopyAttributeValue(el, key.0, &mut out) };
      if err == 0 && !out.is_null() {
        Ok(CfOwned(out))
      } else {
        Err(if err != 0 { err } else { -25212 })
      }
    }

    fn ax_attr_string(el: AXUIElementRef, attr: &str) -> Option<String> {
      let val = ax_copy_attr(el, attr).ok()?;
      let tid = unsafe { CFGetTypeID(val.0) };
      if unsafe { tid == CFStringGetTypeID() } {
        cf_to_string(val.0)
      } else if unsafe { tid == CFBooleanGetTypeID() } {
        Some(unsafe { CFBooleanGetValue(val.0) }.to_string())
      } else if unsafe { tid == CFNumberGetTypeID() } {
        let mut n: f64 = 0.0;
        // kCFNumberFloat64Type = 13
        if unsafe { CFNumberGetValue(val.0, 13, (&mut n as *mut f64).cast::<c_void>()) } {
          if n.fract() == 0.0 {
            Some(format!("{}", n as i64))
          } else {
            Some(format!("{n:.2}"))
          }
        } else {
          None
        }
      } else {
        None
      }
    }

    fn ax_attr_point(el: AXUIElementRef, attr: &str) -> Option<CGPoint> {
      let val = ax_copy_attr(el, attr).ok()?;
      if unsafe { CFGetTypeID(val.0) != AXValueGetTypeID() } {
        return None;
      }
      let mut pt = CGPoint::default();
      if unsafe {
        AXValueGetValue(
          val.0,
          K_AX_VALUE_TYPE_CGPOINT,
          (&mut pt as *mut CGPoint).cast::<c_void>(),
        )
      } {
        Some(pt)
      } else {
        None
      }
    }

    fn ax_attr_size(el: AXUIElementRef, attr: &str) -> Option<CGSize> {
      let val = ax_copy_attr(el, attr).ok()?;
      if unsafe { CFGetTypeID(val.0) != AXValueGetTypeID() } {
        return None;
      }
      let mut sz = CGSize::default();
      if unsafe {
        AXValueGetValue(
          val.0,
          K_AX_VALUE_TYPE_CGSIZE,
          (&mut sz as *mut CGSize).cast::<c_void>(),
        )
      } {
        Some(sz)
      } else {
        None
      }
    }

    pub fn prompt_accessibility_trust() {
      if let Some(dict_cls) = AnyClass::get(c"NSDictionary") {
        let key = NSString::from_str("AXTrustedCheckOptionPrompt");
        let k_true = unsafe { kCFBooleanTrue };
        if !k_true.is_null() {
          let true_obj = k_true as *const AnyObject;
          let dict: Option<Retained<AnyObject>> = unsafe {
            msg_send![dict_cls, dictionaryWithObject: true_obj, forKey: &*key]
          };
          if let Some(d) = dict {
            let _ = unsafe { AXIsProcessTrustedWithOptions(Retained::as_ptr(&d).cast::<c_void>()) };
            return;
          }
        }
      }
      let _ = unsafe { AXIsProcessTrusted() };
    }

    pub fn probe_accessibility_live() -> bool {
      if unsafe { AXIsProcessTrusted() } {
        return true;
      }
      let sys = unsafe { AXUIElementCreateSystemWide() };
      if sys.is_null() {
        return false;
      }
      let _sys_guard = CfOwned(sys);
      match ax_copy_attr(sys, "AXFocusedApplication") {
        Ok(_) => true,
        Err(code) => code != K_AX_ERROR_API_DISABLED && code != K_AX_ERROR_CANNOT_COMPLETE,
      }
    }

    pub fn get_frontmost_app() -> Option<(String, String, i32)> {
      let ws_cls = AnyClass::get(c"NSWorkspace")?;
      let ws: Option<Retained<AnyObject>> = unsafe { msg_send![ws_cls, sharedWorkspace] };
      let ws = ws?;
      let responds: bool = unsafe { msg_send![&*ws, respondsToSelector: sel!(frontmostApplication)] };
      if !responds {
        return None;
      }
      let app: Option<Retained<AnyObject>> = unsafe { msg_send![&*ws, frontmostApplication] };
      let app = app?;
      let name_ns: Option<Retained<NSString>> = unsafe { msg_send![&*app, localizedName] };
      let bid_ns: Option<Retained<NSString>> = unsafe { msg_send![&*app, bundleIdentifier] };
      let pid: i32 = unsafe { msg_send![&*app, processIdentifier] };
      let name = name_ns.map(|s| s.to_string()).unwrap_or_default();
      let bid = bid_ns.map(|s| s.to_string()).unwrap_or_default();
      if pid <= 0 {
        return None;
      }
      Some((name, bid, pid))
    }

    fn walk_ax_tree(
      el: AXUIElementRef,
      depth: usize,
      limit: usize,
      mx: f64,
      my: f64,
      mw: f64,
      mh: f64,
      nodes: &mut Vec<Value>,
    ) {
      if nodes.len() >= limit || depth > 6 {
        return;
      }
      let role = ax_attr_string(el, "AXRole").unwrap_or_default();
      let mut title = ax_attr_string(el, "AXTitle").unwrap_or_default();
      if title.is_empty() {
        title = ax_attr_string(el, "AXDescription").unwrap_or_default();
      }
      if title.is_empty() {
        title = ax_attr_string(el, "AXHelp").unwrap_or_default();
      }
      let val = ax_attr_string(el, "AXValue")
        .map(|s| s.chars().take(48).collect::<String>())
        .unwrap_or_default();
      let pos = ax_attr_point(el, "AXPosition");
      let sz = ax_attr_size(el, "AXSize");
      let keep_role = matches!(
        role.as_str(),
        "AXButton"
          | "AXTextField"
          | "AXTextArea"
          | "AXPopUpButton"
          | "AXCheckBox"
          | "AXRadioButton"
          | "AXTab"
          | "AXMenuItem"
          | "AXLink"
          | "AXStaticText"
          | "AXComboBox"
          | "AXSlider"
          | "AXRow"
          | "AXCell"
      );
      if let (Some(p), Some(s)) = (pos, sz) {
        if s.width > 2.0 && s.height > 2.0 && (keep_role || !title.is_empty() || !val.is_empty()) {
          let cx = (((p.x + s.width / 2.0 - mx) / mw) * 1000.0).round() as i64;
          let cy = (((p.y + s.height / 2.0 - my) / mh) * 1000.0).round() as i64;
          if (0..=1000).contains(&cx) && (0..=1000).contains(&cy) {
            let short_role = role.strip_prefix("AX").unwrap_or(&role);
            let mut item = json!({
              "r": short_role,
              "x": cx,
              "y": cy,
              "w": ((s.width / mw) * 1000.0).round() as i64,
              "h": ((s.height / mh) * 1000.0).round() as i64,
            });
            if !title.is_empty() {
              item["t"] = Value::String(title.chars().take(60).collect());
            }
            if !val.is_empty() && val != title {
              item["v"] = Value::String(val);
            }
            nodes.push(item);
          }
        }
      }
      if nodes.len() >= limit || depth >= 6 {
        return;
      }
      let Ok(children) = ax_copy_attr(el, "AXChildren") else {
        return;
      };
      if unsafe { CFGetTypeID(children.0) != CFArrayGetTypeID() } {
        return;
      }
      let count = unsafe { CFArrayGetCount(children.0) };
      for idx in 0..count {
        if nodes.len() >= limit {
          break;
        }
        let child = unsafe { CFArrayGetValueAtIndex(children.0, idx) };
        if !child.is_null() {
          walk_ax_tree(child, depth + 1, limit, mx, my, mw, mh, nodes);
        }
      }
    }

    pub fn capture_ui_tree(
      limit: usize,
      mx: f64,
      my: f64,
      mw: f64,
      mh: f64,
    ) -> Result<String, String> {
      let trusted = probe_accessibility_live();
      let (app_name, bundle_id, pid) = match get_frontmost_app() {
        Some(info) => info,
        None => {
          return Ok(json!({ "error": "no frontmost app", "coordScale": 1000, "elements": [] }).to_string());
        }
      };
      let app_el = unsafe { AXUIElementCreateApplication(pid) };
      if app_el.is_null() {
        return Err("创建 macOS 辅助功能应用句柄失败".to_string());
      }
      let _app_guard = CfOwned(app_el);

      let win_owned = match ax_copy_attr(app_el, "AXFocusedWindow") {
        Ok(w) => Some(w),
        Err(code) if code == K_AX_ERROR_API_DISABLED || (!trusted && code == K_AX_ERROR_CANNOT_COMPLETE) => {
          return Err(format!(
            "读取控件树失败（辅助功能未生效，错误码 {code}）：请在系统设置 → 隐私与安全性 → 辅助功能中，先用「-」移除旧的「叠号」条目再重新添加并重启应用"
          ));
        }
        Err(_) => {
          if let Ok(wins) = ax_copy_attr(app_el, "AXWindows") {
            if unsafe { CFGetTypeID(wins.0) == CFArrayGetTypeID() && CFArrayGetCount(wins.0) > 0 } {
              // Note: win_ref lives inside `wins`, keep `wins` alive across traversal.
              let win_ref = unsafe { CFArrayGetValueAtIndex(wins.0, 0) };
              let win_title = ax_attr_string(win_ref, "AXTitle").unwrap_or_default();
              let mut nodes = Vec::new();
              walk_ax_tree(win_ref, 0, limit, mx, my, mw, mh, &mut nodes);
              return Ok(
                json!({
                  "app": app_name,
                  "bundleId": bundle_id,
                  "window": win_title,
                  "coordScale": 1000,
                  "elements": nodes,
                })
                .to_string(),
              );
            }
          }
          None
        }
      };

      if !trusted && win_owned.is_none() {
        return Err(
          "读取控件树失败（辅助功能未授权或系统授权缓存失效）：请在系统设置 → 隐私与安全性 → 辅助功能中，先用「-」移除旧的「叠号」条目再重新添加并重启应用"
            .to_string(),
        );
      }

      let mut win_title = String::new();
      let mut nodes = Vec::new();
      if let Some(ref w) = win_owned {
        win_title = ax_attr_string(w.0, "AXTitle").unwrap_or_default();
        walk_ax_tree(w.0, 0, limit, mx, my, mw, mh, &mut nodes);
      }
      Ok(
        json!({
          "app": app_name,
          "bundleId": bundle_id,
          "window": win_title,
          "coordScale": 1000,
          "elements": nodes,
        })
        .to_string(),
      )
    }
  }

  pub fn check_permissions() -> DesktopPermissionStatus {
    #[cfg(target_os = "macos")]
    {
      let screen_recording = unsafe { macos_ax::CGPreflightScreenCaptureAccess() };
      let accessibility = macos_ax::probe_accessibility_live();
      DesktopPermissionStatus {
        screen_recording,
        accessibility,
        platform: "macos".to_string(),
      }
    }
    #[cfg(not(target_os = "macos"))]
    {
      DesktopPermissionStatus {
        screen_recording: true,
        accessibility: true,
        platform: std::env::consts::OS.to_string(),
      }
    }
  }

  pub fn open_permission_settings(kind: &str) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
      let url = match kind {
        "screen" | "screen_recording" => {
          let _ = unsafe { macos_ax::CGRequestScreenCaptureAccess() };
          "x-apple.systempreferences:com.apple.preference.security?Privacy_ScreenCapture"
        }
        _ => {
          macos_ax::prompt_accessibility_trust();
          "x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility"
        }
      };
      open::that(url).map_err(|e| format!("打开系统设置失败: {e}"))
    }
    #[cfg(not(target_os = "macos"))]
    {
      let _ = kind;
      Ok(())
    }
  }

  pub fn get_foreground_app_info() -> Option<(String, String)> {
    #[cfg(target_os = "macos")]
    {
      macos_ax::get_frontmost_app().map(|(name, bid, _)| (name, bid))
    }
    #[cfg(windows)]
    {
      use std::os::windows::process::CommandExt;
      let ps = r#"Add-Type -TypeDefinition 'using System;using System.Runtime.InteropServices;public class WinFG{[DllImport("user32.dll")]public static extern IntPtr GetForegroundWindow();[DllImport("user32.dll")]public static extern uint GetWindowThreadProcessId(IntPtr hWnd,out uint pid);}';$h=[WinFG]::GetForegroundWindow();[uint32]$p=0;[void][WinFG]::GetWindowThreadProcessId($h,[ref]$p);$proc=Get-Process -Id $p -ErrorAction SilentlyContinue;if($proc){Write-Output $proc.ProcessName;Write-Output ($proc.MainWindowTitle)}"#;
      let out = std::process::Command::new("powershell")
        .args(["-NoProfile", "-Command", ps])
        .creation_flags(0x08000000)
        .output()
        .ok()?;
      if !out.status.success() {
        return None;
      }
      let txt = String::from_utf8_lossy(&out.stdout);
      let mut lines = txt.lines();
      let proc_name = lines.next().unwrap_or("").trim().to_string();
      let title = lines.next().unwrap_or("").trim().to_string();
      if proc_name.is_empty() {
        None
      } else {
        Some((title, proc_name))
      }
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
      None
    }
  }

  fn check_app_guard(settings: &ComputerUseSettings) -> Result<(), String> {
    if let Some((name, app_id)) = get_foreground_app_info() {
      evaluate_app_guard(&name, &app_id, settings)?;
    } else if !settings.app_allowlist.is_empty() {
      return Err("无法识别当前前台应用，基于应用白名单已阻止本次操作".to_string());
    }
    Ok(())
  }

  fn primary_monitor_bounds(display_index: usize) -> Result<xcap::Monitor, String> {
    let monitors = xcap::Monitor::all().map_err(|e| format!("枚举显示器失败: {e}"))?;
    if monitors.is_empty() {
      return Err("未检测到可用显示器".to_string());
    }
    if let Some(m) = monitors.get(display_index) {
      return Ok(m.clone());
    }
    for m in &monitors {
      if m.is_primary().unwrap_or(false) {
        return Ok(m.clone());
      }
    }
    Ok(monitors[0].clone())
  }

  fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
      .or_else(|| std::env::var_os("USERPROFILE"))
      .map(PathBuf::from)
  }

  fn expand_user_path(raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("~/") {
      if let Some(home) = user_home_dir() {
        return home.join(rest);
      }
    } else if trimmed == "~" {
      if let Some(home) = user_home_dir() {
        return home;
      }
    }
    PathBuf::from(trimmed)
  }

  fn capture_ui_tree(max_nodes: usize) -> Result<String, String> {
    let limit = max_nodes.clamp(10, 120);
    let monitor = primary_monitor_bounds(0)?;
    let mon_x = monitor.x().unwrap_or(0) as f64;
    let mon_y = monitor.y().unwrap_or(0) as f64;
    let mon_w = monitor.width().unwrap_or(1440).max(1) as f64;
    let mon_h = monitor.height().unwrap_or(900).max(1) as f64;

    #[cfg(target_os = "macos")]
    {
      macos_ax::capture_ui_tree(limit, mon_x, mon_y, mon_w, mon_h)
    }

    #[cfg(windows)]
    {
      let ps = format!(
        r#"Add-Type -AssemblyName UIAutomationClient,UIAutomationTypes
$root = [System.Windows.Automation.AutomationElement]::FocusedElement
if (-not $root) {{ $root = [System.Windows.Automation.AutomationElement]::RootElement }}
$walker = [System.Windows.Automation.TreeWalker]::ControlViewWalker
$win = $root
while ($win -and $win.Current.ControlType -ne [System.Windows.Automation.ControlType]::Window) {{
  $p = $walker.GetParent($win)
  if (-not $p -or $p -eq [System.Windows.Automation.AutomationElement]::RootElement) {{ break }}
  $win = $p
}}
$limit = {limit}; $mx = {mon_x}; $my = {mon_y}; $mw = {mon_w}; $mh = {mon_h}
$nodes = New-Object System.Collections.ArrayList
$queue = New-Object System.Collections.Queue
if ($win) {{ $queue.Enqueue(@($win, 0)) }}
while ($queue.Count -gt 0 -and $nodes.Count -lt $limit) {{
  $pair = $queue.Dequeue()
  $el = $pair[0]; $depth = $pair[1]
  if ($depth -gt 5) {{ continue }}
  try {{
    $rect = $el.Current.BoundingRectangle
    if (-not $rect.IsEmpty -and $rect.Width -gt 2 -and $rect.Height -gt 2) {{
      $cx = [int][Math]::Round((($rect.X + $rect.Width/2 - $mx) / $mw) * 1000)
      $cy = [int][Math]::Round((($rect.Y + $rect.Height/2 - $my) / $mh) * 1000)
      if ($cx -ge 0 -and $cx -le 1000 -and $cy -ge 0 -and $cy -le 1000) {{
        $role = $el.Current.ControlType.ProgrammaticName -replace '^ControlType\.',''
        $name = [string]$el.Current.Name
        if ($name -or $role -match 'Button|Edit|ComboBox|CheckBox|TabItem|MenuItem|Hyperlink') {{
          [void]$nodes.Add(@{{ r=$role; t=($name.Substring(0,[Math]::Min($name.Length,60))); x=$cx; y=$cy }})
        }}
      }}
    }}
    $child = $walker.GetFirstChild($el)
    while ($child -and $nodes.Count -lt $limit) {{
      $queue.Enqueue(@($child, $depth + 1))
      $child = $walker.GetNextSibling($child)
    }}
  }} catch {{}}
}}
$title = if ($win) {{ [string]$win.Current.Name }} else {{ '' }}
@{{ window=$title; coordScale=1000; elements=$nodes }} | ConvertTo-Json -Compress -Depth 4"#
      );
      use std::os::windows::process::CommandExt;
      let out = std::process::Command::new("powershell")
        .args(["-NoProfile", "-Command", &ps])
        .creation_flags(0x08000000)
        .output()
        .map_err(|e| format!("读取 Windows 控件树失败: {e}"))?;
      if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("读取 Windows 控件树失败: {}", err.trim()));
      }
      Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    #[cfg(not(any(target_os = "macos", windows)))]
    {
      let _ = (limit, mon_x, mon_y, mon_w, mon_h);
      Ok(json!({ "note": "ui tree unavailable on this OS, use desktop_screenshot" }).to_string())
    }
  }

  fn parse_key(raw: &str) -> Result<Key, String> {
    let k = raw.trim().to_ascii_lowercase();
    match k.as_str() {
      "cmd" | "command" | "meta" | "win" | "super" => Ok(Key::Meta),
      "ctrl" | "control" => Ok(Key::Control),
      "alt" | "option" | "opt" => Ok(Key::Alt),
      "shift" => Ok(Key::Shift),
      "enter" | "return" => Ok(Key::Return),
      "esc" | "escape" => Ok(Key::Escape),
      "tab" => Ok(Key::Tab),
      "backspace" => Ok(Key::Backspace),
      "delete" | "del" => Ok(Key::Delete),
      "space" => Ok(Key::Space),
      "up" | "arrowup" => Ok(Key::UpArrow),
      "down" | "arrowdown" => Ok(Key::DownArrow),
      "left" | "arrowleft" => Ok(Key::LeftArrow),
      "right" | "arrowright" => Ok(Key::RightArrow),
      "home" => Ok(Key::Home),
      "end" => Ok(Key::End),
      "pageup" => Ok(Key::PageUp),
      "pagedown" => Ok(Key::PageDown),
      "f1" => Ok(Key::F1),
      "f2" => Ok(Key::F2),
      "f3" => Ok(Key::F3),
      "f4" => Ok(Key::F4),
      "f5" => Ok(Key::F5),
      "f6" => Ok(Key::F6),
      "f7" => Ok(Key::F7),
      "f8" => Ok(Key::F8),
      "f9" => Ok(Key::F9),
      "f10" => Ok(Key::F10),
      "f11" => Ok(Key::F11),
      "f12" => Ok(Key::F12),
      _ => {
        let mut chars = k.chars();
        if let (Some(ch), None) = (chars.next(), chars.next()) {
          Ok(Key::Unicode(ch))
        } else {
          Err(format!("不支持的按键名称: {raw}"))
        }
      }
    }
  }

  #[cfg(target_os = "macos")]
  fn run_on_macos_main_thread<T, F>(f: F) -> Result<T, String>
  where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
  {
    use std::ffi::{c_int, c_void};
    extern "C" {
      static _dispatch_main_q: c_void;
      fn dispatch_async_f(
        queue: *const c_void,
        context: *mut c_void,
        work: extern "C" fn(*mut c_void),
      );
      fn pthread_main_np() -> c_int;
    }
    if unsafe { pthread_main_np() } != 0 {
      return Ok(f());
    }
    struct Payload<T, F> {
      func: F,
      tx: std::sync::mpsc::SyncSender<Result<T, String>>,
    }
    extern "C" fn trampoline<T, F>(ctx: *mut c_void)
    where
      T: Send + 'static,
      F: FnOnce() -> T + Send + 'static,
    {
      let payload = unsafe { Box::from_raw(ctx.cast::<Payload<T, F>>()) };
      let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(payload.func))
        .map_err(|_| "macOS 主线程执行输入控制发生异常".to_string());
      let _ = payload.tx.send(res);
    }
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let raw = Box::into_raw(Box::new(Payload { func: f, tx }));
    unsafe {
      dispatch_async_f(
        std::ptr::addr_of!(_dispatch_main_q),
        raw.cast::<c_void>(),
        trampoline::<T, F>,
      );
    }
    rx.recv_timeout(Duration::from_secs(10))
      .map_err(|_| "等待 macOS 主线程执行键鼠控制超时".to_string())?
  }

  #[cfg(not(target_os = "macos"))]
  fn run_on_macos_main_thread<T, F>(f: F) -> Result<T, String>
  where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
  {
    Ok(f())
  }

  fn execute_blocking_tool(
    name: &str,
    args: &Value,
    settings: &ComputerUseSettings,
  ) -> Result<DesktopToolOutput, String> {
    match name {
      "desktop_ui_tree" => {
        let max_nodes = args
          .get("max_nodes")
          .and_then(|v| v.as_u64())
          .unwrap_or(60) as usize;
        let tree_json = capture_ui_tree(max_nodes)?;
        Ok(DesktopToolOutput {
          text: tree_json,
          screenshot_jpeg_b64: None,
          outbound_file: None,
        })
      }
      "desktop_screenshot" => {
        let display_idx = args
          .get("display_index")
          .and_then(|v| v.as_u64())
          .unwrap_or(0) as usize;
        let monitor = primary_monitor_bounds(display_idx)?;
        let rgba = monitor
          .capture_image()
          .map_err(|e| format!("屏幕截图失败（请检查屏幕录制权限）: {e}"))?;
        let orig_w = rgba.width();
        let orig_h = rgba.height();
        let dyn_img = DynamicImage::ImageRgba8(rgba);
        let resized = if orig_w > 1280 {
          let new_h = ((orig_h as f64) * (1280.0 / orig_w as f64)).round().max(1.0) as u32;
          dyn_img.resize_exact(1280, new_h, FilterType::Triangle)
        } else {
          dyn_img
        };
        let rgb = resized.to_rgb8();
        let mut jpeg_buf = Vec::new();
        let mut encoder = JpegEncoder::new_with_quality(&mut jpeg_buf, 72);
        encoder
          .encode_image(&rgb)
          .map_err(|e| format!("压缩截图失败: {e}"))?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(&jpeg_buf);
        let fg = get_foreground_app_info()
          .map(|(n, id)| format!("{n} ({id})"))
          .unwrap_or_else(|| "unknown".to_string());
        let display_count = xcap::Monitor::all().map(|v| v.len()).unwrap_or(1);
        Ok(DesktopToolOutput {
          text: json!({
            "foregroundApp": fg,
            "displayIndex": display_idx,
            "displayCount": display_count,
            "logicalWidth": monitor.width().unwrap_or(orig_w),
            "logicalHeight": monitor.height().unwrap_or(orig_h),
            "coordScale": 1000,
            "jpegBytes": jpeg_buf.len(),
          })
          .to_string(),
          screenshot_jpeg_b64: Some(b64),
          outbound_file: None,
        })
      }
      "desktop_mouse" => {
        check_app_guard(settings)?;
        let display_idx = args
          .get("display_index")
          .and_then(|v| v.as_u64())
          .unwrap_or(0) as usize;
        let monitor = primary_monitor_bounds(display_idx)?;
        let ox = monitor.x().unwrap_or(0);
        let oy = monitor.y().unwrap_or(0);
        let w = monitor.width().unwrap_or(1440).max(1);
        let h = monitor.height().unwrap_or(900).max(1);
        let action = args
          .get("action")
          .and_then(|v| v.as_str())
          .unwrap_or("click")
          .to_string();
        let x = args.get("x").and_then(|v| v.as_f64()).unwrap_or(500.0);
        let y = args.get("y").and_then(|v| v.as_f64()).unwrap_or(500.0);
        let abs_x = normalized_to_screen_coord(x, ox, w);
        let abs_y = normalized_to_screen_coord(y, oy, h);
        let to_x = args.get("to_x").and_then(|v| v.as_f64()).unwrap_or(x);
        let to_y = args.get("to_y").and_then(|v| v.as_f64()).unwrap_or(y);
        let dst_x = normalized_to_screen_coord(to_x, ox, w);
        let dst_y = normalized_to_screen_coord(to_y, oy, h);
        let delta = args.get("delta").and_then(|v| v.as_i64()).unwrap_or(3) as i32;
        run_on_macos_main_thread(move || -> Result<DesktopToolOutput, String> {
          let mut enigo =
            Enigo::new(&Settings::default()).map_err(|e| format!("初始化键鼠控制器失败: {e}"))?;
          enigo
            .move_mouse(abs_x, abs_y, Coordinate::Abs)
            .map_err(|e| format!("移动鼠标失败: {e}"))?;
          match action.as_str() {
            "move" => {}
            "click" => {
              enigo
                .button(Button::Left, Direction::Click)
                .map_err(|e| format!("鼠标点击失败: {e}"))?;
            }
            "double_click" => {
              enigo
                .button(Button::Left, Direction::Click)
                .map_err(|e| format!("鼠标双击失败: {e}"))?;
              std::thread::sleep(Duration::from_millis(60));
              enigo
                .button(Button::Left, Direction::Click)
                .map_err(|e| format!("鼠标双击失败: {e}"))?;
            }
            "right_click" => {
              enigo
                .button(Button::Right, Direction::Click)
                .map_err(|e| format!("鼠标右键失败: {e}"))?;
            }
            "drag" => {
              enigo
                .button(Button::Left, Direction::Press)
                .map_err(|e| format!("拖拽按下失败: {e}"))?;
              let drag_res: Result<(), String> = (|| {
                std::thread::sleep(Duration::from_millis(40));
                enigo
                  .move_mouse(dst_x, dst_y, Coordinate::Abs)
                  .map_err(|e| format!("拖拽移动失败: {e}"))?;
                std::thread::sleep(Duration::from_millis(40));
                Ok(())
              })();
              let rel_res = enigo
                .button(Button::Left, Direction::Release)
                .map_err(|e| format!("拖拽释放失败: {e}"));
              drag_res?;
              rel_res?;
            }
            "scroll" => {
              enigo
                .scroll(delta, Axis::Vertical)
                .map_err(|e| format!("滚轮操作失败: {e}"))?;
            }
            other => return Err(format!("未知鼠标动作: {other}")),
          }
          Ok(DesktopToolOutput {
            text: format!("ok: mouse {action} at ({abs_x}, {abs_y})"),
            screenshot_jpeg_b64: None,
            outbound_file: None,
          })
        })?
      }
      "desktop_keyboard" => {
        check_app_guard(settings)?;
        let action = args
          .get("action")
          .and_then(|v| v.as_str())
          .unwrap_or("type")
          .to_string();
        match action.as_str() {
          "type" => {
            let text = args.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
            if text.is_empty() {
              return Err("输入文本不能为空".to_string());
            }
            let char_count = text.chars().count();
            run_on_macos_main_thread(move || -> Result<DesktopToolOutput, String> {
              let mut enigo =
                Enigo::new(&Settings::default()).map_err(|e| format!("初始化键鼠控制器失败: {e}"))?;
              enigo
                .text(&text)
                .map_err(|e| format!("键盘输入文本失败: {e}"))?;
              Ok(DesktopToolOutput {
                text: format!("ok: typed {char_count} chars"),
                screenshot_jpeg_b64: None,
                outbound_file: None,
              })
            })?
          }
          "hotkey" => {
            let raw_keys: Vec<String> = args
              .get("keys")
              .and_then(|v| v.as_array())
              .map(|arr| {
                arr
                  .iter()
                  .filter_map(|v| v.as_str().map(ToString::to_string))
                  .collect()
              })
              .unwrap_or_default();
            if raw_keys.is_empty() {
              return Err("快捷键列表不能为空".to_string());
            }
            let mut parsed = Vec::with_capacity(raw_keys.len());
            for rk in &raw_keys {
              parsed.push(parse_key(rk)?);
            }
            run_on_macos_main_thread(move || -> Result<DesktopToolOutput, String> {
              let mut enigo =
                Enigo::new(&Settings::default()).map_err(|e| format!("初始化键鼠控制器失败: {e}"))?;
              if parsed.len() == 1 {
                enigo
                  .key(parsed[0], Direction::Click)
                  .map_err(|e| format!("按键失败: {e}"))?;
              } else {
                let mut pressed = Vec::with_capacity(parsed.len().saturating_sub(1));
                for k in &parsed[..parsed.len() - 1] {
                  if let Err(e) = enigo.key(*k, Direction::Press) {
                    for pk in pressed.iter().rev() {
                      let _ = enigo.key(*pk, Direction::Release);
                    }
                    return Err(format!("按下修饰键失败: {e}"));
                  }
                  pressed.push(*k);
                }
                std::thread::sleep(Duration::from_millis(25));
                let click_res = enigo
                  .key(parsed[parsed.len() - 1], Direction::Click)
                  .map_err(|e| format!("触发主键失败: {e}"));
                std::thread::sleep(Duration::from_millis(25));
                for k in pressed.iter().rev() {
                  let _ = enigo.key(*k, Direction::Release);
                }
                click_res?;
              }
              Ok(DesktopToolOutput {
                text: format!("ok: hotkey {}", raw_keys.join("+")),
                screenshot_jpeg_b64: None,
                outbound_file: None,
              })
            })?
          }
          other => Err(format!("未知键盘动作: {other}")),
        }
      }
      "desktop_clipboard" => {
        let action = args
          .get("action")
          .and_then(|v| v.as_str())
          .unwrap_or("read")
          .to_string();
        match action.as_str() {
          "read" => run_on_macos_main_thread(move || -> Result<DesktopToolOutput, String> {
            let mut cb =
              arboard::Clipboard::new().map_err(|e| format!("访问系统剪贴板失败: {e}"))?;
            let txt = cb.get_text().unwrap_or_default();
            let clipped: String = txt.chars().take(16_384).collect();
            Ok(DesktopToolOutput {
              text: clipped,
              screenshot_jpeg_b64: None,
              outbound_file: None,
            })
          })?,
          "write" => {
            let text = args.get("text").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let char_count = text.chars().count();
            run_on_macos_main_thread(move || -> Result<DesktopToolOutput, String> {
              let mut cb =
                arboard::Clipboard::new().map_err(|e| format!("访问系统剪贴板失败: {e}"))?;
              cb.set_text(text)
                .map_err(|e| format!("写入剪贴板失败: {e}"))?;
              Ok(DesktopToolOutput {
                text: format!("ok: copied {} chars", char_count),
                screenshot_jpeg_b64: None,
                outbound_file: None,
              })
            })?
          }
          "write_image" => {
            let raw_path = args
              .get("path")
              .and_then(|v| v.as_str())
              .map(str::trim)
              .filter(|s| !s.is_empty())
              .ok_or_else(|| "write_image 需要提供本地图片路径 path".to_string())?;
            let path = expand_user_path(raw_path);
            let dyn_img = image::open(&path)
              .map_err(|e| format!("读取图片 {} 失败: {e}", path.display()))?;
            let rgba = dyn_img.to_rgba8();
            let (width, height) = (rgba.width() as usize, rgba.height() as usize);
            let raw_bytes = rgba.into_raw();
            let path_display = path.display().to_string();
            run_on_macos_main_thread(move || -> Result<DesktopToolOutput, String> {
              let mut cb =
                arboard::Clipboard::new().map_err(|e| format!("访问系统剪贴板失败: {e}"))?;
              cb.set_image(arboard::ImageData {
                width,
                height,
                bytes: std::borrow::Cow::Owned(raw_bytes),
              })
              .map_err(|e| format!("写入图片到剪贴板失败: {e}"))?;
              Ok(DesktopToolOutput {
                text: format!("ok: copied image {}x{} ({}) to clipboard", width, height, path_display),
                screenshot_jpeg_b64: None,
                outbound_file: None,
              })
            })?
          }
          other => Err(format!("未知剪贴板动作: {other}")),
        }
      }
      "desktop_open" => {
        let target = args
          .get("target")
          .and_then(|v| v.as_str())
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .ok_or_else(|| "打开目标不能为空".to_string())?;
        #[cfg(target_os = "macos")]
        {
          if !target.contains("://") && !target.starts_with('/') && !target.starts_with('~') {
            let mut candidates = vec![target];
            match target {
              "微信" => candidates.push("WeChat"),
              "企业微信" => candidates.push("WeCom"),
              "钉钉" => candidates.push("DingTalk"),
              "飞书" => {
                candidates.push("Feishu");
                candidates.push("Lark");
              }
              "备忘录" => candidates.push("Notes"),
              "访达" => candidates.push("Finder"),
              "终端" => candidates.push("Terminal"),
              _ => {}
            }
            for candidate in candidates {
              if let Ok(status) = std::process::Command::new("open")
                .args(["-a", candidate])
                .status()
              {
                if status.success() {
                  std::thread::sleep(std::time::Duration::from_millis(600));
                  return Ok(DesktopToolOutput {
                    text: format!("ok: opened app {candidate}"),
                    screenshot_jpeg_b64: None,
                    outbound_file: None,
                  });
                }
              }
            }
          }
        }
        let expanded = if target.contains("://") {
          target.to_string()
        } else {
          expand_user_path(target).to_string_lossy().to_string()
        };
        open::that(&expanded).map_err(|e| format!("打开目标失败: {e}"))?;
        Ok(DesktopToolOutput {
          text: format!("ok: opened {expanded}"),
          screenshot_jpeg_b64: None,
          outbound_file: None,
        })
      }
      "desktop_file" => {
        let action = args
          .get("action")
          .and_then(|v| v.as_str())
          .unwrap_or("read");
        let raw_path = args
          .get("path")
          .and_then(|v| v.as_str())
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .ok_or_else(|| "文件路径不能为空".to_string())?;
        let path = expand_user_path(raw_path);
        match action {
          "list" => {
            let rd = std::fs::read_dir(&path)
              .map_err(|e| format!("读取目录 {} 失败: {e}", path.display()))?;
            let mut entries = Vec::new();
            for entry in rd.take(100).flatten() {
              let name = entry.file_name().to_string_lossy().to_string();
              let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
              entries.push(if is_dir { format!("{name}/") } else { name });
            }
            entries.sort();
            Ok(DesktopToolOutput {
              text: entries.join("\n"),
              screenshot_jpeg_b64: None,
              outbound_file: None,
            })
          }
          "read" => {
            let bytes = std::fs::read(&path)
              .map_err(|e| format!("读取文件 {} 失败: {e}", path.display()))?;
            let slice = &bytes[..bytes.len().min(32 * 1024)];
            let mut content = String::from_utf8_lossy(slice).to_string();
            if bytes.len() > 32 * 1024 {
              content.push_str("\n...[已截断，仅展示前 32KB]");
            }
            Ok(DesktopToolOutput {
              text: content,
              screenshot_jpeg_b64: None,
              outbound_file: None,
            })
          }
          "write" => {
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            if let Some(parent) = path.parent().filter(|p| p != &Path::new("")) {
              let _ = std::fs::create_dir_all(parent);
            }
            std::fs::write(&path, content.as_bytes())
              .map_err(|e| format!("写入文件 {} 失败: {e}", path.display()))?;
            Ok(DesktopToolOutput {
              text: format!("ok: wrote {} bytes to {}", content.len(), path.display()),
              screenshot_jpeg_b64: None,
              outbound_file: None,
            })
          }
          other => Err(format!("未知文件动作: {other}")),
        }
      }
      "desktop_send_file" => {
        const MAX_SEND_FILE_BYTES: u64 = 50 * 1024 * 1024;
        let raw_path = args
          .get("path")
          .and_then(|v| v.as_str())
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .ok_or_else(|| "desktop_send_file 需要提供文件路径 path".to_string())?;
        let path = expand_user_path(raw_path);
        let meta = std::fs::metadata(&path)
          .map_err(|e| format!("无法访问文件 {}: {e}", path.display()))?;
        if !meta.is_file() {
          return Err(format!("目标不是普通文件：{}", path.display()));
        }
        let size = meta.len();
        if size > MAX_SEND_FILE_BYTES {
          return Err(format!(
            "文件体积 ({} MB) 超过单次发送 50MB 上限",
            (size / (1024 * 1024)).max(1)
          ));
        }
        let canonical = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        if let Some(reason) = detect_sensitive_file_path(&canonical) {
          return Err(format!(
            "安全策略拒绝发送敏感凭据文件（{reason}）：{}",
            canonical.display()
          ));
        }
        let raw_abs = canonical.to_string_lossy().to_string();
        #[cfg(windows)]
        let abs_str = raw_abs
          .strip_prefix(r"\\?\")
          .filter(|s| !s.starts_with("UNC\\"))
          .map(str::to_string)
          .unwrap_or(raw_abs);
        #[cfg(not(windows))]
        let abs_str = raw_abs;
        let custom_name = args
          .get("name")
          .and_then(|v| v.as_str())
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .map(str::to_string);
        let display_name = custom_name.clone().unwrap_or_else(|| {
          canonical
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "file.bin".to_string())
        });
        let mut payload = json!({
          "sent": true,
          "path": abs_str,
          "name": display_name,
          "size_bytes": size,
        });
        if size > 14 * 1024 * 1024 {
          payload["remote_sync_warning"] = json!("文件超过 14MB 手机远程加密同步上限，仅桌面端本地对话可直接查看");
        }
        Ok(DesktopToolOutput {
          text: payload.to_string(),
          screenshot_jpeg_b64: None,
          outbound_file: Some((abs_str, custom_name)),
        })
      }
      _ => Err(format!("未知桌面工具: {name}")),
    }
  }

  #[cfg(any(windows, test))]
  pub(super) fn unwrap_redundant_powershell_wrapper(raw: &str) -> String {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    let mut rest_idx = None;
    for prefix in ["powershell.exe", "powershell", "pwsh.exe", "pwsh"] {
      if lower.starts_with(prefix) {
        let after = &trimmed[prefix.len()..];
        if after.starts_with(char::is_whitespace) {
          rest_idx = Some(prefix.len());
          break;
        }
      }
    }
    let Some(mut idx) = rest_idx else {
      return trimmed.to_string();
    };
    let bytes = trimmed.as_bytes();
    let skip_ws = |pos: usize| -> usize {
      let mut p = pos;
      while p < bytes.len() && bytes[p].is_ascii_whitespace() {
        p += 1;
      }
      p
    };
    let read_token = |pos: usize| -> (String, usize) {
      let mut p = pos;
      while p < bytes.len() && !bytes[p].is_ascii_whitespace() {
        p += 1;
      }
      (trimmed[pos..p].to_string(), p)
    };
    loop {
      idx = skip_ws(idx);
      if idx >= bytes.len() {
        return trimmed.to_string();
      }
      let (tok, next_idx) = read_token(idx);
      let tok_low = tok.to_ascii_lowercase();
      match tok_low.as_str() {
        "-noprofile" | "-nop" | "-noninteractive" | "-noni" | "-nologo" | "-nol" | "-sta"
        | "-mta" => {
          idx = next_idx;
        }
        "-executionpolicy" | "-ep" | "-windowstyle" | "-w" => {
          let val_start = skip_ws(next_idx);
          let (_, after_val) = read_token(val_start);
          idx = after_val;
        }
        "-command" | "-c" => {
          let cmd_start = skip_ws(next_idx);
          let inner = trimmed[cmd_start..].trim();
          if inner.is_empty() {
            return trimmed.to_string();
          }
          if inner.len() >= 2 && inner.starts_with('"') && inner.ends_with('"') {
            // Verify there are no trailing chained commands outside the outer quotes
            let body = &inner[1..inner.len() - 1];
            let mut has_unescaped_quote = false;
            let mut prev_bs = false;
            for ch in body.chars() {
              if ch == '"' && !prev_bs {
                has_unescaped_quote = true;
                break;
              }
              prev_bs = ch == '\\' && !prev_bs;
            }
            if !has_unescaped_quote {
              return body.replace("\\\"", "\"").replace("`$", "$");
            }
            return trimmed.to_string();
          }
          if inner.len() >= 2 && inner.starts_with('\'') && inner.ends_with('\'') {
            let body = &inner[1..inner.len() - 1];
            if !body.contains('\'') || !body.replace("''", "").contains('\'') {
              return body.replace("''", "'");
            }
            return trimmed.to_string();
          }
          return inner.to_string();
        }
        _ => return trimmed.to_string(),
      }
    }
  }

  #[cfg(any(windows, test))]
  pub(super) fn build_powershell_utf8_script(command: &str) -> String {
    let inner = unwrap_redundant_powershell_wrapper(command);
    format!(
      "$ProgressPreference = 'SilentlyContinue'; \
       $OutputEncoding = [System.Text.UTF8Encoding]::new($false); \
       [Console]::InputEncoding = [System.Text.UTF8Encoding]::new($false); \
       [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false); \
       {inner}"
    )
  }

  #[cfg(windows)]
  fn decode_windows_ansi(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
      return Some(String::new());
    }
    extern "system" {
      fn MultiByteToWideChar(
        code_page: u32,
        dw_flags: u32,
        lp_multi_byte_str: *const u8,
        cb_multi_byte: i32,
        lp_wide_char_str: *mut u16,
        cch_wide_char: i32,
      ) -> i32;
    }
    const CP_ACP: u32 = 0;
    let src_len = i32::try_from(bytes.len()).ok()?;
    let needed = unsafe {
      MultiByteToWideChar(CP_ACP, 0, bytes.as_ptr(), src_len, std::ptr::null_mut(), 0)
    };
    if needed <= 0 {
      return None;
    }
    let mut wide = vec![0u16; needed as usize];
    let written = unsafe {
      MultiByteToWideChar(
        CP_ACP,
        0,
        bytes.as_ptr(),
        src_len,
        wide.as_mut_ptr(),
        needed,
      )
    };
    if written <= 0 {
      return None;
    }
    wide.truncate(written as usize);
    Some(String::from_utf16_lossy(&wide))
  }

  fn decode_shell_output(bytes: &[u8]) -> String {
    if let Ok(s) = std::str::from_utf8(bytes) {
      return s.to_string();
    }
    #[cfg(windows)]
    {
      let mut out = String::with_capacity(bytes.len());
      for line in bytes.split_inclusive(|&b| b == b'\n') {
        if let Ok(s) = std::str::from_utf8(line) {
          out.push_str(s);
        } else if let Some(decoded) = decode_windows_ansi(line) {
          out.push_str(&decoded);
        } else {
          out.push_str(&String::from_utf8_lossy(line));
        }
      }
      return out;
    }
    #[cfg(not(windows))]
    {
      String::from_utf8_lossy(bytes).into_owned()
    }
  }

  fn execute_shell_blocking(args: &Value) -> Result<DesktopToolOutput, String> {
    use std::io::Read;

    let command = args
      .get("command")
      .and_then(|v| v.as_str())
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .ok_or_else(|| "Shell 命令不能为空".to_string())?;
    let timeout_secs = args
      .get("timeout_secs")
      .and_then(|v| v.as_u64())
      .unwrap_or(30)
      .clamp(1, 120);
    let workdir = args
      .get("workdir")
      .and_then(|v| v.as_str())
      .map(expand_user_path)
      .filter(|p| p.is_dir());

    #[cfg(windows)]
    let mut cmd = {
      use std::os::windows::process::CommandExt;
      let script = build_powershell_utf8_script(command);
      let mut c = std::process::Command::new("powershell");
      c.args(["-NoProfile", "-NonInteractive", "-Command", &script]);
      c.env("PYTHONUTF8", "1");
      c.env("PYTHONIOENCODING", "utf-8");
      c.creation_flags(0x08000000);
      c
    };
    #[cfg(not(windows))]
    let mut cmd = {
      let mut c = std::process::Command::new("sh");
      c.args(["-lc", command]);
      c
    };
    if let Some(dir) = workdir {
      cmd.current_dir(dir);
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

    let mut child = cmd
      .spawn()
      .map_err(|e| format!("启动终端命令失败: {e}"))?;
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let stdout_thread = std::thread::spawn(move || {
      let mut buf = Vec::new();
      if let Some(r) = stdout_pipe {
        let _ = r.take(512 * 1024).read_to_end(&mut buf);
      }
      buf
    });
    let stderr_thread = std::thread::spawn(move || {
      let mut buf = Vec::new();
      if let Some(r) = stderr_pipe {
        let _ = r.take(512 * 1024).read_to_end(&mut buf);
      }
      buf
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
    let status = loop {
      if is_emergency_stopped() {
        let _ = child.kill();
        let _ = child.wait();
        return Err("已触发急停，终端命令已终止".to_string());
      }
      if let Ok(Some(st)) = child.try_wait() {
        break st;
      }
      if std::time::Instant::now() >= deadline {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("命令执行超时（{timeout_secs} 秒）"));
      }
      std::thread::sleep(Duration::from_millis(80));
    };

    let stdout_bytes = stdout_thread.join().unwrap_or_default();
    let stderr_bytes = stderr_thread.join().unwrap_or_default();
    let stdout_str = decode_shell_output(&stdout_bytes);
    let stderr_str = decode_shell_output(&stderr_bytes);
    let mut combined = format!(
      "exit_code={}\n{}{}",
      status.code().unwrap_or(-1),
      if stdout_str.trim().is_empty() {
        String::new()
      } else {
        format!("STDOUT:\n{stdout_str}\n")
      },
      if stderr_str.trim().is_empty() {
        String::new()
      } else {
        format!("STDERR:\n{stderr_str}")
      }
    );
    if combined.chars().count() > 16_384 {
      combined = combined.chars().take(16_384).collect::<String>() + "\n...[输出已截断]";
    }
    Ok(DesktopToolOutput {
      text: combined,
      screenshot_jpeg_b64: None,
      outbound_file: None,
    })
  }

  fn is_blocked_ip(ip: std::net::IpAddr) -> bool {
    match ip {
      std::net::IpAddr::V4(v4) => {
        v4.is_loopback()
          || v4.is_private()
          || v4.is_link_local()
          || v4.is_unspecified()
          || v4.is_broadcast()
          || v4.is_multicast()
          || v4.is_documentation()
      }
      std::net::IpAddr::V6(v6) => {
        if let Some(v4) = v6.to_ipv4_mapped() {
          return is_blocked_ip(std::net::IpAddr::V4(v4));
        }
        v6.is_loopback()
          || v6.is_unspecified()
          || v6.is_unique_local()
          || v6.is_unicast_link_local()
          || v6.is_multicast()
      }
    }
  }

  fn validate_public_http_url(raw: &str) -> Result<url::Url, String> {
    let parsed = url::Url::parse(raw.trim()).map_err(|e| format!("无效链接: {e}"))?;
    match parsed.scheme() {
      "http" | "https" => {}
      other => return Err(format!("仅支持 http/https 链接（不支持 {other}）")),
    }
    let Some(host) = parsed.host_str() else {
      return Err("链接缺少主机名".to_string());
    };
    let lower_host = host.to_ascii_lowercase();
    if lower_host == "localhost"
      || lower_host.ends_with(".localhost")
      || lower_host.ends_with(".local")
      || lower_host.ends_with(".internal")
    {
      return Err("安全限制：不支持访问本机或内网域名".to_string());
    }
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
      if is_blocked_ip(ip) {
        return Err("安全限制：不支持访问内网或回环地址".to_string());
      }
    }
    Ok(parsed)
  }

  async fn resolve_and_verify_public_addrs(url: &url::Url) -> Result<Vec<std::net::SocketAddr>, String> {
    let host = url
      .host_str()
      .ok_or_else(|| "链接缺少主机名".to_string())?
      .trim_matches(['[', ']'])
      .to_string();
    let port = url.port_or_known_default().unwrap_or(80);
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
      if is_blocked_ip(ip) {
        return Err("安全限制：不支持访问内网或回环地址".to_string());
      }
      return Ok(vec![std::net::SocketAddr::new(ip, port)]);
    }
    let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
      .await
      .map_err(|e| format!("域名解析失败: {e}"))?
      .collect();
    if addrs.is_empty() {
      return Err("域名解析无可用地址".to_string());
    }
    for addr in &addrs {
      if is_blocked_ip(addr.ip()) {
        return Err("安全限制：目标域名解析到内网或回环地址".to_string());
      }
    }
    Ok(addrs)
  }

  fn decode_basic_html_entities(input: &str) -> String {
    input
      .replace("&nbsp;", " ")
      .replace("&amp;", "&")
      .replace("&lt;", "<")
      .replace("&gt;", ">")
      .replace("&quot;", "\"")
      .replace("&#39;", "'")
  }

  fn strip_tag_block(html: &str, tag: &str) -> String {
    let lower = html.to_ascii_lowercase();
    let open_pat = format!("<{tag}");
    let close_pat = format!("</{tag}>");
    let mut out = String::with_capacity(html.len());
    let mut cursor = 0usize;
    while cursor < html.len() {
      if let Some(rel_start) = lower[cursor..].find(&open_pat) {
        let abs_start = cursor + rel_start;
        out.push_str(&html[cursor..abs_start]);
        if let Some(rel_end) = lower[abs_start..].find(&close_pat) {
          cursor = abs_start + rel_end + close_pat.len();
        } else {
          break;
        }
      } else {
        out.push_str(&html[cursor..]);
        break;
      }
    }
    out
  }

  fn extract_html_readable_summary(html: &str, final_url: &str) -> Value {
    let lower = html.to_ascii_lowercase();
    let title = if let (Some(s), Some(e)) = (lower.find("<title"), lower.find("</title>")) {
      if let Some(gt) = lower[s..].find('>') {
        let body_start = s + gt + 1;
        if body_start <= e {
          decode_basic_html_entities(html[body_start..e].trim())
        } else {
          String::new()
        }
      } else {
        String::new()
      }
    } else {
      String::new()
    };

    let no_script = strip_tag_block(html, "script");
    let no_style = strip_tag_block(&no_script, "style");
    let no_svg = strip_tag_block(&no_style, "svg");

    let mut plain = String::with_capacity(no_svg.len().min(32_768));
    let mut in_tag = false;
    let mut last_ws = true;
    for ch in no_svg.chars() {
      if ch == '<' {
        in_tag = true;
        if !last_ws {
          plain.push('\n');
          last_ws = true;
        }
        continue;
      }
      if ch == '>' {
        in_tag = false;
        continue;
      }
      if in_tag {
        continue;
      }
      if ch.is_whitespace() {
        if !last_ws {
          plain.push(if ch == '\n' { '\n' } else { ' ' });
          last_ws = true;
        }
      } else {
        plain.push(ch);
        last_ws = false;
        if plain.chars().count() >= 14_000 {
          break;
        }
      }
    }
    let clean_text = decode_basic_html_entities(plain.trim());
    let clipped: String = clean_text.chars().take(12_000).collect();

    let mut links: Vec<Value> = Vec::new();
    let mut scan = 0usize;
    let lower_orig = html.to_ascii_lowercase();
    while links.len() < 15 {
      let Some(pos) = lower_orig[scan..].find("href=\"") else {
        break;
      };
      let val_start = scan + pos + 6;
      let Some(end_q) = html[val_start..].find('"') else {
        break;
      };
      let href = html[val_start..val_start + end_q].trim();
      scan = val_start + end_q + 1;
      if href.starts_with("http://") || href.starts_with("https://") {
        links.push(json!(href));
      }
    }

    json!({
      "url": final_url,
      "title": title,
      "text": clipped,
      "links": links,
    })
  }

  fn try_headless_dump_dom(url: &str) -> Option<String> {
    let candidates: &[&str] = if cfg!(target_os = "macos") {
      &[
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
      ]
    } else if cfg!(windows) {
      &[
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
      ]
    } else {
      &["google-chrome", "chromium", "chromium-browser"]
    };
    for bin in candidates {
      use std::io::Read;
      use std::process::Stdio;
      let mut cmd = std::process::Command::new(bin);
      cmd.args([
        "--headless=new",
        "--disable-gpu",
        "--no-first-run",
        "--no-default-browser-check",
        "--dump-dom",
        url,
      ]);
      cmd.stdout(Stdio::piped()).stderr(Stdio::null());
      #[cfg(windows)]
      {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x08000000);
      }
      let Ok(mut child) = cmd.spawn() else {
        continue;
      };
      let stdout_pipe = child.stdout.take();
      let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(r) = stdout_pipe {
          let _ = r.take(2 * 1024 * 1024).read_to_end(&mut buf);
        }
        buf
      });
      let deadline = std::time::Instant::now() + Duration::from_secs(15);
      let status = loop {
        if is_emergency_stopped() || std::time::Instant::now() >= deadline {
          let _ = child.kill();
          let _ = child.wait();
          return None;
        }
        if let Ok(Some(st)) = child.try_wait() {
          break st;
        }
        std::thread::sleep(Duration::from_millis(80));
      };
      let buf = reader.join().unwrap_or_default();
      if status.success() && !buf.is_empty() {
        return Some(String::from_utf8_lossy(&buf).to_string());
      }
    }
    None
  }

  fn parse_duckduckgo_results(html: &str) -> Vec<Value> {
    let mut items = Vec::new();
    let mut scan = 0usize;
    while items.len() < 8 {
      let Some(rel) = html[scan..].find("result__a") else {
        break;
      };
      let anchor_pos = scan + rel;
      let mut seg_end = (anchor_pos + 1200).min(html.len());
      while seg_end > anchor_pos && !html.is_char_boundary(seg_end) {
        seg_end -= 1;
      }
      let seg = &html[anchor_pos..seg_end];
      let href = seg
        .find("href=\"")
        .and_then(|hs| {
          let s = &seg[hs + 6..];
          s.find('"').map(|he| &s[..he])
        })
        .unwrap_or("")
        .to_string();
      let clean_href = if let Some(uddg_pos) = href.find("uddg=") {
        let enc = href[uddg_pos + 5..].split('&').next().unwrap_or("");
        url::form_urlencoded::parse(enc.as_bytes())
          .next()
          .map(|(k, _)| k.to_string())
          .filter(|s| !s.is_empty())
          .unwrap_or_else(|| href.clone())
      } else {
        href
      };
      let title = seg
        .find('>')
        .and_then(|gt| {
          let after = &seg[gt + 1..];
          after.find("</a>").map(|end| {
            decode_basic_html_entities(
              strip_tag_block(&format!("<x>{}</x>", &after[..end]), "y")
                .replace("<x>", "")
                .replace("</x>", "")
                .trim(),
            )
          })
        })
        .unwrap_or_default();
      if !title.is_empty() && !clean_href.is_empty() {
        items.push(json!({
          "title": title,
          "url": clean_href,
        }));
      }
      scan = anchor_pos + 16;
    }
    items
  }

  async fn execute_browser_tool(args: &Value) -> Result<DesktopToolOutput, String> {
    let action = args
      .get("action")
      .and_then(|v| v.as_str())
      .unwrap_or("fetch");
    let client = crate::platform::new_reqwest_client_builder()
      .connect_timeout(Duration::from_secs(10))
      .timeout(Duration::from_secs(18))
      .build()
      .map_err(|e| format!("初始化后台浏览器客户端失败: {e}"))?;

    match action {
      "fetch" => {
        let raw_url = args
          .get("url")
          .and_then(|v| v.as_str())
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .ok_or_else(|| "fetch 需要提供 url".to_string())?;
        let mut current_url = validate_public_http_url(raw_url)?;
        let render_js = args.get("render_js").and_then(|v| v.as_bool()).unwrap_or(false);
        if render_js {
          let _ = resolve_and_verify_public_addrs(&current_url).await?;
          let url_str = current_url.to_string();
          if let Ok(Some(dom)) =
            tokio::task::spawn_blocking(move || try_headless_dump_dom(&url_str)).await
          {
            let summary = extract_html_readable_summary(&dom, current_url.as_str());
            return Ok(DesktopToolOutput {
              text: summary.to_string(),
              screenshot_jpeg_b64: None,
              outbound_file: None,
            });
          }
        }
        let mut resp_opt = None;
        for _hop in 0..5 {
          let addrs = resolve_and_verify_public_addrs(&current_url).await?;
          let mut hop_builder = crate::platform::new_reqwest_client_builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(18))
            .redirect(reqwest::redirect::Policy::none());
          if let Some(host) = current_url.host_str() {
            let clean_host = host.trim_matches(['[', ']']);
            if clean_host.parse::<std::net::IpAddr>().is_err() {
              hop_builder = hop_builder.resolve_to_addrs(clean_host, &addrs);
            }
          }
          let hop_client = hop_builder
            .build()
            .map_err(|e| format!("初始化后台浏览器客户端失败: {e}"))?;
          let r = hop_client
            .get(current_url.clone())
            .header(
              reqwest::header::USER_AGENT,
              "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            )
            .send()
            .await
            .map_err(|e| format!("后台访问网页失败: {e}"))?;
          if r.status().is_redirection() {
            let Some(loc) = r.headers().get(reqwest::header::LOCATION).and_then(|v| v.to_str().ok()) else {
              resp_opt = Some(r);
              break;
            };
            let next_url = current_url
              .join(loc)
              .map_err(|e| format!("重定向链接无效: {e}"))?;
            current_url = validate_public_http_url(next_url.as_str())?;
            continue;
          }
          resp_opt = Some(r);
          break;
        }
        let resp = resp_opt.ok_or_else(|| "网页重定向次数过多".to_string())?;
        let final_url = resp.url().to_string();
        let status = resp.status();
        let ctype = resp
          .headers()
          .get(reqwest::header::CONTENT_TYPE)
          .and_then(|v| v.to_str().ok())
          .unwrap_or("")
          .to_ascii_lowercase();
        let body = resp
          .text()
          .await
          .map_err(|e| format!("读取网页内容失败: {e}"))?;
        if !status.is_success() {
          return Err(format!("网页返回 HTTP {status}"));
        }
        let out_json = if ctype.contains("json") || ctype.starts_with("text/plain") {
          let clipped: String = body.chars().take(12_000).collect();
          json!({ "url": final_url, "text": clipped })
        } else {
          extract_html_readable_summary(&body, &final_url)
        };
        Ok(DesktopToolOutput {
          text: out_json.to_string(),
          screenshot_jpeg_b64: None,
          outbound_file: None,
        })
      }
      "search" => {
        let query = args
          .get("query")
          .and_then(|v| v.as_str())
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .ok_or_else(|| "search 需要提供 query".to_string())?;
        let mut search_url = url::Url::parse("https://html.duckduckgo.com/html/")
          .map_err(|e| e.to_string())?;
        search_url.query_pairs_mut().append_pair("q", query);
        let resp = client
          .get(search_url)
          .header(
            reqwest::header::USER_AGENT,
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
          )
          .send()
          .await
          .map_err(|e| format!("后台搜索失败: {e}"))?;
        let body = resp
          .text()
          .await
          .map_err(|e| format!("读取搜索结果失败: {e}"))?;
        let results = parse_duckduckgo_results(&body);
        Ok(DesktopToolOutput {
          text: json!({ "query": query, "results": results }).to_string(),
          screenshot_jpeg_b64: None,
          outbound_file: None,
        })
      }
      other => Err(format!("未知 desktop_browser 动作: {other}")),
    }
  }

  struct DesktopToolQueue {
    mutex: tokio::sync::Mutex<()>,
    waiting: AtomicUsize,
    active: Mutex<Option<(String, String)>>,
  }

  static DESKTOP_TOOL_QUEUE: OnceLock<DesktopToolQueue> = OnceLock::new();

  fn global_queue() -> &'static DesktopToolQueue {
    DESKTOP_TOOL_QUEUE.get_or_init(|| DesktopToolQueue {
      mutex: tokio::sync::Mutex::new(()),
      waiting: AtomicUsize::new(0),
      active: Mutex::new(None),
    })
  }

  struct WaitingTicket(&'static DesktopToolQueue);

  impl WaitingTicket {
    fn enter(q: &'static DesktopToolQueue) -> Self {
      q.waiting.fetch_add(1, Ordering::SeqCst);
      Self(q)
    }
  }

  impl Drop for WaitingTicket {
    fn drop(&mut self) {
      self.0.waiting.fetch_sub(1, Ordering::SeqCst);
    }
  }

  struct ActiveSlotGuard(&'static DesktopToolQueue);

  impl ActiveSlotGuard {
    fn enter(q: &'static DesktopToolQueue, tool: &str, caller: Option<&str>) -> Self {
      let who = caller
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("桌面助手")
        .to_string();
      if let Ok(mut guard) = q.active.lock() {
        *guard = Some((tool.to_string(), who));
      }
      Self(q)
    }
  }

  impl Drop for ActiveSlotGuard {
    fn drop(&mut self) {
      if let Ok(mut guard) = self.0.active.lock() {
        *guard = None;
      }
    }
  }

  pub fn get_desktop_queue_status() -> DesktopQueueStatus {
    let q = global_queue();
    let waiting_count = q.waiting.load(Ordering::SeqCst);
    let active = q
      .active
      .lock()
      .ok()
      .and_then(|g| g.clone());
    match active {
      Some((tool, caller)) => DesktopQueueStatus {
        busy: true,
        active_tool: Some(tool),
        active_caller: Some(caller),
        waiting_count,
      },
      None => DesktopQueueStatus {
        busy: false,
        active_tool: None,
        active_caller: None,
        waiting_count,
      },
    }
  }

  async fn run_desktop_tool_inner(
    name: &str,
    args: &Value,
    settings: &ComputerUseSettings,
  ) -> Result<DesktopToolOutput, String> {
    if is_emergency_stopped() {
      return Err("已触发急停，中止执行".to_string());
    }
    crate::observability::record_feature("desktop_tool.exec");
    if name == "desktop_browser" {
      return execute_browser_tool(args).await;
    }
    let name_owned = name.to_string();
    let args_owned = args.clone();
    let settings_owned = settings.clone();
    tokio::task::spawn_blocking(move || {
      if name_owned == "desktop_shell" {
        return execute_shell_blocking(&args_owned);
      }
      execute_blocking_tool(&name_owned, &args_owned, &settings_owned)
    })
    .await
    .map_err(|e| format!("桌面工具执行异常: {e}"))?
  }

  pub async fn execute_desktop_tool_with_caller(
    name: &str,
    args: &Value,
    settings: &ComputerUseSettings,
    caller: Option<&str>,
  ) -> Result<DesktopToolOutput, String> {
    if is_emergency_stopped() {
      return Err("已触发急停，中止执行".to_string());
    }
    if !needs_global_queue(name, settings) {
      return run_desktop_tool_inner(name, args, settings).await;
    }
    let q = global_queue();
    let ticket = WaitingTicket::enter(q);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    let _lock_guard = loop {
      if is_emergency_stopped() {
        return Err("已触发急停，中止执行".to_string());
      }
      let now = tokio::time::Instant::now();
      if now >= deadline {
        return Err(
          "桌面控制队列等待超时（45秒），当前有其他成员正在操作电脑，请稍后重试或改派云端任务"
            .to_string(),
        );
      }
      let step = (deadline - now).min(Duration::from_millis(250));
      match tokio::time::timeout(step, q.mutex.lock()).await {
        Ok(guard) => break guard,
        Err(_) => continue,
      }
    };
    drop(ticket);
    let _active_guard = ActiveSlotGuard::enter(q, name, caller);
    run_desktop_tool_inner(name, args, settings).await
  }

  pub async fn execute_desktop_tool(
    name: &str,
    args: &Value,
    settings: &ComputerUseSettings,
  ) -> Result<DesktopToolOutput, String> {
    execute_desktop_tool_with_caller(name, args, settings, None).await
  }
}

#[cfg(desktop)]
pub use desktop_impl::{
  check_permissions, execute_desktop_tool, execute_desktop_tool_with_caller,
  get_desktop_queue_status, open_permission_settings,
};

#[cfg(not(desktop))]
pub fn get_desktop_queue_status() -> DesktopQueueStatus {
  DesktopQueueStatus::default()
}

#[cfg(not(desktop))]
#[allow(dead_code)]
pub async fn execute_desktop_tool_with_caller(
  _name: &str,
  _args: &Value,
  _settings: &ComputerUseSettings,
  _caller: Option<&str>,
) -> Result<DesktopToolOutput, String> {
  Err("移动端不支持控制电脑".to_string())
}

#[cfg(not(desktop))]
#[allow(dead_code)]
pub async fn execute_desktop_tool(
  _name: &str,
  _args: &Value,
  _settings: &ComputerUseSettings,
) -> Result<DesktopToolOutput, String> {
  Err("移动端不支持控制电脑".to_string())
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn desktop_schemas_cover_all_eight_tools() {
    let schemas = desktop_tool_schemas();
    let names: Vec<&str> = schemas
      .iter()
      .filter_map(|s| s["function"]["name"].as_str())
      .collect();
    assert_eq!(
      names,
      vec![
        "desktop_ui_tree",
        "desktop_screenshot",
        "desktop_mouse",
        "desktop_keyboard",
        "desktop_clipboard",
        "desktop_open",
        "desktop_file",
        "desktop_shell",
        "desktop_browser",
        "desktop_send_file",
      ]
    );
  }

  #[test]
  fn classify_risk_matches_safety_policy() {
    assert_eq!(
      classify_tool_risk("desktop_browser", &json!({"action": "fetch", "url": "https://example.com"})),
      DesktopToolRisk::ReadOnly
    );
    assert_eq!(
      classify_tool_risk("desktop_ui_tree", &json!({})),
      DesktopToolRisk::ReadOnly
    );
    assert_eq!(
      classify_tool_risk("desktop_screenshot", &json!({})),
      DesktopToolRisk::ReadOnly
    );
    assert_eq!(
      classify_tool_risk("desktop_clipboard", &json!({"action": "read"})),
      DesktopToolRisk::ReadOnly
    );
    assert_eq!(
      classify_tool_risk("desktop_clipboard", &json!({"action": "write"})),
      DesktopToolRisk::Gui
    );
    assert_eq!(
      classify_tool_risk("desktop_clipboard", &json!({"action": "write_image"})),
      DesktopToolRisk::Gui
    );
    assert_eq!(
      classify_tool_risk("desktop_mouse", &json!({"action": "click", "x": 100, "y": 200})),
      DesktopToolRisk::Gui
    );
    assert_eq!(
      classify_tool_risk("desktop_file", &json!({"action": "read", "path": "/tmp/a"})),
      DesktopToolRisk::ReadOnly
    );
    assert_eq!(
      classify_tool_risk("desktop_file", &json!({"action": "write", "path": "/tmp/a"})),
      DesktopToolRisk::HighRisk
    );
    assert_eq!(
      classify_tool_risk("desktop_shell", &json!({"command": "ls"})),
      DesktopToolRisk::HighRisk
    );
  }

  #[test]
  fn app_guard_enforces_blocklist_and_allowlist() {
    let mut settings = ComputerUseSettings::default();
    assert!(evaluate_app_guard("Keychain Access", "com.apple.keychainaccess", &settings).is_err());
    assert!(evaluate_app_guard("Safari", "com.apple.Safari", &settings).is_ok());

    settings.app_allowlist = vec!["Safari".to_string()];
    assert!(evaluate_app_guard("Safari", "com.apple.Safari", &settings).is_ok());
    assert!(evaluate_app_guard("Notes", "com.apple.Notes", &settings).is_err());
  }

  #[test]
  fn coordinate_normalization_maps_edges_and_origins() {
    assert_eq!(normalized_to_screen_coord(0.0, 0, 1440), 0);
    assert_eq!(normalized_to_screen_coord(1000.0, 0, 1440), 1439);
    assert_eq!(normalized_to_screen_coord(500.0, 100, 1001), 600);
    assert_eq!(normalized_to_screen_coord(-20.0, 10, 1000), 10);
    assert_eq!(normalized_to_screen_coord(1200.0, 10, 1000), 1009);
  }

  #[test]
  fn parse_desktop_action_blocks_supports_single_array_and_aliases() {
    let text = r#"先看下控件树：
```diehao-desktop
{"tool":"desktop_ui_tree","target":"Diehao macOS","args":{"max_nodes":40}}
```
忽略普通代码块：
```json
{"tool":"desktop_shell","args":{"command":"rm -rf /"}}
```
也支持数组：
```DIEHAO-DESKTOP
[
  {"name":"desktop_open","arguments":{"target":"Calculator"}},
  {"tool":"desktop_shell","args":{"command":"ls ~/Desktop"}}
]
```"#;
    let parsed = parse_desktop_action_blocks(text);
    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].tool, "desktop_ui_tree");
    assert_eq!(parsed[0].target.as_deref(), Some("Diehao macOS"));
    assert_eq!(parsed[0].args["max_nodes"], 40);
    assert_eq!(parsed[1].tool, "desktop_open");
    assert_eq!(parsed[1].target, None);
    assert_eq!(parsed[1].args["target"], "Calculator");
    assert_eq!(parsed[2].tool, "desktop_shell");
    assert_eq!(parsed[2].args["command"], "ls ~/Desktop");

    let flat_text = r#"```diehao-desktop
{"tool": "desktop_shell", "command": "ls -1 ~/Desktop", "timeout": 15}
```"#;
    let flat_parsed = parse_desktop_action_blocks(flat_text);
    assert_eq!(flat_parsed.len(), 1);
    assert_eq!(flat_parsed[0].tool, "desktop_shell");
    assert_eq!(flat_parsed[0].args["command"], "ls -1 ~/Desktop");
    assert_eq!(flat_parsed[0].args["timeout"], 15);
  }

  #[test]
  fn chat_desktop_step_caps_at_max_steps() {
    let key = "test:step:cap";
    reset_chat_desktop_session(key);
    assert_eq!(next_chat_desktop_step(key, 2), Some(1));
    assert_eq!(next_chat_desktop_step(key, 2), Some(2));
    assert_eq!(next_chat_desktop_step(key, 2), None);
    reset_chat_desktop_session(key);
    assert_eq!(next_chat_desktop_step(key, 0), Some(1));
    assert_eq!(next_chat_desktop_step(key, 0), Some(2));
    assert_eq!(next_chat_desktop_step(key, 0), Some(3));
  }

  #[test]
  fn webview_desktop_bridge_contains_rerender_and_history_dedup_guards() {
    let js = build_webview_desktop_bridge_js(Some("macOS"), &[], true);
    assert!(js.contains("hasBridgeResultAfter"));
    assert!(js.contains("executedFingerprints"));
    assert!(js.contains("__dh_desktop_exec_v1:"));
    assert!(js.contains("baselineUntil"));
    assert!(js.contains("inFlightJson"));
    assert!(js.contains("pendingBlocks"));
    assert!(js.contains("flushTimer"));
    assert!(js.contains("scanAll(true);"));
    assert!(!js.contains("scanAll(false)"));
  }

  #[test]
  fn global_queue_policy_and_serialization_work() {
    let mut settings = ComputerUseSettings::default();
    assert!(needs_global_queue("desktop_mouse", &settings));
    assert!(needs_global_queue("desktop_keyboard", &settings));
    assert!(needs_global_queue("desktop_screenshot", &settings));
    assert!(needs_global_queue("desktop_ui_tree", &settings));
    assert!(needs_global_queue("desktop_clipboard", &settings));
    assert!(!needs_global_queue("desktop_shell", &settings));
    assert!(!needs_global_queue("desktop_file", &settings));
    assert!(!needs_global_queue("desktop_browser", &settings));

    settings.serialize_shell_and_file = true;
    assert!(needs_global_queue("desktop_shell", &settings));
    assert!(needs_global_queue("desktop_file", &settings));
    assert!(!needs_global_queue("desktop_browser", &settings));

    #[cfg(desktop)]
    {
      let st = get_desktop_queue_status();
      assert!(!st.busy);
      assert_eq!(st.waiting_count, 0);
    }
  }

  #[cfg(desktop)]
  #[test]
  fn unwrap_redundant_powershell_wrapper_preserves_dollar_underscore() {
    let wrapped = r#"powershell -NoProfile -Command "Get-Process | Where-Object {$_.ProcessName -match 'dsh|node|python'}""#;
    assert_eq!(
      desktop_impl::unwrap_redundant_powershell_wrapper(wrapped),
      "Get-Process | Where-Object {$_.ProcessName -match 'dsh|node|python'}"
    );
    let plain = "Get-Process | Where-Object {$_.ProcessName -match 'node'}";
    assert_eq!(
      desktop_impl::unwrap_redundant_powershell_wrapper(plain),
      plain
    );
    let script = desktop_impl::build_powershell_utf8_script(wrapped);
    assert!(script.contains("$_.ProcessName"));
    assert!(script.contains("UTF8Encoding"));
  }
}
