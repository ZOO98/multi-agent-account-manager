use crate::group_transport;
use crate::group_transport::ResolvedMemberTransport;
use crate::note_agent;
use crate::platform::{self, current_platform_name, ProxyTestResult};
use crate::providers::{
  all_provider_infos, classify_top_level_url, is_verified_callback_origin, resolve_provider,
  NavigationDecision, ProviderId, ProviderInfo, ProviderSpec,
};
#[cfg(desktop)]
use crate::site_adapters::SiteAdapterConfig;
use crate::site_adapters::{self, SiteAdaptersSnapshot};
use crate::storage::GroupChatMessage;
use crate::storage::GroupThreadBinding;
#[cfg(desktop)]
use crate::storage::DirectApprovalOption;
use crate::storage::{
  base_account_key, cue_role_uid_from_key, detect_conflicts, format_cue_role_uuid,
  load_or_migrate_store, normalize_idle_reclaim_mins, normalize_max_warm_desktop_views,
  normalize_reply_sound_preset, normalize_ui_zoom_percent, normalize_uuid, now_ms,
  parse_cue_role_uuid, AccountKey, AccountRecord, AccountStorage, AccountsStoreFile,
  AiNoteActionKind, AiNoteActionRecord, AiNoteActionStatus, AppSettings, AuthState,
  CloudSyncProvider, ConflictItem, CueDirectChatRecord, CustomProviderRecord,
  DirectApprovalRequest, DirectChatTopic, ExternalAgentKind, ExternalAgentRecord, GroupAttachment,
  GroupChatRecord, GroupMediaAttachment, GroupMemberRole, GroupRelayTemplate,
  GroupRelayTemplateStep, GroupReplyStatus, GroupReplyTask, GroupSharedSkill, GroupTaskCard,
  GroupTaskCardStatus, GroupTaskKind, GroupWorkflowMode, MAX_GROUP_RELAY_HOPS, MessageWrites,
  NoteRecord, PromptTemplate, ProxyPool, QuotaDetail, SubscriptionNode, TaskDeliverable,
};
#[cfg_attr(not(desktop), allow(unused_imports))]
use serde::{Deserialize, Serialize};
#[cfg(desktop)]
use std::collections::VecDeque;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;
use tauri::{AppHandle, Emitter, Manager};
use tokio::sync::Mutex;
use url::Url;
use uuid::Uuid;

pub const APP_TITLE: &str = "叠号";
const MAX_GROUP_MEMBERS: usize = 30;
const BROWSER_LOGIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
const REVIEW_INLINE_CHAR_LIMIT: usize = 1200;
const REVIEW_FALLBACK_CHAR_LIMIT: usize = 4500;
#[cfg_attr(not(desktop), allow(dead_code))]
const AUTO_ROUTE_STICKY_MAX_USED_PCT: u8 = 85;
#[cfg_attr(not(desktop), allow(dead_code))]
const AUTO_ROUTE_COOLDOWN_MS: u64 = 120_000;
const LEFT_PANE_WIDTH: f64 = 340.0;
#[cfg_attr(not(desktop), allow(dead_code))]
const DESKTOP_WEBVIEW_TOP_OFFSET: f64 = 130.0;
#[cfg(desktop)]
const DESKTOP_RIGHT_DRAWER_WIDTH: f64 = 258.0;
#[cfg(desktop)]
const GROUP_MAX_CONCURRENT_WORKERS: usize = 6;
#[cfg(desktop)]
const MAX_CONCURRENT_PREWARMS: usize = 3;


#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CloudAutoPushOutcome {
  Skipped,
  Succeeded,
  RetryableError,
  FatalPassphrase(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CloudAutoPushTrigger {
  Dirty,
  Periodic,
  Immediate,
}

#[derive(Default)]
pub(super) struct CloudAutoPushState {
  last_push_at: Option<std::time::Instant>,
  consecutive_failures: u32,
  next_retry_at: Option<std::time::Instant>,
  fatal_passphrase: Option<String>,
}

mod webview_scripts;
use webview_scripts::*;

mod accounts_proxy;
mod auth_providers;
mod bridges_im;
mod cloud_sync;
mod direct_chat;
#[cfg(has_local_extensions)]
pub(crate) use direct_chat::ResolvedBrainTarget;
mod group_chat;
mod group_execution;
mod media_cache;
mod notes_desktop_tools;
mod webview_lifecycle;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPageError {
  pub provider_id: ProviderId,
  pub uuid: String,
  pub message: String,
}

#[cfg(desktop)]
#[cfg_attr(not(has_local_extensions), allow(dead_code))]
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopWebviewRectSpec {
  pub provider_id: String,
  pub uuid: String,
  pub x: f64,
  pub y: f64,
  pub width: f64,
  pub height: f64,
  #[serde(default)]
  pub zoom_percent: Option<u16>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagerSnapshot {
  #[serde(default)]
  pub state_version: u64,
  pub platform: &'static str,
  pub providers: Vec<ProviderInfo>,
  pub accounts: Vec<AccountRecord>,
  pub selected_provider_id: ProviderId,
  pub active_account: Option<AccountKey>,
  pub switching_account: Option<AccountKey>,
  pub warm_accounts: Vec<AccountKey>,
  pub last_committed: Option<AccountKey>,
  pub pending_cleanup: Vec<AccountKey>,
  pub conflicts: Vec<ConflictItem>,
  pub notice: Option<String>,
  pub modal_active: bool,
  pub settings: AppSettings,
  pub global_shortcut_active: bool,
  pub global_shortcut_error: Option<String>,
  pub group_chats: Vec<GroupChatRecord>,
  pub history_starts: HashMap<String, usize>,
  pub active_group_id: Option<String>,
  pub external_agents: Vec<ExternalAgentRecord>,
  pub cue_direct_chats: Vec<CueDirectChatRecord>,
  pub proxy_pools: Vec<ProxyPool>,
  pub account_errors: Vec<AccountPageError>,
  pub cue_browser_waiting_uuid: Option<String>,
  pub hark_browser_waiting_uuid: Option<String>,
  #[serde(default)]
  pub dot_browser_waiting_uuid: Option<String>,
  #[serde(default)]
  pub dot_oauth_authorize_url: Option<String>,
  #[serde(default)]
  pub gemini_browser_waiting_uuid: Option<String>,
  pub official_relay_url: Option<String>,
  pub official_server_url: Option<String>,
  #[serde(default)]
  pub protocol_capture_enabled: bool,
  #[serde(default)]
  pub custom_providers: Vec<CustomProviderRecord>,
  #[serde(default)]
  pub prompt_templates: Vec<PromptTemplate>,
  #[serde(default)]
  pub notes: Vec<NoteRecord>,
  #[serde(default)]
  pub self_hosted_sync_status: crate::self_hosted_sync::SelfHostedSyncStatus,
  #[serde(default)]
  pub local_device_id: String,
  #[serde(default)]
  pub local_device_name: String,
  #[serde(default)]
  pub remote_hosts: Vec<crate::storage::RemoteHostPresence>,
  #[serde(default)]
  pub remote_control_sync_allowed: bool,
  #[serde(default)]
  pub cloud_account: crate::storage::CloudAccountSnapshot,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyPoolNodeTestResult {
  #[serde(skip_serializing_if = "Option::is_none")]
  pub node_id: Option<String>,
  pub proxy: String,
  pub ok: bool,
  pub latency_ms: u64,
  pub message: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProxyHealthResult {
  pub provider_id: ProviderId,
  pub uuid: String,
  pub configured: bool,
  pub ok: bool,
  pub latency_ms: Option<u64>,
  pub message: String,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub route_label: Option<String>,
}

#[cfg(desktop)]
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadNoticeEvent {
  pub id: u64,
  pub filename: String,
  pub status: &'static str,
  pub error: Option<String>,
}

#[cfg(desktop)]
struct WarmDesktopEntry {
  account_key: AccountKey,
  view_instance_id: u64,
  webview_label: String,
  popup_label: Option<String>,
  paint_ready: bool,
  readiness: tokio::sync::watch::Sender<Result<bool, String>>,
  staged_painted: bool,
  navigation_reached: bool,
  load_gen: Arc<AtomicU64>,
  last_url: Option<Url>,
  captured_identity_hint: Option<String>,
  watcher_running: bool,
  probe_notify: Arc<tokio::sync::Notify>,
  last_used_ms: u64,
  alive_flag: Arc<AtomicBool>,
  suspended: Arc<AtomicBool>,
}

struct ActiveSessionSlot {
  account_key: AccountKey,
  view_instance_id: u64,
  #[cfg_attr(desktop, allow(dead_code))]
  switch_seq: u64,
  committed: bool,
}

#[cfg_attr(not(desktop), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AccountQuotaEval {
  depleted: bool,
  sticky_ok: bool,
  tier: u8,
  effective_used_pct: u8,
}

#[cfg_attr(not(desktop), allow(dead_code))]
fn is_quota_value_depleted(val: &str) -> bool {
  val.contains("用尽")
    || val.contains("耗尽")
    || val.contains("DEPLETED")
    || val.contains("剩余 0")
    || val.contains("剩余0")
}

#[cfg_attr(not(desktop), allow(dead_code))]
fn is_quota_value_low(val: &str) -> bool {
  val.contains("偏低") || val.contains("LOW")
}

#[cfg_attr(not(desktop), allow(dead_code))]
fn evaluate_account_quota(acc: &AccountRecord) -> AccountQuotaEval {
  if let Some(d) = &acc.quota_detail {
    let plan_used = d.plan_used_percent.map(|p| p.min(100));
    let plan_val = d.plan_value.as_str();
    let plan_depleted = plan_used.is_some_and(|p| p >= 100) || is_quota_value_depleted(plan_val);
    let plan_low = !plan_depleted
      && (plan_used.is_some_and(|p| p >= AUTO_ROUTE_STICKY_MAX_USED_PCT)
        || is_quota_value_low(plan_val));

    let has_extra = d.extra_label.is_some()
      || d.extra_value.is_some()
      || d.extra_used_percent.is_some();
    let extra_used = d.extra_used_percent.map(|p| p.min(100));
    let extra_val = d.extra_value.as_deref().unwrap_or("");
    let extra_depleted = has_extra
      && (extra_used.is_some_and(|p| p >= 100) || is_quota_value_depleted(extra_val));
    let extra_low = has_extra
      && !extra_depleted
      && (extra_used.is_some_and(|p| p >= AUTO_ROUTE_STICKY_MAX_USED_PCT)
        || is_quota_value_low(extra_val));
    let extra_is_cap = d.extra_label.as_deref().is_some_and(|lbl| {
      let lower = lbl.to_ascii_lowercase();
      lbl.contains('月')
        || lbl.contains('周')
        || lower.contains("monthly")
        || lower.contains("weekly")
    });

    if extra_is_cap {
      if plan_depleted || extra_depleted {
        return AccountQuotaEval {
          depleted: true,
          sticky_ok: false,
          tier: 4,
          effective_used_pct: 100,
        };
      }
      let effective_used_pct = plan_used.unwrap_or(0).max(extra_used.unwrap_or(0));
      let low = plan_low || extra_low;
      return AccountQuotaEval {
        depleted: false,
        sticky_ok: !low,
        tier: if low { 1 } else { 0 },
        effective_used_pct,
      };
    }

    if plan_depleted {
      if !has_extra || extra_depleted {
        return AccountQuotaEval {
          depleted: true,
          sticky_ok: false,
          tier: 4,
          effective_used_pct: 100,
        };
      }
      return AccountQuotaEval {
        depleted: false,
        sticky_ok: !extra_low,
        tier: if extra_low { 2 } else { 1 },
        effective_used_pct: extra_used.unwrap_or(if extra_low { 90 } else { 50 }),
      };
    }

    let sticky_ok = !plan_low;
    let effective_used_pct = plan_used.unwrap_or(if plan_low { 90 } else { 50 });
    return AccountQuotaEval {
      depleted: false,
      sticky_ok,
      tier: if plan_low { 1 } else { 0 },
      effective_used_pct,
    };
  }

  if let Some(rem) = acc.quota_percent {
    let used = 100u8.saturating_sub(rem.min(100));
    if used >= 100 || acc.quota_text.as_deref().is_some_and(is_quota_value_depleted) {
      return AccountQuotaEval {
        depleted: true,
        sticky_ok: false,
        tier: 4,
        effective_used_pct: 100,
      };
    }
    let low = used >= AUTO_ROUTE_STICKY_MAX_USED_PCT
      || acc.quota_text.as_deref().is_some_and(is_quota_value_low);
    return AccountQuotaEval {
      depleted: false,
      sticky_ok: !low,
      tier: if low { 1 } else { 0 },
      effective_used_pct: used,
    };
  }

  if let Some(txt) = acc.quota_text.as_deref() {
    if is_quota_value_depleted(txt) {
      return AccountQuotaEval {
        depleted: true,
        sticky_ok: false,
        tier: 4,
        effective_used_pct: 100,
      };
    }
    if is_quota_value_low(txt) {
      return AccountQuotaEval {
        depleted: false,
        sticky_ok: false,
        tier: 1,
        effective_used_pct: 90,
      };
    }
  }

  AccountQuotaEval {
    depleted: false,
    sticky_ok: true,
    tier: 3,
    effective_used_pct: 50,
  }
}

impl InnerState {
  #[cfg(desktop)]
  fn should_apply_webview_bounds(&self, label: &str, rect: (i32, i32, u32, u32)) -> bool {
    let mut cache = self.desktop_layout_cache.lock().unwrap_or_else(|e| e.into_inner());
    let next = Some(rect);
    if cache.get(label) == Some(&next) {
      false
    } else {
      cache.insert(label.to_string(), next);
      true
    }
  }

  #[cfg(desktop)]
  fn should_hide_webview(&self, label: &str) -> bool {
    let mut cache = self.desktop_layout_cache.lock().unwrap_or_else(|e| e.into_inner());
    if cache.get(label) == Some(&None) {
      false
    } else {
      cache.insert(label.to_string(), None);
      true
    }
  }

  #[cfg(desktop)]
  pub(crate) fn invalidate_webview_layout_cache(&self, label: &str) {
    let mut cache = self.desktop_layout_cache.lock().unwrap_or_else(|e| e.into_inner());
    cache.remove(label);
    let mut zcache = self.desktop_extra_zoom_cache.lock().unwrap_or_else(|e| e.into_inner());
    zcache.remove(label);
  }

  #[cfg(desktop)]
  fn should_apply_extra_zoom(&self, label: &str, target_zoom: f64, base_zoom: f64) -> bool {
    let mut cache = self.desktop_extra_zoom_cache.lock().unwrap_or_else(|e| e.into_inner());
    let prev = cache.get(label).copied().unwrap_or(base_zoom);
    if (prev - target_zoom).abs() <= 0.001 {
      false
    } else {
      if (target_zoom - base_zoom).abs() <= 0.001 {
        cache.remove(label);
      } else {
        cache.insert(label.to_string(), target_zoom);
      }
      true
    }
  }

  #[cfg(desktop)]
  fn take_reset_extra_zoom(&self, label: &str, base_zoom: f64) -> bool {
    let mut cache = self.desktop_extra_zoom_cache.lock().unwrap_or_else(|e| e.into_inner());
    cache
      .remove(label)
      .is_some_and(|prev| (prev - base_zoom).abs() > 0.001)
  }

  #[cfg(desktop)]
  pub(crate) fn record_extra_zoom_cache(&self, label: &str, applied_zoom: f64, base_zoom: f64) {
    let mut cache = self.desktop_extra_zoom_cache.lock().unwrap_or_else(|e| e.into_inner());
    if (applied_zoom - base_zoom).abs() <= 0.001 {
      cache.remove(label);
    } else {
      cache.insert(label.to_string(), applied_zoom);
    }
  }

  #[cfg(desktop)]
  pub(crate) fn clear_extra_zoom_cache(&self) {
    let mut cache = self.desktop_extra_zoom_cache.lock().unwrap_or_else(|e| e.into_inner());
    cache.clear();
  }

  pub(crate) fn persist(&mut self) -> Result<(), String> {
    self.storage.save(&mut self.store, MessageWrites::All)
  }

  pub(crate) fn persist_metadata(&mut self) -> Result<(), String> {
    self.storage.save(&mut self.store, MessageWrites::Unchanged)
  }

  fn persist_message(&mut self, id: &str) -> Result<(), String> {
    self.storage.save(&mut self.store, MessageWrites::Only(id))
  }

  fn persist_or_notify(&mut self, changes: MessageWrites<'_>) {
    if let Err(error) = self.storage.save(&mut self.store, changes) {
      self.notice = Some(error);
    }
  }
}

pub(crate) struct InnerState {
  storage: AccountStorage,
  pub(crate) app_data_dir: PathBuf,
  pub(crate) store: AccountsStoreFile,
  conflicts: Vec<ConflictItem>,
  selected_provider_id: ProviderId,
  active_slot: Option<ActiveSessionSlot>,
  last_active_per_provider: HashMap<ProviderId, AccountKey>,
  #[cfg(desktop)]
  warm_pool: HashMap<AccountKey, WarmDesktopEntry>,
  #[cfg(desktop)]
  prewarm_failed: HashSet<AccountKey>,
  #[cfg(desktop)]
  cookie_checked_at: HashMap<AccountKey, u64>,
  #[cfg(desktop)]
  in_flight_group_members: HashMap<AccountKey, usize>,
  recent_muse_activity_ms: HashMap<AccountKey, u64>,
  group_context_synced: HashMap<(String, AccountKey), (u64, u64)>,
  group_member_context_ids: HashMap<(String, AccountKey), HashSet<String>>,
  group_member_locks: HashMap<AccountKey, Arc<tokio::sync::Mutex<()>>>,
  group_commander_locks: HashMap<(String, String), std::sync::Weak<tokio::sync::Mutex<()>>>,
  #[cfg_attr(not(desktop), allow(dead_code))]
  group_channel_last_account: HashMap<(String, ProviderId), AccountKey>,
  #[cfg_attr(not(desktop), allow(dead_code))]
  account_last_assigned_ms: HashMap<AccountKey, u64>,
  #[cfg_attr(not(desktop), allow(dead_code))]
  account_cooldown_until_ms: HashMap<AccountKey, u64>,
  account_page_errors: HashMap<AccountKey, String>,
  cookie_identity_hints: HashMap<AccountKey, String>,
  recent_synced_cookie_keys: HashMap<AccountKey, u64>,
  cue_browser_waiting_uuid: Option<String>,
  hark_browser_waiting_uuid: Option<String>,
  dot_browser_waiting_uuid: Option<String>,
  dot_oauth_authorize_url: Option<String>,
  gemini_browser_waiting_uuid: Option<String>,
  xiaodou_pending_clear: HashSet<AccountKey>,
  xiaodou_sms_pre_cookies: HashMap<String, Vec<platform::ImportedCookieSpec>>,
  pub(crate) notice: Option<String>,
  modal_active: bool,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_drawer_open: bool,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_left_pane_width: f64,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_top_offset: f64,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_right_inset: f64,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_bottom_inset: f64,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_css_zoom_x: f64,
  #[cfg_attr(not(desktop), allow(dead_code))]
  desktop_css_zoom_y: f64,
  #[cfg(desktop)]
  #[cfg_attr(not(has_local_extensions), allow(dead_code))]
  desktop_extra_webviews: Vec<(AccountKey, f64, f64, f64, f64, Option<f64>)>,
  #[cfg(desktop)]
  #[cfg_attr(not(has_local_extensions), allow(dead_code))]
  desktop_extra_blocked: bool,
  #[cfg(desktop)]
  desktop_layout_cache: std::sync::Mutex<HashMap<String, Option<(i32, i32, u32, u32)>>>,
  #[cfg(desktop)]
  desktop_extra_zoom_cache: std::sync::Mutex<HashMap<String, f64>>,
  global_shortcut_active: bool,
  global_shortcut_error: Option<String>,
  active_group_id: Option<String>,
  lan_sync_cancel: Option<tokio::sync::oneshot::Sender<()>>,
  active_relay_drop: Option<crate::sync_bundle::ActiveRelayDrop>,
  pending_open_urls: HashMap<AccountKey, String>,
  protocol_capture_enabled: bool,
  self_hosted_sync_status: crate::self_hosted_sync::SelfHostedSyncStatus,
  pub(crate) remote_hosts: HashMap<String, crate::storage::RemoteHostPresence>,
  last_direct_stream_push_ms: HashMap<String, u64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedMediaPayload {
  pub filename: String,
  pub mime_type: String,
  pub size_bytes: u64,
  pub data_base64: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub text_content: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportProtocolCaptureResponse {
  pub filename: String,
  pub saved_path: Option<String>,
  pub app_data_path: String,
  pub download_id: Option<u64>,
  pub entry_count: usize,
  pub script_hint_count: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportSyncBundleResponse {
  pub snapshot: ManagerSnapshot,
  pub summary: crate::sync_bundle::SyncImportSummary,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportChatMarkdownResponse {
  pub filename: String,
  pub saved_path: Option<String>,
  pub download_id: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScanQrResult {
  pub content: String,
  pub cancelled: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct XiaodouQrStartResult {
  pub token: String,
  pub qr_data_url: String,
  pub expire_time: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct XiaodouQrPollResult {
  pub status: String,
  pub message: Option<String>,
  pub snapshot: Option<ManagerSnapshot>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct XiaodouSmsSendResponse {
  pub retry_after_secs: u64,
  pub message: String,
}

#[cfg(any(desktop, target_os = "android"))]
type CueLoginWaiter = tokio::sync::oneshot::Sender<Result<ManagerSnapshot, String>>;

#[cfg(any(desktop, target_os = "android"))]
struct PendingCueLogin {
  uuid: String,
  expires_at: std::time::Instant,
  waiter: CueLoginWaiter,
}

#[cfg(any(desktop, target_os = "android"))]
#[derive(Default)]
struct PendingCueLoginState {
  nonces: HashMap<String, PendingCueLogin>,
}

struct PendingHarkLogin {
  uuid: String,
  verifier: String,
  region: Option<String>,
  expires_at: std::time::Instant,
  #[cfg(any(desktop, target_os = "android"))]
  browser_url: String,
}

#[derive(Default)]
struct PendingHarkLoginState {
  nonces: HashMap<String, PendingHarkLogin>,
  #[cfg(mobile)]
  last_browser_open: Option<(String, u64)>,
}

impl PendingHarkLoginState {
  fn register(
    &mut self,
    uuid: &str,
    started: crate::protocol_hark::HarkSocialOAuthStart,
  ) -> (String, String) {
    let now = std::time::Instant::now();
    self.nonces.retain(|_, pending| pending.uuid != uuid && pending.expires_at > now);
    self.nonces.insert(
      started.pkce.nonce.clone(),
      PendingHarkLogin {
        uuid: uuid.to_string(),
        verifier: started.pkce.verifier,
        region: started.region,
        expires_at: now + BROWSER_LOGIN_TIMEOUT,
        #[cfg(any(desktop, target_os = "android"))]
        browser_url: started.browser_url.clone(),
      },
    );
    (started.pkce.nonce, started.browser_url)
  }

  #[cfg(any(desktop, target_os = "android"))]
  fn browser_url(&self, uuid: &str) -> Option<String> {
    let now = std::time::Instant::now();
    self.nonces.values()
      .find(|pending| pending.uuid == uuid && pending.expires_at > now)
      .map(|pending| pending.browser_url.clone())
  }
}

struct DotOAuthPending {
  uuid: String,
  state: String,
  code_verifier: String,
  redirect_uri: String,
  #[allow(dead_code)]
  auth_url: String,
  cancel_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

struct GeminiBrowserLoginPending {
  uuid: String,
  cancel_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

const MAX_PROTOCOL_AUTO_APPROVALS: usize = 24;

fn merge_protocol_reply_text(base: &str, incoming: &str) -> String {
  if base.trim().is_empty() {
    incoming.to_string()
  } else if incoming.trim().is_empty() {
    base.to_string()
  } else if incoming.starts_with(base) {
    incoming.to_string()
  } else {
    format!("{}\n\n{}", base.trim_end(), incoming)
  }
}

fn contains_ascii_word_phrase(haystack_lower: &str, phrase: &str) -> bool {
  let bytes = haystack_lower.as_bytes();
  let mut offset = 0usize;
  while let Some(pos) = haystack_lower[offset..].find(phrase) {
    let start = offset + pos;
    let end = start + phrase.len();
    let before_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
    let after_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
    if before_ok && after_ok {
      return true;
    }
    offset = start + 1;
  }
  false
}

fn is_dangerous_protocol_approval(approval: &DirectApprovalRequest) -> bool {
  if approval
    .options
    .iter()
    .any(|o| o.decision.trim_start().starts_with('{') || o.decision.contains("secretId"))
  {
    return true;
  }
  let hint = approval.display_hint.as_deref().unwrap_or("");
  let combined = format!("{} {}", approval.summary, hint);
  let cjk_terms = [
    "删除",
    "移除",
    "注销",
    "清空",
    "退出登录",
    "退出账户",
    "确认退出",
    "支付",
    "付款",
    "购买",
    "订阅",
    "充值",
    "转账",
    "密码",
    "更改邮箱",
    "停用",
    "封禁",
    "银行卡",
    "信用卡",
  ];
  if cjk_terms.iter().any(|t| combined.contains(t)) {
    return true;
  }
  let lower = combined.to_ascii_lowercase();
  let ascii_terms = [
    "delete",
    "remove",
    "logout",
    "log out",
    "sign out",
    "payment",
    "purchase",
    "billing",
    "checkout",
    "subscribe",
    "charge",
    "transfer",
    "password",
    "deactivate",
    "reset account",
    "cardfill",
    "card_fill",
    "credit card",
    "credential",
    "oauth_revoke",
    "account_delete",
    "rm -rf",
    "format_disk",
  ];
  ascii_terms
    .iter()
    .any(|t| contains_ascii_word_phrase(&lower, t))
}

pub(super) fn is_negative_approval_decision(raw: &str) -> bool {
  let clean = raw.trim();
  if clean.is_empty() {
    return false;
  }
  let low = clean.to_ascii_lowercase();
  low.contains("deny")
    || low.contains("reject")
    || low.contains("cancel")
    || low.contains("decline")
    || low.contains("block")
    || low.contains("refuse")
    || clean.contains("拒绝")
    || clean.contains("取消")
    || clean.contains("不允许")
    || clean.contains("不批准")
}

fn pick_protocol_auto_approve_decision(
  provider_id: &ProviderId,
  approval: &DirectApprovalRequest,
) -> Option<String> {
  if is_dangerous_protocol_approval(approval) {
    return None;
  }
  if !(provider_id.is_muse() || provider_id.is_hark()) {
    return None;
  }
  for target in [
    "allow_always",
    "allow_always_scoped",
    "always_allow",
    "approve_always",
    "always_approve",
    "allow_forever",
    "allow_permanent",
    "permit_always",
  ] {
    if let Some(opt) = approval
      .options
      .iter()
      .find(|o| !o.destructive && o.decision.trim().eq_ignore_ascii_case(target))
    {
      return Some(opt.decision.clone());
    }
  }
  let is_negative_text = |raw: &str| {
    let low = raw.to_ascii_lowercase();
    low.contains("deny")
      || low.contains("reject")
      || low.contains("block")
      || low.contains("decline")
      || low.contains("cancel")
      || low.contains("never")
      || raw.contains("拒绝")
      || raw.contains("不允许")
      || raw.contains("不批准")
      || raw.contains("禁止")
      || raw.contains("取消")
  };
  if let Some(opt) = approval.options.iter().find(|o| {
    if o.destructive || is_negative_text(&o.label) || is_negative_text(&o.decision) {
      return false;
    }
    let lbl = o.label.to_ascii_lowercase();
    o.label.contains("永久")
      || o.label.contains("始终")
      || o.label.contains("总是")
      || lbl.contains("always")
      || lbl.contains("forever")
      || lbl.contains("permanent")
  }) {
    return Some(opt.decision.clone());
  }
  for target in [
    "allow_session",
    "approve_session",
    "allow_conversation",
    "allow_once",
    "approve",
    "allow",
    "approve_once",
    "allow_this_time",
    "grant",
    "accept",
    "confirm",
  ] {
    if let Some(opt) = approval
      .options
      .iter()
      .find(|o| !o.destructive && o.decision.trim().eq_ignore_ascii_case(target))
    {
      return Some(opt.decision.clone());
    }
  }
  if let Some(opt) = approval.options.iter().find(|o| {
    if o.destructive || is_negative_text(&o.label) || is_negative_text(&o.decision) {
      return false;
    }
    let dec_low = o.decision.trim().to_ascii_lowercase();
    let lbl_low = o.label.trim().to_ascii_lowercase();
    dec_low.starts_with("allow")
      || dec_low.starts_with("approve")
      || matches!(dec_low.as_str(), "yes" | "ok" | "continue" | "confirm" | "accept")
      || o.label.contains("允许")
      || o.label.contains("同意")
      || o.label.contains("确认")
      || o.label.contains("继续")
      || o.label.contains("批准")
      || lbl_low == "yes"
      || lbl_low == "ok"
      || lbl_low == "continue"
  }) {
    return Some(opt.decision.clone());
  }
  if approval.options.is_empty() && provider_id.is_muse() {
    return Some("allow_once".to_string());
  }
  None
}

pub(super) fn pick_muse_auto_approve_decision(approval: &DirectApprovalRequest) -> Option<String> {
  pick_protocol_auto_approve_decision(&ProviderId::muse(), approval)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn auto_resolve_protocol_approvals(
  provider_id: &ProviderId,
  proxy_url: Option<&Url>,
  cookie_header: &str,
  bound_thread_url: Option<&str>,
  auto_approve_flag: &AtomicBool,
  allow_auto_approve: bool,
  initial_outcome: crate::protocol_client::ProtocolOutcome<crate::protocol_client::ProtocolReply>,
  progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
) -> crate::protocol_client::ProtocolOutcome<crate::protocol_client::ProtocolReply> {
  if !allow_auto_approve || !(provider_id.is_muse() || provider_id.is_hark()) {
    return initial_outcome;
  }
  let mut base_text = String::new();
  let mut last_thread_url = bound_thread_url.map(ToString::to_string);
  let mut seen_ids = HashSet::new();
  let mut rounds = 0usize;
  let mut outcome = initial_outcome;

  while let crate::protocol_client::ProtocolOutcome::NeedsApproval {
    partial_text,
    thread_url,
    approval,
  } = outcome
  {
    base_text = merge_protocol_reply_text(&base_text, &partial_text);
    if let Some(u) = thread_url {
      last_thread_url = Some(u);
    }
    if !auto_approve_flag.load(Ordering::SeqCst)
      || rounds >= MAX_PROTOCOL_AUTO_APPROVALS
      || approval.approval_id.trim().is_empty()
      || !seen_ids.insert(approval.approval_id.clone())
    {
      return crate::protocol_client::ProtocolOutcome::NeedsApproval {
        partial_text: base_text,
        thread_url: last_thread_url,
        approval,
      };
    }
    let Some(decision) = pick_protocol_auto_approve_decision(provider_id, &approval) else {
      return crate::protocol_client::ProtocolOutcome::NeedsApproval {
        partial_text: base_text,
        thread_url: last_thread_url,
        approval,
      };
    };
    rounds += 1;
    eprintln!(
      "[protocol-auto-approve] {:?} round={} aid={} decision={}",
      provider_id, rounds, approval.approval_id, decision
    );

    let (step_tx, step_handle) = if let Some(ref outer_tx) = progress_tx {
      let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
      let outer = outer_tx.clone();
      let base_snapshot = base_text.clone();
      let handle = tauri::async_runtime::spawn(async move {
        while let Some(chunk) = rx.recv().await {
          let _ = outer.send(merge_protocol_reply_text(&base_snapshot, &chunk));
        }
      });
      (Some(tx), Some(handle))
    } else {
      (None, None)
    };

    let next_outcome = if provider_id.is_muse() {
      let muse_sid = last_thread_url
        .as_deref()
        .and_then(crate::protocol_muse::parse_muse_session_id_from_thread_url)
        .or_else(|| {
          approval
            .conversation_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
        });
      let pick_fn = |req: &DirectApprovalRequest| {
        pick_protocol_auto_approve_decision(&ProviderId::muse(), req)
      };
      let inline_aa = crate::protocol_muse::MuseInlineAutoApprove {
        enabled: auto_approve_flag,
        max_rounds: MAX_PROTOCOL_AUTO_APPROVALS,
        pick_decision: &pick_fn,
      };
      Box::pin(crate::protocol_muse::resolve_approval_and_resume_in_session_with_auto_approve(
        proxy_url,
        cookie_header,
        muse_sid.as_deref(),
        &approval.approval_id,
        &decision,
        approval.message_revision,
        approval.allow_always_scope.as_deref(),
        Some(&seen_ids),
        step_tx,
        Some(&inline_aa),
      ))
      .await
    } else {
      let cid = approval
        .conversation_id
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(ToString::to_string)
        .or_else(|| {
          last_thread_url
            .as_deref()
            .and_then(crate::protocol_hark::parse_hark_cid_from_thread_url)
        })
        .unwrap_or_default();
      let did = approval.dispatch_id.as_deref().unwrap_or("");
      crate::protocol_hark::resolve_approval_and_resume_with_ignored(
        proxy_url,
        cookie_header,
        &cid,
        did,
        &approval.approval_id,
        &decision,
        Some(&seen_ids),
        step_tx,
      )
      .await
    };

    if let Some(handle) = step_handle {
      let _ = handle.await;
    }
    outcome = next_outcome;
  }

  match outcome {
    crate::protocol_client::ProtocolOutcome::Ok(mut reply) => {
      reply.text = merge_protocol_reply_text(&base_text, &reply.text);
      if reply.thread_url.is_none() {
        reply.thread_url = last_thread_url;
      }
      crate::protocol_client::ProtocolOutcome::Ok(reply)
    }
    other => other,
  }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationClickTarget {
  pub kind: String,
  pub provider_id: Option<String>,
  pub account_uuid: Option<String>,
  pub group_id: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AiReplyNotificationPayload {
  pub kind: String,
  pub title: String,
  pub body: String,
  pub provider_id: Option<String>,
  pub account_uuid: Option<String>,
  pub group_id: Option<String>,
  pub play_sound: bool,
  pub show_popup: bool,
  pub only_when_background: bool,
  pub window_focused: bool,
}

#[derive(Debug, Clone)]
struct RemoteToolExecResult {
  ok: bool,
  text: String,
  screenshot_jpeg_b64: Option<String>,
  outbound_file_name: Option<String>,
  outbound_file_blob_sha256: Option<String>,
  outbound_file_mime: Option<String>,
  outbound_file_size_bytes: Option<u64>,
}

pub struct SessionManager {
  current_seq: Arc<AtomicU64>,
  active_view_id: Arc<AtomicU64>,
  #[cfg(desktop)]
  visible_extra_view_ids: Arc<std::sync::Mutex<HashSet<u64>>>,
  view_counter: AtomicU64,
  last_sync_timestamp: AtomicU64,
  minimize_to_tray: AtomicBool,
  pub(crate) auto_approve: AtomicBool,
  ui_zoom_percent: AtomicU16,
  protocol_capture: AtomicBool,
  main_window_focused: AtomicBool,
  ui_english: AtomicBool,
  notification_seq: std::sync::atomic::AtomicI32,
  notification_targets: std::sync::Mutex<HashMap<i32, NotificationClickTarget>>,
  alerted_account_states: std::sync::Mutex<HashSet<(AccountKey, String)>>,
  store_mutation_version: AtomicU64,
  last_pushed_mutation_version: AtomicU64,
  auth_sync_push_seq: AtomicU64,
  last_resume_pull_ms: AtomicU64,
  last_events_resume_pull_ms: AtomicU64,
  webdav_sync_lock: tokio::sync::Mutex<()>,
  cloud_push_state: std::sync::Mutex<CloudAutoPushState>,
  sync_cookie_cache: std::sync::Mutex<HashMap<String, Vec<crate::platform::ImportedCookieSpec>>>,
  #[cfg(desktop)]
  download_counter: AtomicU64,
  #[cfg(desktop)]
  recent_downloads: std::sync::Mutex<HashMap<u64, PathBuf>>,
  #[cfg(desktop)]
  download_directory: std::sync::RwLock<Option<PathBuf>>,
  #[cfg(desktop)]
  group_worker_semaphore: Arc<tokio::sync::Semaphore>,
  #[cfg(windows)]
  windows_cookie_read_semaphore: Arc<tokio::sync::Semaphore>,
  protocol_cookie_read_lock: tokio::sync::Mutex<()>,
  windows_protocol_cookie_cache: std::sync::Mutex<HashMap<AccountKey, (String, u64)>>,
  #[cfg(any(desktop, target_os = "android"))]
  cue_login_state: std::sync::Mutex<PendingCueLoginState>,
  hark_login_state: std::sync::Mutex<PendingHarkLoginState>,
  dot_oauth_pending: std::sync::Mutex<Option<DotOAuthPending>>,
  gemini_browser_pending: std::sync::Mutex<Option<GeminiBrowserLoginPending>>,
  direct_inflight_cancels:
    std::sync::Mutex<HashMap<(ProviderId, String, String), tokio::sync::oneshot::Sender<()>>>,
  cue_listeners: std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
  pub(crate) cue_account_turn_locks: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
  group_cue_watchers: std::sync::Mutex<HashMap<(String, String), tokio::sync::watch::Sender<bool>>>,
  group_muse_watchers: std::sync::Mutex<HashMap<(String, String), tokio::sync::watch::Sender<bool>>>,
  dot_followup_watchers: std::sync::Mutex<HashMap<String, (String, tokio::sync::watch::Sender<bool>)>>,
  group_webview_interactions:
    std::sync::Mutex<HashMap<String, tokio::sync::oneshot::Sender<(String, Option<String>)>>>,
  remote_tool_waiters:
    std::sync::Mutex<HashMap<String, tokio::sync::oneshot::Sender<RemoteToolExecResult>>>,
  remote_group_relay_waiters:
    std::sync::Mutex<HashMap<String, tokio::sync::oneshot::Sender<Result<String, String>>>>,
  inflight_remote_direct_ids: std::sync::Mutex<HashSet<String>>,
  #[cfg(desktop)]
  browser_bridge: Arc<crate::browser_bridge::BrowserBridgeRuntime>,
  #[cfg(desktop)]
  local_mcp: Arc<crate::mcp_bridge::LocalMcpServerRuntime>,
  #[cfg(desktop)]
  #[cfg_attr(not(has_local_extensions), allow(dead_code))]
  pub(crate) im_channels: Arc<crate::im_channel::ImChannelRuntime>,
  self_hosted_rt: Arc<crate::self_hosted_sync::SelfHostedRealtimeRuntime>,
  group_stop_versions: std::sync::Mutex<HashMap<String, u64>>,
  in_flight_protocol_muse: std::sync::Mutex<HashMap<AccountKey, usize>>,
  pub(crate) inner: Mutex<InnerState>,
}

struct MuseInFlightGuard<'a> {
  map: &'a std::sync::Mutex<HashMap<AccountKey, usize>>,
  key: AccountKey,
}

impl<'a> MuseInFlightGuard<'a> {
  fn enter(map: &'a std::sync::Mutex<HashMap<AccountKey, usize>>, key: AccountKey) -> Self {
    if let Ok(mut guard) = map.lock() {
      *guard.entry(key.clone()).or_insert(0) += 1;
    }
    Self { map, key }
  }
}

impl Drop for MuseInFlightGuard<'_> {
  fn drop(&mut self) {
    if let Ok(mut guard) = self.map.lock() {
      if let Some(cnt) = guard.get_mut(&self.key) {
        *cnt = cnt.saturating_sub(1);
        if *cnt == 0 {
          guard.remove(&self.key);
        }
      }
    }
  }
}

fn bootstrap_default_true() -> bool {
  true
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapSyncConfig {
  server_url: String,
  #[serde(default)]
  user_id: String,
  username: String,
  access_token: String,
  sync_passphrase: String,
  #[serde(default)]
  plan: String,
  #[serde(default)]
  plan_expires_at_ms: u64,
  #[serde(default)]
  max_devices: u32,
  #[serde(default = "bootstrap_default_true")]
  auto_include_proxy: bool,
  #[serde(default = "bootstrap_default_true")]
  auto_include_full_config: bool,
}

pub(crate) fn apply_bootstrap_sync_from_b64(store: &mut AccountsStoreFile, raw_b64: &str) -> bool {
  let clean_b64 = raw_b64.trim();
  if clean_b64.is_empty() {
    return false;
  }
  let is_fresh = store.accounts.is_empty()
    && store.external_agents.is_empty()
    && store.settings.webdav.url.trim().is_empty()
    && store.settings.webdav.auth_token.trim().is_empty()
    && !store.cloud_account.is_logged_in();
  if !is_fresh {
    return false;
  }
  use base64::Engine as _;
  let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(clean_b64) else {
    return false;
  };
  let Ok(cfg) = serde_json::from_slice::<BootstrapSyncConfig>(&bytes) else {
    return false;
  };
  let Ok(server_url) = crate::self_hosted_sync::normalize_self_hosted_url(&cfg.server_url) else {
    return false;
  };
  let username = cfg.username.trim().to_string();
  let access_token = cfg.access_token.trim().to_string();
  let sync_passphrase = cfg.sync_passphrase.trim().to_string();
  if username.is_empty() || access_token.is_empty() || sync_passphrase.chars().count() < 4 {
    return false;
  }
  let local_device_id = store.settings.webdav.ensure_device_id();
  store.cloud_account.server_url = server_url.clone();
  store.cloud_account.user_id = cfg.user_id.trim().to_string();
  store.cloud_account.username = username.clone();
  store.cloud_account.device_id = local_device_id.clone();
  store.cloud_account.access_token = access_token.clone();
  store.cloud_account.plan = cfg.plan.trim().to_string();
  store.cloud_account.plan_expires_at_ms = cfg.plan_expires_at_ms;
  store.cloud_account.max_devices = cfg.max_devices;
  store.cloud_account.logged_in_at_ms = now_ms();

  let w = &mut store.settings.webdav;
  w.provider = CloudSyncProvider::SelfHosted;
  w.url = server_url;
  w.username = username;
  w.auth_token = access_token;
  w.sync_passphrase = sync_passphrase;
  w.sync_device_id = local_device_id;
  w.auto_sync_enabled = true;
  w.auto_pull_on_startup = true;
  w.auto_pull_on_resume = true;
  w.sync_realtime_enabled = true;
  w.auto_include_proxy = cfg.auto_include_proxy;
  w.auto_include_full_config = cfg.auto_include_full_config;
  true
}

impl SessionManager {
  pub(crate) fn has_inflight_relay_tasks(&self) -> bool {
    let has_group = self
      .remote_group_relay_waiters
      .lock()
      .map(|m| !m.is_empty())
      .unwrap_or(false);
    let has_direct = self
      .inflight_remote_direct_ids
      .lock()
      .map(|m| !m.is_empty())
      .unwrap_or(false);
    has_group || has_direct
  }

  pub fn new(app_data_dir: PathBuf) -> Self {
    crate::observability::init(app_data_dir.clone());
    let mut loaded = load_or_migrate_store(&app_data_dir.join("accounts.json"));
    crate::observability::set_telemetry_enabled(loaded.store.settings.telemetry_enabled);
    crate::observability::log_event(
      "INFO",
      "app",
      &format!(
        "startup version={} platform={} arch={}",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH
      ),
    );
    crate::observability::record_feature("app.launch");
    let mut startup_store_dirty = false;
    let prev_device_id = loaded.store.settings.webdav.sync_device_id.clone();
    let _local_device_id = loaded.store.settings.webdav.ensure_device_id();
    if loaded.store.settings.webdav.sync_device_id != prev_device_id {
      startup_store_dirty = true;
    }
    if let Some(bootstrap_b64) = option_env!("DIEHAO_BOOTSTRAP_SYNC_B64") {
      if apply_bootstrap_sync_from_b64(&mut loaded.store, bootstrap_b64) {
        startup_store_dirty = true;
        crate::observability::log_event("INFO", "sync", "applied compile-time bootstrap sync config");
      }
    }
    #[cfg(desktop)]
    {
      let local_device_name = crate::self_hosted_sync::default_device_name();
      for ext in &mut loaded.store.external_agents {
        if ext.requires_host_binding() && ext.host_device_id.is_none() {
          ext.host_device_id = Some(_local_device_id.clone());
          ext.host_device_name = Some(local_device_name.clone());
          startup_store_dirty = true;
        }
      }
    }
    crate::providers::sync_custom_providers(&loaded.store.custom_providers);
    for acc in &mut loaded.store.accounts {
      if acc.provider_id.is_dot() && !acc.lightweight_chat {
        acc.lightweight_chat = true;
        startup_store_dirty = true;
      }
      if acc.provider_id.is_custom() {
        let needs_fix = acc.auth_state != AuthState::Authenticated
          || acc.cookie_expires_at_ms.is_some()
          || acc.cookie_session_only
          || (acc.auto_alias && acc.alias == "待登录账号");
        if needs_fix {
          acc.auth_state = AuthState::Authenticated;
          acc.cookie_expires_at_ms = None;
          acc.cookie_session_only = false;
          if acc.auto_alias && acc.alias == "待登录账号" {
            acc.alias = resolve_provider(&acc.provider_id)
              .map(|s| s.info.short_name)
              .filter(|s| !s.trim().is_empty())
              .unwrap_or_else(|| "自定义账号".to_string());
            acc.auto_alias = false;
          }
          startup_store_dirty = true;
        }
      }
    }
    if startup_store_dirty && loaded.storage.error().is_none() {
      if let Err(error) = loaded.storage.save(&mut loaded.store, MessageWrites::Unchanged) {
        loaded.startup_notice = Some(error);
      }
    }
    let initial_minimize = loaded.store.settings.minimize_to_tray;
    #[cfg(desktop)]
    crate::platform::set_prevent_sleep(loaded.store.settings.prevent_sleep);
    let initial_auto_approve = loaded.store.settings.auto_approve;
    let initial_ui_zoom = normalize_ui_zoom_percent(loaded.store.settings.ui_zoom_percent);
    let initial_provider = loaded
      .store
      .last_committed
      .as_ref()
      .map(|k| k.provider_id.clone())
      .filter(|pid| {
        resolve_provider(pid).is_some_and(|spec| spec.info.enabled)
      })
      .unwrap_or_else(ProviderId::muse);
    #[cfg(desktop)]
    let initial_bridge_cfg = loaded.store.settings.browser_bridge.clone();
    #[cfg(desktop)]
    let browser_bridge =
      crate::browser_bridge::BrowserBridgeRuntime::new(app_data_dir.clone(), initial_bridge_cfg);
    #[cfg(desktop)]
    let local_mcp =
      crate::mcp_bridge::LocalMcpServerRuntime::new(loaded.store.settings.local_mcp.clone());
    #[cfg(desktop)]
    let im_channels = crate::im_channel::ImChannelRuntime::new();
    let self_hosted_rt = crate::self_hosted_sync::SelfHostedRealtimeRuntime::new();

    Self {
      current_seq: Arc::new(AtomicU64::new(1)),
      active_view_id: Arc::new(AtomicU64::new(0)),
      #[cfg(desktop)]
      visible_extra_view_ids: Arc::new(std::sync::Mutex::new(HashSet::new())),
      view_counter: AtomicU64::new(1),
      last_sync_timestamp: AtomicU64::new(0),
      minimize_to_tray: AtomicBool::new(initial_minimize),
      auto_approve: AtomicBool::new(initial_auto_approve),
      ui_zoom_percent: AtomicU16::new(initial_ui_zoom),
      protocol_capture: AtomicBool::new(false),
      main_window_focused: AtomicBool::new(true),
      ui_english: AtomicBool::new(false),
      notification_seq: std::sync::atomic::AtomicI32::new(100),
      notification_targets: std::sync::Mutex::new(HashMap::new()),
      alerted_account_states: std::sync::Mutex::new(HashSet::new()),
      store_mutation_version: AtomicU64::new(0),
      last_pushed_mutation_version: AtomicU64::new(0),
      auth_sync_push_seq: AtomicU64::new(0),
      last_resume_pull_ms: AtomicU64::new(0),
      last_events_resume_pull_ms: AtomicU64::new(0),
      webdav_sync_lock: tokio::sync::Mutex::new(()),
      cloud_push_state: std::sync::Mutex::new(CloudAutoPushState::default()),
      sync_cookie_cache: std::sync::Mutex::new(HashMap::new()),
      #[cfg(desktop)]
      download_counter: AtomicU64::new(1),
      #[cfg(desktop)]
      recent_downloads: std::sync::Mutex::new(HashMap::new()),
      #[cfg(desktop)]
      download_directory: std::sync::RwLock::new(loaded.store.settings.download_directory.clone()),
      #[cfg(desktop)]
      group_worker_semaphore: Arc::new(tokio::sync::Semaphore::new(GROUP_MAX_CONCURRENT_WORKERS)),
      #[cfg(windows)]
      windows_cookie_read_semaphore: Arc::new(tokio::sync::Semaphore::new(2)),
      protocol_cookie_read_lock: tokio::sync::Mutex::new(()),
      windows_protocol_cookie_cache: std::sync::Mutex::new(HashMap::new()),
      #[cfg(any(desktop, target_os = "android"))]
      cue_login_state: std::sync::Mutex::new(PendingCueLoginState::default()),
      hark_login_state: std::sync::Mutex::new(PendingHarkLoginState::default()),
      dot_oauth_pending: std::sync::Mutex::new(None),
      gemini_browser_pending: std::sync::Mutex::new(None),
      direct_inflight_cancels: std::sync::Mutex::new(HashMap::new()),
      cue_listeners: std::sync::Mutex::new(HashMap::new()),
      cue_account_turn_locks: std::sync::Mutex::new(HashMap::new()),
      group_cue_watchers: std::sync::Mutex::new(HashMap::new()),
      group_muse_watchers: std::sync::Mutex::new(HashMap::new()),
      dot_followup_watchers: std::sync::Mutex::new(HashMap::new()),
      group_webview_interactions: std::sync::Mutex::new(HashMap::new()),
      remote_tool_waiters: std::sync::Mutex::new(HashMap::new()),
      remote_group_relay_waiters: std::sync::Mutex::new(HashMap::new()),
      inflight_remote_direct_ids: std::sync::Mutex::new(HashSet::new()),
      #[cfg(desktop)]
      browser_bridge,
      #[cfg(desktop)]
      local_mcp,
      #[cfg(desktop)]
      im_channels,
      self_hosted_rt,
      group_stop_versions: std::sync::Mutex::new(HashMap::new()),
      in_flight_protocol_muse: std::sync::Mutex::new(HashMap::new()),
      inner: Mutex::new(InnerState {
        storage: loaded.storage,
        app_data_dir,
        store: loaded.store,
        conflicts: loaded.conflicts,
        selected_provider_id: initial_provider,
        active_slot: None,
        last_active_per_provider: HashMap::new(),
        #[cfg(desktop)]
        warm_pool: HashMap::new(),
        #[cfg(desktop)]
        prewarm_failed: HashSet::new(),
        #[cfg(desktop)]
        cookie_checked_at: HashMap::new(),
        #[cfg(desktop)]
        in_flight_group_members: HashMap::new(),
        recent_muse_activity_ms: HashMap::new(),
        group_context_synced: HashMap::new(),
        group_member_context_ids: HashMap::new(),
        group_member_locks: HashMap::new(),
        group_commander_locks: HashMap::new(),
        group_channel_last_account: HashMap::new(),
        account_last_assigned_ms: HashMap::new(),
        account_cooldown_until_ms: HashMap::new(),
        account_page_errors: HashMap::new(),
        cookie_identity_hints: HashMap::new(),
        recent_synced_cookie_keys: HashMap::new(),
        cue_browser_waiting_uuid: None,
        hark_browser_waiting_uuid: None,
        dot_browser_waiting_uuid: None,
        dot_oauth_authorize_url: None,
        gemini_browser_waiting_uuid: None,
        xiaodou_pending_clear: HashSet::new(),
        xiaodou_sms_pre_cookies: HashMap::new(),
        notice: loaded.startup_notice,
        modal_active: false,
        desktop_drawer_open: false,
        desktop_left_pane_width: LEFT_PANE_WIDTH,
        desktop_top_offset: DESKTOP_WEBVIEW_TOP_OFFSET,
        desktop_right_inset: 0.0,
        desktop_bottom_inset: 0.0,
        desktop_css_zoom_x: (initial_ui_zoom as f64) / 100.0,
        desktop_css_zoom_y: (initial_ui_zoom as f64) / 100.0,
        #[cfg(desktop)]
        desktop_extra_webviews: Vec::new(),
        #[cfg(desktop)]
        desktop_extra_blocked: false,
        #[cfg(desktop)]
        desktop_layout_cache: std::sync::Mutex::new(HashMap::new()),
        #[cfg(desktop)]
        desktop_extra_zoom_cache: std::sync::Mutex::new(HashMap::new()),
        global_shortcut_active: false,
        global_shortcut_error: None,
        active_group_id: None,
        lan_sync_cancel: None,
        active_relay_drop: None,
        pending_open_urls: HashMap::new(),
        protocol_capture_enabled: false,
        self_hosted_sync_status: Default::default(),
        remote_hosts: HashMap::new(),
        last_direct_stream_push_ms: HashMap::new(),
      }),
    }
  }

  pub(super) fn group_stop_version(&self, group_id: &str) -> u64 {
    self
      .group_stop_versions
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .get(group_id)
      .copied()
      .unwrap_or(0)
  }

  pub(super) fn bump_group_stop_version(&self, group_id: &str) -> u64 {
    let mut map = self
      .group_stop_versions
      .lock()
      .unwrap_or_else(|e| e.into_inner());
    let next = map.get(group_id).copied().unwrap_or(0).saturating_add(1);
    map.insert(group_id.to_string(), next);
    next
  }

  pub(crate) async fn acquire_account_protocol_channel(
    &self,
    key: &AccountKey,
  ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    if key.provider_id.is_external() {
      return None;
    }
    let lock = {
      let mut locked = self.inner.lock().await;
      Arc::clone(locked.group_member_locks.entry(base_account_key(key)).or_default())
    };
    Some(lock.lock_owned().await)
  }

  #[allow(dead_code)]
  pub(crate) async fn lock_muse_turn(
    &self,
    key: &AccountKey,
  ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    self.acquire_account_protocol_channel(key).await
  }

  async fn send_muse_protocol_with_tracking(
    &self,
    key: &AccountKey,
    proxy_url: Option<&Url>,
    cookie_header: &str,
    prompt: &str,
    attachments: &[crate::protocol_client::DirectUploadAttachment],
    progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    checkpoint: Option<crate::protocol_client::SubmissionCheckpoint<'_, bool>>,
  ) -> crate::protocol_client::ProtocolOutcome<crate::protocol_client::ProtocolReply> {
    let base_key = base_account_key(key);
    let _in_flight_guard = MuseInFlightGuard::enter(&self.in_flight_protocol_muse, base_key.clone());
    {
      let mut locked = self.inner.lock().await;
      locked.recent_muse_activity_ms.insert(base_key.clone(), now_ms());
    }
    let muse_auto = crate::protocol_muse::MuseInlineAutoApprove {
      enabled: &self.auto_approve,
      max_rounds: MAX_PROTOCOL_AUTO_APPROVALS,
      pick_decision: &pick_muse_auto_approve_decision,
    };
    let res = Box::pin(crate::protocol_muse::send_and_stream_reply_with_auto_approve(
      proxy_url,
      cookie_header,
      prompt,
      attachments,
      progress_tx,
      Some(&muse_auto),
      checkpoint,
    ))
    .await;
    drop(_in_flight_guard);
    let mut locked = self.inner.lock().await;
    let now = now_ms();
    locked.recent_muse_activity_ms.insert(base_key, now);
    locked
      .recent_muse_activity_ms
      .retain(|_, ts| now.saturating_sub(*ts) <= 300_000);
    res
  }

  #[allow(clippy::too_many_arguments)]
  pub(crate) async fn send_muse_side_chat_with_tracking(
    &self,
    key: &AccountKey,
    title: &str,
    proxy_url: Option<&Url>,
    cookie_header: &str,
    prompt: &str,
    attachments: &[crate::protocol_client::DirectUploadAttachment],
    progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    checkpoint: Option<crate::protocol_client::SubmissionCheckpoint<'_, bool>>,
  ) -> crate::protocol_client::ProtocolOutcome<crate::protocol_client::ProtocolReply> {
    let base_key = base_account_key(key);
    let _in_flight_guard = MuseInFlightGuard::enter(&self.in_flight_protocol_muse, base_key.clone());
    {
      let mut locked = self.inner.lock().await;
      locked.recent_muse_activity_ms.insert(base_key.clone(), now_ms());
    }
    let muse_auto = crate::protocol_muse::MuseInlineAutoApprove {
      enabled: &self.auto_approve,
      max_rounds: MAX_PROTOCOL_AUTO_APPROVALS,
      pick_decision: &pick_muse_auto_approve_decision,
    };
    let res = Box::pin(crate::protocol_muse::send_side_chat_stream_reply(
      &key.uuid,
      title,
      proxy_url,
      cookie_header,
      prompt,
      attachments,
      progress_tx,
      Some(&muse_auto),
      checkpoint,
    ))
    .await;
    drop(_in_flight_guard);
    let mut locked = self.inner.lock().await;
    let now = now_ms();
    locked.recent_muse_activity_ms.insert(base_key, now);
    locked
      .recent_muse_activity_ms
      .retain(|_, ts| now.saturating_sub(*ts) <= 300_000);
    res
  }

  #[allow(clippy::too_many_arguments)]
  pub(crate) async fn send_muse_group_protocol_with_tracking(
    &self,
    key: &AccountKey,
    group_title: &str,
    bound_thread_url: Option<&str>,
    proxy_url: Option<&Url>,
    cookie_header: &str,
    prompt: &str,
    attachments: &[crate::protocol_client::DirectUploadAttachment],
    progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    checkpoint: Option<crate::protocol_client::SubmissionCheckpoint<'_, bool>>,
  ) -> (
    crate::protocol_client::ProtocolOutcome<crate::protocol_client::ProtocolReply>,
    Option<String>,
  ) {
    let base_key = base_account_key(key);
    let _in_flight_guard = MuseInFlightGuard::enter(&self.in_flight_protocol_muse, base_key.clone());
    {
      let mut locked = self.inner.lock().await;
      locked.recent_muse_activity_ms.insert(base_key.clone(), now_ms());
    }
    let muse_auto = crate::protocol_muse::MuseInlineAutoApprove {
      enabled: &self.auto_approve,
      max_rounds: MAX_PROTOCOL_AUTO_APPROVALS,
      pick_decision: &pick_muse_auto_approve_decision,
    };
    let res = Box::pin(crate::protocol_muse::send_group_session_stream_reply_with_thread(
      &key.uuid,
      group_title,
      bound_thread_url,
      proxy_url,
      cookie_header,
      prompt,
      attachments,
      progress_tx,
      Some(&muse_auto),
      checkpoint,
    ))
    .await;
    drop(_in_flight_guard);
    let mut locked = self.inner.lock().await;
    let now = now_ms();
    locked.recent_muse_activity_ms.insert(base_key, now);
    locked
      .recent_muse_activity_ms
      .retain(|_, ts| now.saturating_sub(*ts) <= 300_000);
    res
  }

  #[allow(clippy::too_many_arguments)]
  pub(crate) async fn resolve_muse_approval_with_tracking(
    &self,
    key: &AccountKey,
    proxy_url: Option<&Url>,
    cookie_header: &str,
    session_id: Option<&str>,
    approval_id: &str,
    decision: &str,
    expected_message_revision: Option<i64>,
    allow_always_scope: Option<&str>,
    progress_tx: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    allow_inline_auto: bool,
  ) -> crate::protocol_client::ProtocolOutcome<crate::protocol_client::ProtocolReply> {
    let base_key = base_account_key(key);
    let _in_flight_guard = MuseInFlightGuard::enter(&self.in_flight_protocol_muse, base_key.clone());
    {
      let mut locked = self.inner.lock().await;
      locked.recent_muse_activity_ms.insert(base_key.clone(), now_ms());
    }
    let muse_auto = crate::protocol_muse::MuseInlineAutoApprove {
      enabled: &self.auto_approve,
      max_rounds: MAX_PROTOCOL_AUTO_APPROVALS,
      pick_decision: &pick_muse_auto_approve_decision,
    };
    let res = Box::pin(crate::protocol_muse::resolve_approval_and_resume_in_session_with_auto_approve(
      proxy_url,
      cookie_header,
      session_id,
      approval_id,
      decision,
      expected_message_revision,
      allow_always_scope,
      None,
      progress_tx,
      allow_inline_auto.then_some(&muse_auto),
    ))
    .await;
    drop(_in_flight_guard);
    let mut locked = self.inner.lock().await;
    let now = now_ms();
    locked.recent_muse_activity_ms.insert(base_key, now);
    locked
      .recent_muse_activity_ms
      .retain(|_, ts| now.saturating_sub(*ts) <= 300_000);
    res
  }

  fn start_webview_auto_approve_watcher(self: &Arc<Self>, app: AppHandle) {
    let mgr = Arc::clone(self);
    tauri::async_runtime::spawn(async move {
      let triggered_waiting: Arc<std::sync::Mutex<HashMap<(String, String), std::time::Instant>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));
      let msg_auto_counts: Arc<std::sync::Mutex<HashMap<String, usize>>> =
        Arc::new(std::sync::Mutex::new(HashMap::new()));
      let mut idle_empty_polls: u32 = 0;
      let mut last_active_muse_key: Option<AccountKey> = None;
      loop {
        if !mgr.auto_approve.load(Ordering::SeqCst) {
          if let Ok(mut g) = triggered_waiting.lock() {
            g.clear();
          }
          if let Ok(mut c) = msg_auto_counts.lock() {
            c.clear();
          }
          idle_empty_polls = 0;
          last_active_muse_key = None;
          tokio::time::sleep(std::time::Duration::from_secs(2)).await;
          continue;
        }
        if let Ok(mut g) = triggered_waiting.lock() {
          g.retain(|_, ts| ts.elapsed() < std::time::Duration::from_secs(120));
          if g.len() > 256 {
            g.clear();
          }
        }
        if let Ok(mut c) = msg_auto_counts.lock() {
          if c.len() > 256 {
            c.clear();
          }
        }
        let now = now_ms();
        let (
          targets,
          pending_group_approvals,
          pending_direct_approvals,
          resolving_muse_accounts,
          active_muse_key,
          has_hot_muse_activity,
        ) = {
          let locked = mgr.inner.lock().await;
          let mut seen = HashSet::new();
          let mut out: Vec<(AccountKey, Option<Url>)> = Vec::new();
          let mut group_ap: Vec<(String, String, String, String)> = Vec::new();
          let mut direct_ap: Vec<(ProviderId, String, String, String, String)> = Vec::new();
          let mut resolving_muse: HashSet<AccountKey> = mgr
            .in_flight_protocol_muse
            .lock()
            .map(|g| g.keys().cloned().collect())
            .unwrap_or_default();

          let mut push_muse_target = |key: &AccountKey, require_webview: bool| {
            let base = base_account_key(key);
            if !base.provider_id.is_muse() || !seen.insert(base.clone()) {
              return;
            }
            #[cfg(desktop)]
            if require_webview && !locked.warm_pool.contains_key(&base) {
              return;
            }
            if let Some(acc) = locked.store.accounts.iter().find(|a| {
              a.provider_id == base.provider_id
                && a.uuid == base.uuid
                && a.auth_state == AuthState::Authenticated
            }) {
              if require_webview && acc.lightweight_chat {
                return;
              }
              if let Ok(proxy) = Self::resolve_account_effective_proxy(&locked.store, acc) {
                out.push((base, proxy));
              }
            }
          };

          if let Some(ref slot) = locked.active_slot {
            #[cfg(mobile)]
            let webview_open = slot.view_instance_id > 0;
            #[cfg(desktop)]
            let webview_open = true;
            if webview_open {
              push_muse_target(&slot.account_key, true);
            }
          }
          #[cfg(desktop)]
          for k in locked.in_flight_group_members.keys() {
            push_muse_target(k, true);
          }
          for (k, ts) in &locked.recent_muse_activity_ms {
            if now.saturating_sub(*ts) <= 300_000 {
              push_muse_target(k, false);
            }
          }
          let can_trigger_msg = |mid: &str, aid: &str| -> bool {
            let mut trig = triggered_waiting.lock().unwrap_or_else(|e| e.into_inner());
            let mut cnts = msg_auto_counts.lock().unwrap_or_else(|e| e.into_inner());
            let used = cnts.get(mid).copied().unwrap_or(0);
            if used >= MAX_PROTOCOL_AUTO_APPROVALS {
              return false;
            }
            let key = (mid.to_string(), aid.to_string());
            if trig
              .get(&key)
              .is_some_and(|ts| ts.elapsed() < std::time::Duration::from_secs(25))
            {
              return false;
            }
            trig.insert(key, std::time::Instant::now());
            cnts.insert(mid.to_string(), used + 1);
            true
          };
          for g in &locked.store.group_chats {
            for m in &g.messages {
              if m.status != GroupReplyStatus::WaitingApproval {
                continue;
              }
              let (Some(sender_key), Some(ap)) = (m.sender.as_ref(), m.pending_approval.as_ref()) else {
                continue;
              };
              let ap_prov = ap.provider.trim();
              if ap_prov != "muse" && ap_prov != "hark" {
                continue;
              }
              if sender_key.provider_id.is_muse() && ap_prov == "muse" {
                resolving_muse.insert(base_account_key(sender_key));
              }
              if sender_key.provider_id.is_muse() || sender_key.provider_id.is_hark() {
                if let Some(decision) = pick_protocol_auto_approve_decision(&sender_key.provider_id, ap) {
                  if can_trigger_msg(&m.id, &ap.approval_id) {
                    group_ap.push((g.id.clone(), m.id.clone(), ap.approval_id.clone(), decision));
                  }
                }
              }
            }
          }
          for c in &locked.store.cue_direct_chats {
            let pid = c.provider_id.clone().unwrap_or_else(ProviderId::cue);
            for m in &c.messages {
              if m.status != GroupReplyStatus::WaitingApproval {
                continue;
              }
              let Some(ap) = m.pending_approval.as_ref() else {
                continue;
              };
              let ap_prov = ap.provider.trim();
              if ap_prov != "muse" && ap_prov != "hark" {
                continue;
              }
              let k = AccountKey {
                provider_id: pid.clone(),
                uuid: c.account_uuid.clone(),
              };
              if pid.is_muse() && ap_prov == "muse" {
                resolving_muse.insert(base_account_key(&k));
              }
              if pid.is_muse() || pid.is_hark() {
                if let Some(decision) = pick_protocol_auto_approve_decision(&pid, ap) {
                  if can_trigger_msg(&m.id, &ap.approval_id) {
                    direct_ap.push((pid.clone(), c.account_uuid.clone(), m.id.clone(), ap.approval_id.clone(), decision));
                  }
                }
              }
            }
          }
          let active_muse_key = locked
            .active_slot
            .as_ref()
            .map(|s| base_account_key(&s.account_key))
            .filter(|k| k.provider_id.is_muse());
          #[cfg(desktop)]
          let has_in_flight_group_muse = locked
            .in_flight_group_members
            .keys()
            .any(|k| k.provider_id.is_muse());
          #[cfg(not(desktop))]
          let has_in_flight_group_muse = false;
          let has_hot_muse_activity = !group_ap.is_empty()
            || !direct_ap.is_empty()
            || locked
              .recent_muse_activity_ms
              .values()
              .any(|ts| now.saturating_sub(*ts) <= 120_000)
            || has_in_flight_group_muse;
          (out, group_ap, direct_ap, resolving_muse, active_muse_key, has_hot_muse_activity)
        };
        if active_muse_key != last_active_muse_key {
          idle_empty_polls = 0;
          last_active_muse_key = active_muse_key;
        }

        for (gid, mid, aid, decision) in pending_group_approvals {
          let mgr_g = Arc::clone(&mgr);
          let app_g = app.clone();
          let trig_g = Arc::clone(&triggered_waiting);
          tauri::async_runtime::spawn(async move {
            if mgr_g
              .resolve_group_approval(&app_g, gid, mid.clone(), decision, None)
              .await
              .is_err()
            {
              if let Ok(mut trig) = trig_g.lock() {
                trig.remove(&(mid, aid));
              }
            }
          });
        }
        for (pid, uuid, mid, aid, decision) in pending_direct_approvals {
          let mgr_d = Arc::clone(&mgr);
          let app_d = app.clone();
          let trig_d = Arc::clone(&triggered_waiting);
          tauri::async_runtime::spawn(async move {
            if mgr_d
              .resolve_direct_approval(&app_d, pid.as_str(), &uuid, &mid, &decision)
              .await
              .is_err()
            {
              if let Ok(mut trig) = trig_d.lock() {
                trig.remove(&(mid, aid));
              }
            }
          });
        }

        let targets: Vec<(AccountKey, Option<Url>)> = targets
          .into_iter()
          .filter(|(k, _)| !resolving_muse_accounts.contains(k))
          .collect();
        if targets.is_empty() {
          tokio::time::sleep(std::time::Duration::from_secs(3)).await;
          continue;
        }
        let mut any_resolved = false;
        for (key, proxy_url) in targets {
          let cookie_header = mgr
            .read_protocol_cookie_header_cached_for_key(&app, &key, 60_000)
            .await
            .unwrap_or_default();
          if cookie_header.trim().is_empty() {
            continue;
          }
          match crate::protocol_muse::poll_and_decide_pending_approvals(
            proxy_url.as_ref(),
            &cookie_header,
            pick_muse_auto_approve_decision,
          )
          .await
          {
            Ok(count) if count > 0 => {
              any_resolved = true;
            }
            Ok(_) => {}
            Err(_) => {
              mgr.invalidate_windows_protocol_cookie_cache(&base_account_key(&key));
            }
          }
        }
        if any_resolved || has_hot_muse_activity {
          idle_empty_polls = 0;
          tokio::time::sleep(std::time::Duration::from_millis(3000)).await;
        } else {
          idle_empty_polls = idle_empty_polls.saturating_add(1);
          if cfg!(desktop) && !mgr.main_window_focused.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
          } else {
            let delay_ms = match idle_empty_polls {
              1 => 5_000,
              2 => 10_000,
              _ => 15_000,
            };
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
          }
        }
      }
    });
  }

  #[cfg(desktop)]
  fn start_webview_reply_notify_watcher(self: &Arc<Self>, app: AppHandle) {
    let mgr = Arc::clone(self);
    let pop_js = r#"(() => {
  try {
    if (typeof window.__maamPopWebReply !== 'function') return 'null';
    return JSON.stringify(window.__maamPopWebReply());
  } catch (_) {
    return 'null';
  }
})()"#;
    tauri::async_runtime::spawn(async move {
      let mut tick_idx: u64 = 0;
      loop {
        let (notify_enabled, only_when_background) = {
          let locked = mgr.inner.lock().await;
          let s = &locked.store.settings;
          (
            s.reply_notification_enabled || s.reply_sound_enabled,
            s.notify_only_when_background,
          )
        };
        if !notify_enabled {
          tokio::time::sleep(std::time::Duration::from_secs(3)).await;
          continue;
        }

        let win_focused = mgr.main_window_focused.load(Ordering::SeqCst);
        let targets: Vec<(AccountKey, String, String, String)> = {
          let now = now_ms();
          let slow_tick = tick_idx % 4 == 0;
          let locked = mgr.inner.lock().await;
          let has_extra =
            !locked.desktop_extra_blocked && !locked.desktop_extra_webviews.is_empty();
          let mut out = Vec::new();
          for (key, entry) in &locked.warm_pool {
            if !entry.paint_ready || entry.suspended.load(Ordering::SeqCst) {
              continue;
            }
            if locked.in_flight_group_members.keys().any(|k| base_account_key(k) == *key) {
              continue;
            }
            let is_same_active_chat = locked.active_group_id.is_none()
              && !has_extra
              && locked
                .active_slot
                .as_ref()
                .is_some_and(|s| &s.account_key == key);
            if only_when_background && win_focused && is_same_active_chat && !slow_tick {
              continue;
            }
            let is_visible = locked
              .active_slot
              .as_ref()
              .is_some_and(|s| &s.account_key == key)
              || (!locked.desktop_extra_blocked
                && locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == key));
            if !is_visible && now.saturating_sub(entry.last_used_ms) > 2 * 60_000 && !slow_tick {
              continue;
            }
            let Some(acc) = locked
              .store
              .accounts
              .iter()
              .find(|a| a.provider_id == key.provider_id && a.uuid == key.uuid)
            else {
              continue;
            };
            if acc.lightweight_chat {
              continue;
            }
            let short_name = resolve_provider(&key.provider_id)
              .map(|spec| spec.info.short_name)
              .unwrap_or_else(|| key.provider_id.as_str().to_string());
            out.push((
              key.clone(),
              entry.webview_label.clone(),
              short_name,
              acc.alias.clone(),
            ));
          }
          out
        };

        let had_targets = !targets.is_empty();
        if had_targets {
          for (key, label, short_name, alias) in targets {
            let Some(wv) = app.get_webview(&label) else {
              continue;
            };
            let Some(val) = Self::eval_json_callback(&wv, pop_js).await else {
              continue;
            };
            let seq = val.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
            if seq == 0 {
              continue;
            }
            let snippet = val
              .get("snippet")
              .and_then(|v| v.as_str())
              .map(str::trim)
              .filter(|s| !s.is_empty())
              .unwrap_or_else(|| mgr.notification_text("网页会话收到新回复", "New reply in the web session"))
              .to_string();
            mgr
              .notify_ai_reply(
                &app,
                "direct",
                format!("{short_name} · {alias}"),
                snippet,
                Some(key.provider_id.as_str().to_string()),
                Some(key.uuid.clone()),
                None,
              )
              .await;
          }
        }

        tick_idx = tick_idx.wrapping_add(1);
        tokio::time::sleep(std::time::Duration::from_millis(if had_targets { 3500 } else { 5000 })).await;
      }
    });
  }

  #[cfg_attr(not(desktop), allow(dead_code))]
  pub fn minimize_to_tray_enabled(&self) -> bool {
    self.minimize_to_tray.load(Ordering::SeqCst)
  }

  #[cfg_attr(not(desktop), allow(dead_code))]
  pub fn set_main_window_focused(&self, focused: bool) {
    self.main_window_focused.store(focused, Ordering::SeqCst);
  }

  pub fn set_ui_language(&self, english: bool) {
    self.ui_english.store(english, Ordering::Relaxed);
  }

  fn notification_text<'a>(&self, chinese: &'a str, english: &'a str) -> &'a str {
    if self.ui_english.load(Ordering::Relaxed) { english } else { chinese }
  }

  #[cfg_attr(not(has_local_extensions), allow(dead_code))]
  pub(crate) fn format_notification_preview(content: &str, has_media: bool, english: bool) -> String {
    let collapsed = content.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim();
    if trimmed.is_empty() {
      return match (has_media, english) {
        (true, true) => "[Image or attachment received]",
        (false, true) => "New reply received",
        (true, false) => "[收到图片/附件回复]",
        (false, false) => "收到新回复",
      }.to_string();
    }
    let mut chars = trimmed.chars();
    let head: String = chars.by_ref().take(80).collect();
    if chars.next().is_some() {
      format!("{head}…")
    } else {
      head
    }
  }

  pub fn take_notification_target(&self, id: i32) -> Option<NotificationClickTarget> {
    self
      .notification_targets
      .lock()
      .ok()
      .and_then(|mut map| map.remove(&id))
  }

  pub(crate) fn mark_store_dirty(&self) {
    self.store_mutation_version.fetch_add(1, Ordering::SeqCst);
  }

  pub(super) fn reset_cloud_auto_push_backoff(&self) {
    let mut st = self
      .cloud_push_state
      .lock()
      .unwrap_or_else(|e| e.into_inner());
    st.consecutive_failures = 0;
    st.next_retry_at = None;
    st.fatal_passphrase = None;
  }

  pub(super) fn invalidate_sync_cookie_cache(&self, key: &AccountKey) {
    let key_str = format!("{}:{}", key.provider_id.as_str(), key.uuid);
    let mut cache = self
      .sync_cookie_cache
      .lock()
      .unwrap_or_else(|e| e.into_inner());
    cache.remove(&key_str);
  }

  fn send_system_notification(app: &AppHandle, notif_id: i32, title: &str, body: &str) {
    use tauri_plugin_notification::{NotificationExt, PermissionState};
    let notif = app.notification();
    let mut perm = notif.permission_state().unwrap_or(PermissionState::Denied);
    if matches!(perm, PermissionState::Prompt | PermissionState::PromptWithRationale) {
      perm = notif.request_permission().unwrap_or(PermissionState::Denied);
    }
    if perm == PermissionState::Granted {
      let _ = notif.builder().id(notif_id).title(title).body(body).show();
    }
  }

  #[allow(clippy::too_many_arguments)]
  pub(crate) async fn notify_ai_reply(
    &self,
    app: &AppHandle,
    kind: &str,
    title: String,
    body: String,
    provider_id: Option<String>,
    account_uuid: Option<String>,
    group_id: Option<String>,
  ) {
    let (show_popup, play_sound, only_when_background, is_same_chat) = {
      let locked = self.inner.lock().await;
      let settings = &locked.store.settings;
      let same_chat = match kind {
        "direct" => {
          locked.active_group_id.is_none()
            && locked.active_slot.as_ref().is_some_and(|slot| {
              Some(slot.account_key.provider_id.as_str()) == provider_id.as_deref()
                && Some(slot.account_key.uuid.as_str()) == account_uuid.as_deref()
            })
        }
        "group" => {
          locked.active_group_id.is_some()
            && locked.active_group_id.as_deref() == group_id.as_deref()
        }
        _ => false,
      };
      (
        settings.reply_notification_enabled,
        settings.reply_sound_enabled,
        settings.notify_only_when_background,
        same_chat,
      )
    };

    if !show_popup && !play_sound {
      return;
    }
    if only_when_background
      && cfg!(desktop)
      && self.main_window_focused.load(Ordering::SeqCst)
      && is_same_chat
    {
      return;
    }

    #[cfg(desktop)]
    let window_focused = self.main_window_focused.load(Ordering::SeqCst);
    #[cfg(not(desktop))]
    let window_focused = false;

    let payload = AiReplyNotificationPayload {
      kind: kind.to_string(),
      title: title.clone(),
      body: body.clone(),
      provider_id: provider_id.clone(),
      account_uuid: account_uuid.clone(),
      group_id: group_id.clone(),
      play_sound,
      show_popup,
      only_when_background,
      window_focused,
    };
    let _ = app.emit("ai-reply-notify", &payload);

    if show_popup {
      let notif_id = self.notification_seq.fetch_add(1, Ordering::SeqCst);
      if let Ok(mut map) = self.notification_targets.lock() {
        if map.len() > 100 {
          if let Some(oldest_key) = map.keys().min().copied() {
            map.remove(&oldest_key);
          }
        }
        map.insert(
          notif_id,
          NotificationClickTarget {
            kind: kind.to_string(),
            provider_id,
            account_uuid,
            group_id,
          },
        );
      }
      let app_h = app.clone();
      let title_owned = title;
      let body_owned = body;
      let _ = tokio::task::spawn_blocking(move || {
        Self::send_system_notification(&app_h, notif_id, &title_owned, &body_owned);
      });
    }
  }

  fn clear_account_health_alert(&self, key: &AccountKey, alert_kind: &str) {
    if let Ok(mut set) = self.alerted_account_states.lock() {
      set.remove(&(key.clone(), alert_kind.to_string()));
    }
  }

  async fn maybe_emit_account_health_alert(
    &self,
    app: &AppHandle,
    key: &AccountKey,
    alias: &str,
    provider_label: &str,
    alert_kind: &str,
    message: &str,
  ) {
    let inserted = self
      .alerted_account_states
      .lock()
      .map(|mut set| set.insert((key.clone(), alert_kind.to_string())))
      .unwrap_or(false);
    if !inserted {
      return;
    }
    self
      .notify_ai_reply(
        app,
        "alert",
        format!("{provider_label} · {alias}"),
        message.to_string(),
        Some(key.provider_id.as_str().to_string()),
        Some(key.uuid.clone()),
        None,
      )
      .await;
  }

  async fn check_and_alert_account_health(&self, app: &AppHandle, key: &AccountKey) {
    if key.provider_id.is_custom() {
      return;
    }
    let acc_opt = {
      let locked = self.inner.lock().await;
      locked
        .store
        .accounts
        .iter()
        .find(|a| &a.provider_id == &key.provider_id && a.uuid == key.uuid)
        .cloned()
    };
    let Some(acc) = acc_opt else {
      return;
    };
    let provider_label = resolve_provider(&acc.provider_id)
      .map(|s| s.info.short_name)
      .unwrap_or_else(|| acc.provider_id.as_str().to_string());

    if acc.auth_state == AuthState::LoggedOut {
      self
        .maybe_emit_account_health_alert(
          app,
          key,
          &acc.alias,
          &provider_label,
          "logged_out",
          self.notification_text(
            "登录态已失效，请在看板中重新登录或切换其他可用账号",
            "Your session has expired. Sign in again or switch to another account.",
          ),
        )
        .await;
      return;
    }
    self.clear_account_health_alert(key, "logged_out");

    let eval = evaluate_account_quota(&acc);
    if eval.depleted {
      self
        .maybe_emit_account_health_alert(
          app,
          key,
          &acc.alias,
          &provider_label,
          "quota_depleted",
          self.notification_text(
            "当前账号额度已耗尽，建议在看板中一键切换到其他可用账号",
            "This account has reached its usage limit. Switch to another account.",
          ),
        )
        .await;
    } else {
      self.clear_account_health_alert(key, "quota_depleted");
    }

    let now = now_ms();
    if let Some(exp) = acc.cookie_expires_at_ms {
      if exp <= now || exp.saturating_sub(now) <= 24 * 3600 * 1000 {
        let msg = if exp <= now {
          self.notification_text(
            "Cookie 已过期，请及时刷新或重新登录",
            "Your cookies have expired. Refresh or sign in again.",
          )
        } else {
          self.notification_text(
            "Cookie 将在 24 小时内过期，建议提前续签",
            "Your cookies expire within 24 hours.",
          )
        };
        self
          .maybe_emit_account_health_alert(
            app,
            key,
            &acc.alias,
            &provider_label,
            "cookie_expiring",
            msg,
          )
          .await;
      } else {
        self.clear_account_health_alert(key, "cookie_expiring");
      }
    }
  }

  pub async fn test_reply_notification(
    &self,
    app: &AppHandle,
    enable_popup: bool,
    enable_sound: bool,
  ) -> Result<(), String> {
    if !enable_popup && !enable_sound {
      return Err(self.notification_text(
        "请至少开启「系统弹窗通知」或「提示音」中的一项",
        "Enable system notifications or a notification sound.",
      ).to_string());
    }
    let title = self.notification_text("叠号 · 通知测试", "叠号 · Test notification");
    let body = self.notification_text("AI 回复通知已启用", "AI reply notifications are enabled.");
    let permission_error = self.notification_text(
      "系统通知权限未授予，请在系统设置中允许「叠号」发送通知",
      "Allow notifications for 叠号 in your system settings.",
    );
    let send_error = self.notification_text("发送测试通知失败", "Failed to send test notification");
    let task_error = self.notification_text("通知任务异常", "Notification task failed");
    let payload = AiReplyNotificationPayload {
      kind: "test".to_string(),
      title: title.to_string(),
      body: body.to_string(),
      provider_id: None,
      account_uuid: None,
      group_id: None,
      play_sound: enable_sound,
      show_popup: enable_popup,
      only_when_background: false,
      window_focused: true,
    };
    let _ = app.emit("ai-reply-notify", &payload);

    if enable_popup {
      let app_h = app.clone();
      tokio::task::spawn_blocking(move || -> Result<(), String> {
        use tauri_plugin_notification::{NotificationExt, PermissionState};
        let notif = app_h.notification();
        let mut perm = notif.permission_state().unwrap_or(PermissionState::Denied);
        if matches!(perm, PermissionState::Prompt | PermissionState::PromptWithRationale) {
          perm = notif.request_permission().unwrap_or(PermissionState::Denied);
        }
        if perm != PermissionState::Granted {
          return Err(permission_error.to_string());
        }
        notif
          .builder()
          .title(title)
          .body(body)
          .show()
          .map_err(|e| format!("{send_error}: {e}"))
      })
      .await
      .map_err(|e| format!("{task_error}: {e}"))??;
    }
    Ok(())
  }

  #[cfg(desktop)]
  pub fn toggle_main_window(app: &AppHandle) {
    let Some(win) = app.get_window("main") else {
      return;
    };
    let visible = win.is_visible().unwrap_or(false);
    let focused = win.is_focused().unwrap_or(false);
    if visible && focused {
      let _ = win.hide();
    } else {
      let _ = win.unminimize();
      let _ = win.show();
      let _ = win.set_focus();
    }
  }

  #[cfg(desktop)]
  pub(crate) fn register_desktop_stop_shortcut(app: &AppHandle) {
    use tauri::Emitter;
    use tauri_plugin_global_shortcut::{GlobalShortcutExt, ShortcutState};

    let gs = app.global_shortcut();
    let _ = gs.on_shortcut("CommandOrControl+Shift+Escape", |app_cb, _hotkey, event| {
      if event.state == ShortcutState::Pressed {
        crate::desktop_tools::trigger_emergency_stop();
        let _ = app_cb.emit(
          "desktop-control-progress",
          crate::desktop_tools::DesktopControlProgress {
            active: false,
            step: 0,
            max_steps: 0,
            action: "已触发急停".to_string(),
            target_name: String::new(),
          },
        );
      }
    });
  }

  #[cfg(desktop)]
  async fn apply_global_shortcut_on(app: &AppHandle, shortcut: &str) -> Result<bool, String> {
    let trimmed = shortcut.trim().to_string();
    let app_handle = app.clone();
    tokio::task::spawn_blocking(move || {
      use tauri_plugin_global_shortcut::{GlobalShortcutExt, ShortcutState};

      let gs = app_handle.global_shortcut();
      let _ = gs.unregister_all();
      Self::register_desktop_stop_shortcut(&app_handle);
      if trimmed.is_empty() {
        return Ok(false);
      }
      gs.on_shortcut(trimmed.as_str(), move |app_cb, _hotkey, event| {
        if event.state == ShortcutState::Pressed {
          Self::toggle_main_window(app_cb);
        }
      })
      .map_err(|e| format!("快捷键格式无效或已被其他应用占用: {e}"))?;
      Ok(true)
    })
    .await
    .map_err(|e| format!("应用全局快捷键中断: {e}"))?
  }

  pub(crate) fn snapshot_from_locked(locked: &InnerState) -> ManagerSnapshot {
    let (active_account, switching_account) = match &locked.active_slot {
      Some(slot) if slot.committed => (Some(slot.account_key.clone()), None),
      Some(slot) => (None, Some(slot.account_key.clone())),
      None => (None, None),
    };

    #[cfg(desktop)]
    let warm_accounts = locked
      .warm_pool
      .values()
      .filter(|e| e.paint_ready)
      .map(|e| e.account_key.clone())
      .collect::<Vec<_>>();

    #[cfg(not(desktop))]
    let warm_accounts = Vec::new();

    let mut providers = all_provider_infos();
    if !locked.store.settings.provider_order.is_empty() {
      let rank: HashMap<&str, usize> = locked
        .store
        .settings
        .provider_order
        .iter()
        .enumerate()
        .map(|(idx, id)| (id.as_str(), idx))
        .collect();
      providers.sort_by_key(|p| rank.get(p.id.as_str()).copied().unwrap_or(usize::MAX));
    }
    let account_errors = locked
      .account_page_errors
      .iter()
      .map(|(k, msg)| AccountPageError {
        provider_id: k.provider_id.clone(),
        uuid: k.uuid.clone(),
        message: msg.clone(),
      })
      .collect::<Vec<_>>();

    static SNAPSHOT_STATE_VERSION: std::sync::atomic::AtomicU64 =
      std::sync::atomic::AtomicU64::new(1);

    ManagerSnapshot {
      state_version: SNAPSHOT_STATE_VERSION.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
      platform: current_platform_name(),
      providers,
      accounts: locked.store.accounts.clone(),
      selected_provider_id: locked.selected_provider_id.clone(),
      active_account,
      switching_account,
      warm_accounts,
      last_committed: locked.store.last_committed.clone(),
      pending_cleanup: locked.store.pending_cleanup.clone(),
      conflicts: locked.conflicts.clone(),
      notice: locked.notice.clone(),
      modal_active: locked.modal_active,
      settings: locked.store.settings.clone(),
      global_shortcut_active: locked.global_shortcut_active,
      global_shortcut_error: locked.global_shortcut_error.clone(),
      group_chats: locked.store.group_chats.clone(),
      history_starts: locked.storage.history_starts(),
      active_group_id: locked.active_group_id.clone(),
      external_agents: locked.store.external_agents.clone(),
      cue_direct_chats: locked.store.cue_direct_chats.clone(),
      proxy_pools: locked.store.proxy_pools.clone(),
      account_errors,
      cue_browser_waiting_uuid: locked.cue_browser_waiting_uuid.clone(),
      hark_browser_waiting_uuid: locked.hark_browser_waiting_uuid.clone(),
      dot_browser_waiting_uuid: locked.dot_browser_waiting_uuid.clone(),
      dot_oauth_authorize_url: locked.dot_oauth_authorize_url.clone(),
      gemini_browser_waiting_uuid: locked.gemini_browser_waiting_uuid.clone(),
      official_relay_url: crate::sync_bundle::official_relay_url(),
      official_server_url: crate::self_hosted_sync::official_server_url(),
      protocol_capture_enabled: locked.protocol_capture_enabled,
      custom_providers: locked.store.custom_providers.clone(),
      prompt_templates: locked.store.prompt_templates.clone(),
      notes: locked.store.notes.clone(),
      self_hosted_sync_status: locked.self_hosted_sync_status.clone(),
      local_device_id: locked.store.settings.webdav.sync_device_id.clone(),
      local_device_name: crate::self_hosted_sync::default_device_name(),
      remote_control_sync_allowed: crate::extensions::is_remote_control_sync_allowed(
        &locked.store.settings.webdav.url,
      ),
      cloud_account: locked
        .store
        .cloud_account
        .to_snapshot(crate::self_hosted_sync::official_server_url().as_deref()),
      remote_hosts: if crate::extensions::is_remote_control_sync_allowed(
        &locked.store.settings.webdav.url,
      ) || (locked.store.settings.webdav.provider == CloudSyncProvider::SelfHosted
        && locked.store.settings.webdav.auto_sync_enabled
        && locked.store.settings.webdav.sync_realtime_enabled
        && !locked.store.settings.webdav.url.trim().is_empty())
      {
        locked.remote_hosts.values().cloned().collect()
      } else {
        Vec::new()
      },
    }
  }

  fn resolve_account_pool_route_candidates(
    store: &AccountsStoreFile,
    pool_id: &str,
    account_uuid: &str,
    provider_id: &str,
    alias: Option<&str>,
    session_nonce: Option<&str>,
    preferred_node_id: Option<&str>,
    expand_rand: bool,
  ) -> Result<Option<(String, Vec<(String, String, Url)>, usize, bool, bool)>, String> {
    let Some(pool) = store.proxy_pools.iter().find(|p| p.id == pool_id) else {
      return Ok(None);
    };
    let sb_nodes = crate::singbox_sidecar::get_pool_local_nodes(&pool.id);
    let mut candidates: Vec<(String, String, Url)> =
      Vec::with_capacity(pool.proxies.len() + sb_nodes.len());
    for raw in &pool.proxies {
      let resolved = platform::resolve_proxy_url_template_with_session(
        raw,
        provider_id,
        account_uuid,
        alias,
        session_nonce,
        expand_rand,
      );
      if let Some(url) = platform::parse_account_proxy(&resolved)? {
        candidates.push((format!("manual:{raw}"), raw.clone(), url));
      }
    }
    for n in sb_nodes {
      #[cfg(mobile)]
      if !pool.subscription_nodes.iter().any(|node| node.enabled && node.id == n.node_id) {
        continue;
      }
      #[cfg(mobile)]
      let proxy_url = if expand_rand {
        n.url
      } else {
        let port = n.url.port().ok_or_else(|| "订阅节点缺少本地端口".to_string())?;
        Url::parse(&format!("socks5h://127.0.0.1:{port}")).map_err(|error| error.to_string())?
      };
      #[cfg(desktop)]
      let proxy_url = n.url;
      candidates.push((n.node_id, n.name, proxy_url));
    }
    if let Some(preferred) = preferred_node_id
      .map(str::trim)
      .filter(|id| !id.is_empty())
    {
      candidates.retain(|(id, _, _)| id == preferred);
    }
    if candidates.is_empty() {
      return Ok(None);
    }
    let clean_pref = preferred_node_id.map(str::trim).filter(|s| !s.is_empty());
    let (active_idx, pinned) = match clean_pref.and_then(|pref| {
      candidates.iter().position(|(id, _, _)| id == pref)
    }) {
      Some(idx) => (idx, true),
      None => (
        crate::proxy_bridge::hash_pool_node_index(account_uuid, candidates.len()),
        false,
      ),
    };
    Ok(Some((
      pool.name.clone(),
      candidates,
      active_idx,
      pinned,
      pool.dynamic_rotating,
    )))
  }

  #[allow(dead_code)]
  pub async fn app_data_dir(&self) -> PathBuf {
    self.inner.lock().await.app_data_dir.clone()
  }

  #[cfg(desktop)]
  #[allow(dead_code)]
  pub async fn resolve_external_proxy_url(
    &self,
    scope_id: &str,
    platform_tag: &str,
    label: Option<&str>,
    proxy_pool_id: Option<&str>,
    proxy_url: Option<&str>,
  ) -> Result<Option<Url>, String> {
    let locked = self.inner.lock().await;
    if let Some(pool_id) = proxy_pool_id.map(str::trim).filter(|s| !s.is_empty()) {
      if let Some((_, candidates, active_idx, pinned, dynamic_rotating)) =
        Self::resolve_account_pool_route_candidates(
          &locked.store,
          pool_id,
          scope_id,
          platform_tag,
          label,
          None,
          None,
          false,
        )?
      {
        let urls = candidates.into_iter().map(|(_, _, u)| u).collect();
        let preferred_idx = if pinned { Some(active_idx) } else { None };
        let local_url = crate::proxy_bridge::resolve_pool_http_proxy(
          scope_id,
          pool_id,
          urls,
          preferred_idx,
          dynamic_rotating,
        )?;
        return Ok(Some(local_url));
      }
      return Err("绑定的代理池没有可用节点".to_string());
    }
    if let Some(raw_proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
      let expanded = platform::resolve_proxy_url_template_with_session(
        raw_proxy,
        platform_tag,
        scope_id,
        label,
        None,
        false,
      );
      return platform::parse_account_proxy(&expanded);
    }
    Ok(None)
  }

  pub(crate) fn resolve_account_effective_proxy(
    store: &AccountsStoreFile,
    account: &AccountRecord,
  ) -> Result<Option<Url>, String> {
    if let Some(pool_id) = account.proxy_pool_id.as_deref() {
      if let Some((_, candidates, active_idx, pinned, dynamic_rotating)) =
        Self::resolve_account_pool_route_candidates(
          store,
          pool_id,
          &account.uuid,
          account.provider_id.as_str(),
          Some(&account.alias),
          account.proxy_session_nonce.as_deref(),
          account.proxy_pool_node_id.as_deref(),
          false,
        )?
      {
        let urls = candidates.into_iter().map(|(_, _, u)| u).collect();
        let preferred_idx = if pinned { Some(active_idx) } else { None };
        let local_url = crate::proxy_bridge::resolve_pool_http_proxy(
          &account.uuid,
          pool_id,
          urls,
          preferred_idx,
          dynamic_rotating,
        )?;
        return Ok(Some(local_url));
      }
      if let Some(err) = crate::singbox_sidecar::last_sync_error() {
        return Err(format!("代理池内核未就绪，已阻止直连（{err}）"));
      }
      return Err("绑定的代理池或指定节点不可用，已阻止直连".to_string());
    }
    let resolved_single = platform::resolve_proxy_url_template_with_session(
      account.proxy_url.as_deref().unwrap_or_default(),
      account.provider_id.as_str(),
      &account.uuid,
      Some(&account.alias),
      account.proxy_session_nonce.as_deref(),
      false,
    );
    if account.proxy_pool_id.is_none()
      && account.proxy_via_relay
      && !resolved_single.trim().is_empty()
      && store.settings.relay_proxy.enabled
    {
      if let Some(chained) = crate::singbox_sidecar::get_chained_account_proxy(&account.uuid) {
        let local_url = crate::proxy_bridge::resolve_pool_http_proxy(
          &account.uuid,
          "__relay_chain__",
          vec![chained],
          Some(0),
          false,
        )?;
        return Ok(Some(local_url));
      }
      #[cfg(any(desktop, mobile))]
      if crate::singbox_sidecar::resolve_relay_outbound(
        &store.settings.relay_proxy,
        &store.proxy_pools,
      )
      .is_some()
      {
        return Err("中转链式代理未就绪，已阻止绕过中转直连".to_string());
      }
    }
    platform::parse_account_proxy(&resolved_single)
  }

  #[cfg_attr(not(desktop), allow(dead_code))]
  fn sync_bound_pool_routes(store: &AccountsStoreFile, pool_id: &str) {
    #[cfg(desktop)]
    {
      let Some(pool) = store.proxy_pools.iter().find(|p| p.id == pool_id) else {
        return;
      };
      let mut has_template = false;
      let mut parsed: Vec<Url> = Vec::new();
      for p in &pool.proxies {
        if platform::proxy_url_has_account_template(p) {
          has_template = true;
        }
        if let Ok(Some(u)) = platform::parse_account_proxy(p) {
          parsed.push(u);
        }
      }
      parsed.extend(crate::singbox_sidecar::get_pool_local_proxies(&pool.id));
      if !has_template && !parsed.is_empty() {
        crate::proxy_bridge::sync_pool_routes(&pool.id, &parsed, pool.dynamic_rotating);
      }
    }
    for acc in store
      .accounts
      .iter()
      .filter(|a| a.proxy_pool_id.as_deref() == Some(pool_id))
    {
      if let Ok(Some((_, candidates, active_idx, pinned, dynamic_rotating))) =
        Self::resolve_account_pool_route_candidates(
          store,
          pool_id,
          &acc.uuid,
          acc.provider_id.as_str(),
          Some(&acc.alias),
          acc.proxy_session_nonce.as_deref(),
          acc.proxy_pool_node_id.as_deref(),
          false,
        )
      {
        let urls = candidates.into_iter().map(|(_, _, u)| u).collect();
        let preferred_idx = if pinned { Some(active_idx) } else { None };
        crate::proxy_bridge::update_account_pool_route_if_present(
          &acc.uuid,
          pool_id,
          urls,
          preferred_idx,
          dynamic_rotating,
        );
      } else {
        crate::proxy_bridge::update_account_pool_route_if_present(
          &acc.uuid, pool_id, Vec::new(), None, false,
        );
      }
    }
  }

  fn expand_proxy_pool_entries(raw_lines: &[String]) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for raw in raw_lines {
      let trimmed = raw.trim();
      if trimmed.is_empty() || trimmed.starts_with('#') {
        continue;
      }
      if let Some((prefix, range_part)) = trimmed.rsplit_once(':') {
        let range_clean = range_part.trim_end_matches('/');
        if let Some((start_s, end_s)) = range_clean.split_once('-') {
          if !start_s.is_empty()
            && !end_s.is_empty()
            && start_s.bytes().all(|b| b.is_ascii_digit())
            && end_s.bytes().all(|b| b.is_ascii_digit())
          {
            let start_p: u16 = start_s.parse().map_err(|_| format!("端口范围无效: {trimmed}"))?;
            let end_p: u16 = end_s.parse().map_err(|_| format!("端口范围无效: {trimmed}"))?;
            if start_p == 0 || end_p < start_p || end_p - start_p > 100 {
              return Err(format!("端口范围无效或跨度过大(最多100个): {trimmed}"));
            }
            for port in start_p..=end_p {
              let candidate = format!("{prefix}:{port}");
              let parsed = platform::parse_account_proxy(&candidate)?
                .ok_or_else(|| format!("代理地址无效: {candidate}"))?;
              let normalized = platform::format_account_proxy(&parsed);
              if seen.insert(normalized.clone()) {
                out.push(normalized);
              }
            }
            continue;
          }
        }
      }
      let parsed = platform::parse_account_proxy(trimmed)?
        .ok_or_else(|| format!("代理地址无效: {trimmed}"))?;
      let normalized = platform::format_account_proxy(&parsed);
      if seen.insert(normalized.clone()) {
        out.push(normalized);
      }
    }
    if out.is_empty() {
      return Err("请至少输入一条有效代理地址".to_string());
    }
    Ok(out)
  }

  fn sync_chained_account_routes(store: &AccountsStoreFile) {
    for acc in &store.accounts {
      if acc.proxy_pool_id.is_none() && acc.proxy_via_relay {
        let urls: Vec<Url> = if store.settings.relay_proxy.enabled {
          crate::singbox_sidecar::get_chained_account_proxy(&acc.uuid)
            .into_iter()
            .collect()
        } else {
          Vec::new()
        };
        crate::proxy_bridge::update_account_pool_route_if_present(
          &acc.uuid,
          "__relay_chain__",
          urls,
          Some(0),
          false,
        );
      }
    }
  }

  pub(crate) async fn sync_singbox_runtime(&self, app: &AppHandle) -> Result<(), String> {
    #[cfg(desktop)]
    {
      let (pools, relay_proxy, accounts) = {
        let locked = self.inner.lock().await;
        (
          locked.store.proxy_pools.clone(),
          locked.store.settings.relay_proxy.clone(),
          locked.store.accounts.clone(),
        )
      };
      crate::singbox_sidecar::sync_runtime(app, &pools, &relay_proxy, &accounts).await?;
      let store_snapshot = {
        let locked = self.inner.lock().await;
        locked.store.clone()
      };
      for pool in &pools {
        Self::sync_bound_pool_routes(&store_snapshot, &pool.id);
      }
      Self::sync_chained_account_routes(&store_snapshot);
    }
    #[cfg(mobile)]
    {
      let _ = app;
      static SYNC_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
      let _sync_guard = SYNC_LOCK.lock().await;
      let (pools, relay_proxy, accounts) = {
        let locked = self.inner.lock().await;
        (
          locked.store.proxy_pools.clone(),
          locked.store.settings.relay_proxy.clone(),
          locked.store.accounts.clone(),
        )
      };
      let result = crate::singbox_sidecar::sync_runtime(&pools, &relay_proxy, &accounts).await;
      let locked = self.inner.lock().await;
      for pool in &locked.store.proxy_pools {
        Self::sync_bound_pool_routes(&locked.store, &pool.id);
      }
      Self::sync_chained_account_routes(&locked.store);
      for account in &locked.store.accounts {
        if account.proxy_pool_id.as_ref().is_none_or(|pool_id| {
          !locked.store.proxy_pools.iter().any(|pool| &pool.id == pool_id)
        }) && !account.proxy_via_relay
        {
          crate::proxy_bridge::update_account_pool_route_if_present(
            &account.uuid, "", Vec::new(), None, false,
          );
        }
      }
      result?;
    }
    Ok(())
  }

  pub(crate) fn emit_snapshot(&self, app: &AppHandle, snap: &ManagerSnapshot) {
    let _ = app.emit("manager-state-changed", snap);
  }

  fn emit_stream_text(app: &AppHandle, key: &str, id: &str, content: &str) -> bool {
    app.emit_to("manager", "manager-stream-text", (key, id, content)).is_ok()
  }

  pub async fn get_snapshot(&self) -> ManagerSnapshot {
    let mut locked = self.inner.lock().await;
    locked.self_hosted_sync_status = self.self_hosted_rt.status();
    Self::snapshot_from_locked(&locked)
  }

  pub(crate) async fn emit_current_snapshot(&self, app: &AppHandle) {
    let snap = self.get_snapshot().await;
    self.emit_snapshot(app, &snap);
  }

  pub async fn storage_error(&self) -> Option<String> {
    self.inner.lock().await.storage.error().map(str::to_owned)
  }

  pub async fn load_chat_history(&self, owner: String, before: usize) -> Result<Vec<GroupChatMessage>, String> {
    let directory = self.app_data_dir().await;
    tokio::task::spawn_blocking(move || AccountStorage::history(&directory, &owner, before))
      .await.map_err(|error| format!("读取历史消息失败：{error}"))?
  }

  pub async fn run_startup_tasks(self: &Arc<Self>, app: &AppHandle) {
    if self.storage_error().await.is_some() {
      return;
    }
    #[cfg(desktop)]
    {
      let initial_shortcut = {
        let locked = self.inner.lock().await;
        locked.store.settings.global_shortcut.clone()
      };
      let shortcut_res = Self::apply_global_shortcut_on(app, &initial_shortcut).await;
      let mut locked = self.inner.lock().await;
      match shortcut_res {
        Ok(active) => {
          locked.global_shortcut_active = active;
          locked.global_shortcut_error = None;
        }
        Err(err) => {
          locked.global_shortcut_active = false;
          locked.global_shortcut_error = Some(err);
        }
      }
      drop(locked);
      if let Err(err) = self.sync_singbox_runtime(app).await {
        let mut locked = self.inner.lock().await;
        locked.notice = Some(err);
      }
      #[cfg(any(target_os = "macos", windows))]
      {
        let mgr_cue = Arc::clone(self);
        let app_cue = app.clone();
        tauri::async_runtime::spawn(async move {
          let _ = mgr_cue.ensure_cue_listener(&app_cue).await;
        });
      }
      {
        let bridge_cfg = {
          let locked = self.inner.lock().await;
          locked.store.settings.browser_bridge.clone()
        };
        if bridge_cfg.enabled {
          self
            .browser_bridge
            .sync_with_config(Arc::clone(self), app.clone(), bridge_cfg)
            .await;
        }
      }
      {
        let local_mcp_cfg = {
          let locked = self.inner.lock().await;
          locked.store.settings.local_mcp.clone()
        };
        if local_mcp_cfg.enabled {
          self
            .local_mcp
            .sync_with_config(app.clone(), Arc::clone(self), local_mcp_cfg)
            .await;
        }
      }
      {
        let im_cfgs = {
          let locked = self.inner.lock().await;
          locked.store.settings.im_channels.clone()
        };
        if im_cfgs.iter().any(|c| c.enabled) {
          self
            .im_channels
            .sync_channels(Arc::clone(self), app.clone(), im_cfgs);
        }
      }
      self.start_webview_reply_notify_watcher(app.clone());
    }

    #[cfg(mobile)]
    {
      let fallback_dev_id = {
        let mut locked = self.inner.lock().await;
        locked.store.settings.webdav.ensure_device_id()
      };
      let (stable_id, _) =
        crate::self_hosted_sync::resolve_stable_device_identity(app, &fallback_dev_id).await;
      {
        let mut locked = self.inner.lock().await;
        if locked.store.settings.webdav.sync_device_id != stable_id {
          locked.store.settings.webdav.sync_device_id = stable_id;
          locked.persist_or_notify(MessageWrites::Unchanged);
        }
      }
      if let Err(err) = self.sync_singbox_runtime(app).await {
        self.inner.lock().await.notice = Some(err);
      }
      let mgr = Arc::clone(self);
      let app_clone = app.clone();
      let channel = tauri::ipc::Channel::new(move |body| {
        if let tauri::ipc::InvokeResponseBody::Json(raw_json) = body {
          if let Ok(evt) =
            serde_json::from_str::<crate::platform::mobile::MobileSessionEvent>(&raw_json)
          {
            let mgr_inner = Arc::clone(&mgr);
            let app_inner = app_clone.clone();
            tauri::async_runtime::spawn(async move {
              mgr_inner.handle_mobile_event(&app_inner, evt).await;
            });
          }
        }
        Ok(())
      });
      let _ = crate::platform::mobile::subscribe_events(app, channel).await;
    }

    self.start_webview_auto_approve_watcher(app.clone());
    crate::extensions::start_pro_background_services(app.clone(), Arc::clone(self)).await;
    self.retry_pending_cleanups(app).await;
    {
      let webdav_cfg = {
        let locked = self.inner.lock().await;
        locked.store.settings.webdav.clone()
      };
      self
        .self_hosted_rt
        .sync_with_config(Arc::clone(self), app.clone(), webdav_cfg);
      self.emit_current_snapshot(app).await;
    }

    let mgr_sh_dirty = Arc::clone(self);
    let app_sh_dirty = app.clone();
    tauri::async_runtime::spawn(async move {
      let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
      interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
      interval.tick().await;
      loop {
        interval.tick().await;
        let cur_ver = mgr_sh_dirty.store_mutation_version.load(Ordering::SeqCst);
        let pushed_ver = mgr_sh_dirty
          .last_pushed_mutation_version
          .load(Ordering::SeqCst);
        if cur_ver == 0 || cur_ver == pushed_ver {
          continue;
        }
        let sh_ready = {
          let locked = mgr_sh_dirty.inner.lock().await;
          let w = &locked.store.settings.webdav;
          locked.conflicts.is_empty()
            && w.provider == CloudSyncProvider::SelfHosted
            && w.auto_sync_enabled
            && w.sync_realtime_enabled
            && !w.url.trim().is_empty()
            && !w.auth_token.trim().is_empty()
            && w.sync_passphrase.trim().chars().count() >= 4
        };
        if !sh_ready {
          continue;
        }
        let _ = mgr_sh_dirty
          .run_cloud_auto_push(&app_sh_dirty, CloudAutoPushTrigger::Dirty)
          .await;
      }
    });

    let mgr_periodic = Arc::clone(self);
    let app_periodic = app.clone();
    tauri::async_runtime::spawn(async move {
      tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
      mgr_periodic
        .run_cloud_auto_pull(&app_periodic, true)
        .await;
      let lw_keys: Vec<AccountKey> = {
        let locked = mgr_periodic.inner.lock().await;
        locked
          .store
          .accounts
          .iter()
          .filter(|a| {
            a.auth_state == AuthState::Authenticated
              && (a.provider_id.is_cue()
                || ((a.provider_id.is_xiaodou() || a.provider_id.is_dot()) && a.lightweight_chat))
          })
          .map(|a| AccountKey {
            provider_id: a.provider_id.clone(),
            uuid: a.uuid.clone(),
          })
          .collect()
      };
      for key in lw_keys {
        if key.provider_id.is_cue() {
          let _ = mgr_periodic.refresh_cue_account_status(&app_periodic, &key.uuid).await;
        } else {
          let _ = mgr_periodic
            .refresh_lightweight_account_status(&app_periodic, key, false)
            .await;
        }
      }

      let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(60));
      interval.tick().await;
      loop {
        interval.tick().await;
        let interval_mins = {
          let locked = mgr_periodic.inner.lock().await;
          locked.store.settings.silent_sync_interval_mins
        };
        if interval_mins > 0 {
          mgr_periodic.trigger_silent_sync(&app_periodic, false).await;
        }
        let _ = mgr_periodic
          .run_cloud_auto_push(&app_periodic, CloudAutoPushTrigger::Periodic)
          .await;
      }
    });

    {
      let mgr_gemini = Arc::clone(self);
      let app_gemini = app.clone();
      tauri::async_runtime::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(540));
        interval.tick().await;
        loop {
          interval.tick().await;
          mgr_gemini.run_gemini_keepalive_tick(&app_gemini).await;
        }
      });
    }

    #[cfg(desktop)]
    {
      let mgr_reclaim = Arc::clone(self);
      let app_reclaim = app.clone();
      tauri::async_runtime::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));
        interval.tick().await;
        loop {
          interval.tick().await;
          mgr_reclaim.reclaim_idle_desktop_webviews(&app_reclaim).await;
        }
      });

      // Lightweight watcher: ONLY when a Muse desktop WebView is actively open, poll its main
      // history every 15s so `dm_action` / `vault_action` blocks emitted inside Muse's WebView
      // are executed automatically by Diehao and relayed back without leaving the WebView.
      let mgr_muse_web = Arc::clone(self);
      let app_muse_web = app.clone();
      tauri::async_runtime::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(15));
        interval.tick().await;
        loop {
          interval.tick().await;
          let open_muse_uuids: Vec<String> = {
            let locked = mgr_muse_web.inner.lock().await;
            let mut uuids = Vec::new();
            if let Some(slot) = &locked.active_slot {
              if slot.account_key.provider_id.is_muse() && !uuids.contains(&slot.account_key.uuid) {
                uuids.push(slot.account_key.uuid.clone());
              }
            }
            for (k, ..) in &locked.desktop_extra_webviews {
              if k.provider_id.is_muse() && !uuids.contains(&k.uuid) {
                uuids.push(k.uuid.clone());
              }
            }
            uuids
          };
          for uuid in open_muse_uuids {
            let _ = mgr_muse_web.sync_muse_direct_history(&app_muse_web, &uuid).await;
          }
        }
      });
    }

    let candidate = {
      let mut locked = self.inner.lock().await;
      if !locked.conflicts.is_empty() || locked.notice.is_some() {
        None
      } else if let Some(key) = locked.store.last_committed.clone() {
        let in_cleanup = locked.store.pending_cleanup.contains(&key);
        let exists = locked
          .store
          .accounts
          .iter()
          .any(|a| a.provider_id == key.provider_id && a.uuid == key.uuid);
        let enabled = resolve_provider(&key.provider_id)
          .is_some_and(|spec| spec.info.enabled);
        if in_cleanup || !exists {
          locked.store.last_committed = None;
          locked.persist_or_notify(MessageWrites::Unchanged);
          locked.notice = Some("上次记录的账号键不存在或已清理，已回到管理页".to_string());
          None
        } else if !enabled {
          None
        } else {
          locked.selected_provider_id = key.provider_id.clone();
          Some(key)
        }
      } else {
        None
      }
    };

    #[cfg(mobile)]
    let candidate: Option<AccountKey> = {
      let _ = candidate;
      None
    };

    let had_startup_candidate = candidate.is_some();
    if let Some(key) = candidate {
      let _ = self.switch_account_internal(app, key, true).await;
    } else {
      let snap = self.get_snapshot().await;
      self.emit_snapshot(app, &snap);
    }

    let mgr_prewarm = Arc::clone(self);
    let app_prewarm = app.clone();
    tauri::async_runtime::spawn(async move {
      tokio::time::sleep(std::time::Duration::from_millis(600)).await;
      mgr_prewarm.prewarm_next_cold_account(&app_prewarm).await;
      if !had_startup_candidate {
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        mgr_prewarm.prewarm_next_cold_account(&app_prewarm).await;
      }
    });
  }

  async fn retry_pending_cleanups(&self, app: &AppHandle) {
    let keys = {
      let locked = self.inner.lock().await;
      locked.store.pending_cleanup.clone()
    };
    if keys.is_empty() {
      return;
    }

    for key in keys {
      let deleted = self.delete_profile_for_key(app, &key.uuid).await;
      if deleted.is_ok() {
        let mut locked = self.inner.lock().await;
        locked.store.pending_cleanup.retain(|k| k != &key);
        locked.persist_or_notify(MessageWrites::Unchanged);
      }
    }
  }

  async fn delete_profile_for_key(&self, app: &AppHandle, uuid_str: &str) -> Result<(), String> {
    #[cfg(desktop)]
    {
      let app_data_dir = {
        let locked = self.inner.lock().await;
        locked.app_data_dir.clone()
      };
      platform::delete_desktop_profile(app, &app_data_dir, uuid_str).await
    }
    #[cfg(mobile)]
    {
      crate::platform::mobile::delete_profile(app, uuid_str).await
    }
    #[cfg(all(not(desktop), not(mobile)))]
    {
      let _ = (app, uuid_str);
      Ok(())
    }
  }

  #[cfg(desktop)]
  fn close_warm_entry(app: &AppHandle, entry: WarmDesktopEntry) {
    entry.alive_flag.store(false, Ordering::SeqCst);
    if entry.readiness.borrow().is_ok() {
      let _ = entry.readiness.send_replace(Err("该账号页面已关闭".to_string()));
    }
    entry.probe_notify.notify_one();
    if let Some(popup_label) = entry.popup_label {
      if let Some(popup_win) = app.get_webview_window(&popup_label) {
        #[cfg(target_os = "macos")]
        platform::detach_macos_popup_navigation_delegate(&popup_win);
        let _ = popup_win.close();
      }
    }
    if let Some(wv) = app.get_webview(&entry.webview_label) {
      let _ = wv.hide();
      #[cfg(target_os = "macos")]
      platform::detach_macos_navigation_delegate(&wv);
      let _ = wv.close();
    }
  }

  #[cfg(desktop)]
  fn group_needs_auth_members(locked: &InnerState) -> HashSet<AccountKey> {
    locked
      .active_group_id
      .as_ref()
      .and_then(|gid| locked.store.group_chats.iter().find(|g| &g.id == gid))
      .map(|g| {
        g.messages
          .iter()
          .filter(|m| m.status == GroupReplyStatus::NeedsAuth)
          .filter_map(|m| m.sender.clone())
          .collect()
      })
      .unwrap_or_default()
  }

  #[cfg(desktop)]
  fn normalized_proxy_group(store: &AccountsStoreFile, account: &AccountRecord) -> (ProviderId, String) {
    if let Some(pool_id) = account.proxy_pool_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
      if let Some(pool) = store.proxy_pools.iter().find(|p| p.id == pool_id) {
        let has_template = pool
          .proxies
          .iter()
          .any(|p| platform::proxy_url_has_account_template(p));
        if pool.dynamic_rotating || has_template {
          return (account.provider_id.clone(), format!("dynamic:{}", account.uuid));
        }
        let node_key = account
          .proxy_pool_node_id
          .as_deref()
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .map(|s| format!("node:{s}"))
          .unwrap_or_else(|| {
            let total = pool.proxies.len() + pool.subscription_nodes.iter().filter(|n| n.enabled).count();
            if total <= 1 {
              "single".to_string()
            } else {
              format!("slot:{}", crate::proxy_bridge::hash_pool_node_index(&account.uuid, total))
            }
          });
        return (account.provider_id.clone(), format!("pool:{pool_id}:{node_key}"));
      }
    }
    let raw_proxy = account
      .proxy_url
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty())
      .unwrap_or("");
    if raw_proxy.is_empty() {
      return (account.provider_id.clone(), String::new());
    }
    if platform::proxy_url_has_rand_template(raw_proxy) {
      return (account.provider_id.clone(), format!("dynamic:{}", account.uuid));
    }
    let resolved = platform::resolve_proxy_url_template_with_session(
      raw_proxy,
      account.provider_id.as_str(),
      &account.uuid,
      Some(&account.alias),
      account.proxy_session_nonce.as_deref(),
      false,
    )
    .to_ascii_lowercase();
    (account.provider_id.clone(), resolved)
  }

  #[cfg(desktop)]
  fn proxy_group_for_key(locked: &InnerState, key: &AccountKey) -> (ProviderId, String) {
    locked
      .store
      .accounts
      .iter()
      .find(|a| a.provider_id == key.provider_id && a.uuid == key.uuid)
      .map(|a| Self::normalized_proxy_group(&locked.store, a))
      .unwrap_or_else(|| (key.provider_id.clone(), String::new()))
  }

  #[cfg(desktop)]
  fn has_warm_proxy_conflict(locked: &InnerState, key: &AccountKey) -> bool {
    let target_group = Self::proxy_group_for_key(locked, key);
    if let Some(slot) = &locked.active_slot {
      if slot.account_key != *key && Self::proxy_group_for_key(locked, &slot.account_key) == target_group {
        return true;
      }
    }
    locked
      .warm_pool
      .keys()
      .any(|k| *k != *key && Self::proxy_group_for_key(locked, k) == target_group)
  }

  #[cfg(desktop)]
  fn evict_same_proxy_group_warm_entries(
    app: &AppHandle,
    locked: &mut InnerState,
    keep_key: &AccountKey,
  ) {
    let target_group = Self::proxy_group_for_key(locked, keep_key);
    let needs_auth_members = Self::group_needs_auth_members(locked);
    let victims: Vec<AccountKey> = locked
      .warm_pool
      .keys()
      .filter(|k| {
        *k != keep_key
          && Self::proxy_group_for_key(locked, k) == target_group
          && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(*k)
          && locked.in_flight_group_members.get(*k).copied().unwrap_or(0) == 0
          && !needs_auth_members.contains(*k)
      })
      .cloned()
      .collect();
    for victim in victims {
      if let Some(entry) = locked.warm_pool.remove(&victim) {
        Self::close_warm_entry(app, entry);
      }
    }
  }

  #[cfg(desktop)]
  fn evict_warm_pool_if_needed(
    app: &AppHandle,
    locked: &mut InnerState,
    protect: Option<&AccountKey>,
    max_len: usize,
  ) {
    let needs_auth_members = Self::group_needs_auth_members(locked);

    while locked.warm_pool.len() > max_len {
      let victim_key = locked
        .warm_pool
        .iter()
        .filter(|(k, _)| {
          Some(*k) != protect
            && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(*k)
            && !locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == *k)
            && locked.in_flight_group_members.get(*k).copied().unwrap_or(0) == 0
            && !needs_auth_members.contains(*k)
        })
        .min_by_key(|(_, entry)| (entry.last_used_ms, entry.view_instance_id))
        .map(|(k, _)| k.clone());
      let Some(victim) = victim_key else {
        break;
      };
      if let Some(entry) = locked.warm_pool.remove(&victim) {
        Self::close_warm_entry(app, entry);
      }
    }
  }

  #[cfg_attr(not(desktop), allow(dead_code))]
  fn effective_max_warm_views(settings: &AppSettings) -> usize {
    normalize_max_warm_desktop_views(settings.max_warm_desktop_views) as usize
  }

  #[cfg(desktop)]
  fn trim_os_working_set_if_supported() {
    #[cfg(windows)]
    {
      extern "system" {
        fn GetCurrentProcess() -> isize;
        fn SetProcessWorkingSetSize(hProcess: isize, dwMinimumWorkingSetSize: usize, dwMaximumWorkingSetSize: usize) -> i32;
      }
      // Passing (usize::MAX, usize::MAX) instructs Windows to trim unused committed pages
      // back to the OS without killing live allocations (same strategy as Edge/Slack/Teams).
      unsafe {
        let _ = SetProcessWorkingSetSize(GetCurrentProcess(), usize::MAX, usize::MAX);
      }
    }
  }

  #[cfg(desktop)]
  async fn reclaim_idle_desktop_webviews(&self, app: &AppHandle) {
    let now = now_ms();
    let main_hidden_or_minimized = app
      .get_window("main")
      .map(|w| !w.is_visible().unwrap_or(true) || w.is_minimized().unwrap_or(false))
      .unwrap_or(false);
    let mut closed_any_global = false;
    let snap_opt = {
      let mut locked = self.inner.lock().await;
      let needs_auth_members = Self::group_needs_auth_members(&locked);
      let configured_idle_mins = locked.store.settings.idle_reclaim_mins;
      let idle_reclaim_mins = if main_hidden_or_minimized {
        if configured_idle_mins == 0 { 3 } else { configured_idle_mins.min(3) }
      } else {
        configured_idle_mins
      };
      let isolate_same_proxy = locked.store.settings.isolate_same_proxy_keep_alive;
      let mut closed_any = false;

      if isolate_same_proxy {
        let mut all_entries: Vec<(AccountKey, u64)> = locked
          .warm_pool
          .iter()
          .filter(|(k, entry)| {
            entry.paint_ready
              && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(*k)
              && !locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == *k)
              && locked.in_flight_group_members.get(*k).copied().unwrap_or(0) == 0
              && !needs_auth_members.contains(*k)
          })
          .map(|(k, entry)| (k.clone(), entry.last_used_ms))
          .collect();
        all_entries.sort_by_key(|(_, last_used)| *last_used);
        let mut group_counts: HashMap<(ProviderId, String), usize> = HashMap::new();
        for k in locked.warm_pool.keys() {
          *group_counts
            .entry(Self::proxy_group_for_key(&locked, k))
            .or_insert(0) += 1;
        }
        if let Some(slot) = &locked.active_slot {
          if !locked.warm_pool.contains_key(&slot.account_key) {
            *group_counts
              .entry(Self::proxy_group_for_key(&locked, &slot.account_key))
              .or_insert(0) += 1;
          }
        }
        let mut duplicate_victims: Vec<AccountKey> = Vec::new();
        for (victim, _) in &all_entries {
          let group = Self::proxy_group_for_key(&locked, victim);
          if group_counts.get(&group).copied().unwrap_or(0) > 1 {
            duplicate_victims.push(victim.clone());
            if let Some(cnt) = group_counts.get_mut(&group) {
              *cnt = cnt.saturating_sub(1);
            }
          }
        }
        for victim in duplicate_victims {
          if let Some(entry) = locked.warm_pool.remove(&victim) {
            Self::close_warm_entry(app, entry);
            closed_any = true;
          }
        }
      }

      if idle_reclaim_mins > 0 {
        let idle_ms = (idle_reclaim_mins as u64) * 60_000;
        let mut candidates: Vec<(AccountKey, u64)> = locked
          .warm_pool
          .iter()
          .filter(|(k, entry)| {
            entry.paint_ready
              && entry.last_used_ms > 0
              && now.saturating_sub(entry.last_used_ms) >= idle_ms
              && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(*k)
              && !locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == *k)
              && locked.in_flight_group_members.get(*k).copied().unwrap_or(0) == 0
              && !needs_auth_members.contains(*k)
          })
          .map(|(k, entry)| (k.clone(), entry.last_used_ms))
          .collect();
        candidates.sort_by_key(|(_, last_used)| *last_used);
        // Scale-to-zero idle eviction: reclaim all idle background WebViews instead of
        // forcibly keeping 2~6 hidden browser processes (~400MB~1.8GB RAM) resident.
        for (victim, _) in candidates {
          if let Some(entry) = locked.warm_pool.remove(&victim) {
            Self::close_warm_entry(app, entry);
            closed_any = true;
          }
        }
      }

      if closed_any {
        closed_any_global = true;
        locked.storage.shrink_memory();
        Some(Self::snapshot_from_locked(&locked))
      } else {
        if main_hidden_or_minimized {
          locked.storage.shrink_memory();
        }
        None
      }
    };

    let pruned_bridges = crate::proxy_bridge::prune_idle_bridges(300_000);
    if closed_any_global || main_hidden_or_minimized || pruned_bridges > 0 {
      Self::trim_os_working_set_if_supported();
    }

    if let Some(snap) = snap_opt {
      self.emit_snapshot(app, &snap);
    }

    #[cfg(windows)]
    {
      let suspend_candidates: Vec<(AccountKey, String, u64, Arc<AtomicBool>)> = {
        let locked = self.inner.lock().await;
        let needs_auth_members = Self::group_needs_auth_members(&locked);
        locked
          .warm_pool
          .iter()
          .filter(|(k, entry)| {
            !entry.suspended.load(Ordering::SeqCst)
              && entry.paint_ready
              && entry.popup_label.is_none()
              && entry.last_used_ms > 0
              && now.saturating_sub(entry.last_used_ms) >= 60_000
              && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(*k)
              && !locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == *k)
              && locked.in_flight_group_members.get(*k).copied().unwrap_or(0) == 0
              && !needs_auth_members.contains(*k)
          })
          .map(|(k, entry)| {
            (
              k.clone(),
              entry.webview_label.clone(),
              entry.view_instance_id,
              Arc::clone(&entry.suspended),
            )
          })
          .collect()
      };

      let busy_check_js = r#"(() => {
  try {
    const busy = Boolean(
      (window.__maamWebReplyTracker && window.__maamWebReplyTracker.pending) ||
      (window.__maamGroupJobs && Object.keys(window.__maamGroupJobs).length > 0)
    );
    return JSON.stringify({ busy });
  } catch (_) {
    return '{"busy":false}';
  }
})()"#;

      for (key, wv_label, vid, suspended_flag) in suspend_candidates {
        let Some(wv) = app.get_webview(&wv_label) else {
          continue;
        };
        if let Some(val) = Self::eval_json_callback(&wv, busy_check_js).await {
          if val.get("busy").and_then(|v| v.as_bool()).unwrap_or(false) {
            continue;
          }
        }
        let still_idle = {
          let locked = self.inner.lock().await;
          locked.warm_pool.get(&key).is_some_and(|entry| {
            entry.view_instance_id == vid
              && !entry.suspended.load(Ordering::SeqCst)
              && entry.popup_label.is_none()
              && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(&key)
              && !locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == &key)
              && locked.in_flight_group_members.get(&key).copied().unwrap_or(0) == 0
          })
        };
        if !still_idle {
          continue;
        }
        {
          let locked = self.inner.lock().await;
          locked.invalidate_webview_layout_cache(&wv.label());
        }
        let _ = wv.hide();
        if platform::try_suspend_windows_webview(&wv).await {
          let switched_back = {
            let locked = self.inner.lock().await;
            !locked.warm_pool.get(&key).is_some_and(|entry| {
              entry.view_instance_id == vid
                && entry.popup_label.is_none()
                && locked.active_slot.as_ref().map(|s| &s.account_key) != Some(&key)
                && !locked.desktop_extra_webviews.iter().any(|(ek, ..)| ek == &key)
                && locked.in_flight_group_members.get(&key).copied().unwrap_or(0) == 0
            })
          };
          if switched_back {
            platform::resume_windows_webview(&wv);
          } else {
            suspended_flag.store(true, Ordering::SeqCst);
          }
        }
      }
    }
  }

  async fn hide_foreground_slot(&self, app: &AppHandle, next_seq: u64, locked: &mut InnerState) {
    self.active_view_id.store(0, Ordering::SeqCst);
    if let Some(old_slot) = locked.active_slot.take() {
      #[cfg(desktop)]
      {
        let _ = next_seq;
        let mut hide_label: Option<String> = None;
        if let Some(entry) = locked.warm_pool.get_mut(&old_slot.account_key) {
          if let Some(popup_label) = entry.popup_label.take() {
            if let Some(popup_win) = app.get_webview_window(&popup_label) {
              #[cfg(target_os = "macos")]
              platform::detach_macos_popup_navigation_delegate(&popup_win);
              let _ = popup_win.close();
            }
          }
          hide_label = Some(entry.webview_label.clone());
        }
        if let Some(label) = hide_label {
          locked.invalidate_webview_layout_cache(&label);
          if let Some(wv) = app.get_webview(&label) {
            let _ = wv.hide();
          }
        }
      }
      #[cfg(mobile)]
      {
        let _ = old_slot;
        let _ = crate::platform::mobile::close_active_session(app, next_seq).await;
      }
    }
    #[cfg(desktop)]
    {
      if let Some(main_win) = app.get_window("main") {
        let _ = main_win.set_title(APP_TITLE);
      }
      Self::apply_desktop_layout_locked(app, locked);
    }
  }

  #[cfg(desktop)]
  fn set_right_webview_input_frozen(webview: &tauri::Webview, frozen: bool) {
    #[cfg(windows)]
    {
      let _ = webview.with_webview(move |pwv| unsafe {
        let mut hwnd = windows::Win32::Foundation::HWND::default();
        if pwv.controller().ParentWindow(&mut hwnd).is_ok() && !hwnd.0.is_null() {
          let _ = windows::Win32::UI::Input::KeyboardAndMouse::EnableWindow(hwnd, !frozen);
        }
      });
    }

    if frozen {
      let _ = webview.eval(
        r#"(() => {
          try {
            document.documentElement.inert = true;
            document.activeElement?.blur?.();
            if (!document.getElementById('__mgr_freeze_shield__')) {
              const s = document.createElement('div');
              s.id = '__mgr_freeze_shield__';
              s.style.cssText = 'position:fixed;inset:0;z-index:2147483647;background:transparent;cursor:not-allowed;';
              for (const ev of ['mousedown','mouseup','click','keydown','keyup','keypress','focusin','wheel','touchstart']) {
                s.addEventListener(ev, (e) => { e.stopImmediatePropagation(); e.preventDefault(); }, true);
              }
              document.documentElement.appendChild(s);
            }
          } catch (_) {}
        })()"#,
      );
    } else {
      let _ = webview.eval(
        r#"(() => {
          try {
            document.documentElement.inert = false;
            document.getElementById('__mgr_freeze_shield__')?.remove();
          } catch (_) {}
        })()"#,
      );
    }
  }

  #[cfg(desktop)]
  pub(super) fn is_view_visible_for_popup(
    active_view_id: &AtomicU64,
    visible_extra_view_ids: &std::sync::Mutex<HashSet<u64>>,
    view_instance_id: u64,
  ) -> bool {
    active_view_id.load(Ordering::SeqCst) == view_instance_id
      || visible_extra_view_ids
        .lock()
        .map(|set| set.contains(&view_instance_id))
        .unwrap_or(false)
  }

  #[cfg(desktop)]
  fn sync_visible_extra_view_ids(&self, locked: &InnerState) {
    let mut set = self.visible_extra_view_ids.lock().unwrap();
    set.clear();
    if !locked.desktop_extra_blocked {
      for (key, ..) in &locked.desktop_extra_webviews {
        if let Some(entry) = locked.warm_pool.get(key) {
          set.insert(entry.view_instance_id);
        }
      }
    }
  }

  #[cfg(desktop)]
  fn resume_warm_entry_if_needed(
    app: &AppHandle,
    entry: &WarmDesktopEntry,
    auto_approve: bool,
  ) {
    if !entry.suspended.swap(false, Ordering::SeqCst) {
      return;
    }
    if let Some(wv) = app.get_webview(&entry.webview_label) {
      #[cfg(windows)]
      platform::resume_windows_webview(&wv);
      let sync_js = format!(
        "(() => {{ try {{ window.__maamAutoApprove = {}; if (typeof window.__maamSyncAutoApproveWatcher === 'function') window.__maamSyncAutoApproveWatcher(); if (window.__maamAutoApprove && typeof window.__maamScanAutoApprove === 'function') window.__maamScanAutoApprove(); }} catch (_) {{}} }})()",
        if auto_approve { "true" } else { "false" }
      );
      let _ = wv.eval(&sync_js);
    }
    entry.probe_notify.notify_one();
  }

  #[cfg(desktop)]
  fn apply_desktop_layout_locked(app: &AppHandle, locked: &InnerState) {
    let Some(main_win) = app.get_window("main") else {
      return;
    };
    if main_win.is_minimized().unwrap_or(false) {
      return;
    }
    let Ok(phys_size) = main_win.inner_size() else {
      return;
    };
    if phys_size.width == 0 || phys_size.height == 0 {
      return;
    }
    let Ok(scale) = main_win.scale_factor() else {
      return;
    };
    let (win_w, win_h) = (
      (phys_size.width as f64) / scale,
      (phys_size.height as f64) / scale,
    );

    let zoom_x = locked.desktop_css_zoom_x.clamp(0.7, 1.6);
    let zoom_y = locked.desktop_css_zoom_y.clamp(0.7, 1.6);
    let left_pane_w = (locked.desktop_left_pane_width * zoom_x).clamp(0.0, (win_w - 240.0).max(0.0));
    let top_offset_w = (locked.desktop_top_offset * zoom_y).clamp(0.0, (win_h - 120.0).max(0.0));
    let left_phys = ((left_pane_w * scale).round().max(0.0) as u32).min(phys_size.width);
    let top_phys = ((top_offset_w * scale).round().max(0.0) as u32).min(phys_size.height);
    let right_inset_phys = ((locked.desktop_right_inset * zoom_x * scale).round().max(0.0) as u32)
      .min(phys_size.width.saturating_sub(left_phys));
    let bottom_inset_phys = ((locked.desktop_bottom_inset * zoom_y * scale).round().max(0.0) as u32)
      .min(phys_size.height.saturating_sub(top_phys));
    let drawer_w = DESKTOP_RIGHT_DRAWER_WIDTH * zoom_x;
    let right_inset_logical = locked.desktop_right_inset * zoom_x;
    let drawer_open = locked.desktop_drawer_open && (win_w - left_pane_w - right_inset_logical) >= 605.0;
    let drawer_phys = if drawer_open {
      ((drawer_w * scale).round().max(0.0) as u32)
        .min(phys_size.width.saturating_sub(left_phys).saturating_sub(right_inset_phys))
    } else {
      0
    };
    let right_phys = phys_size
      .width
      .saturating_sub(left_phys)
      .saturating_sub(drawer_phys)
      .saturating_sub(right_inset_phys);
    let wv_height_phys = phys_size
      .height
      .saturating_sub(top_phys)
      .saturating_sub(bottom_inset_phys);

    let active_committed_label = locked.active_slot.as_ref().and_then(|slot| {
      let hiding_native_stage = slot.account_key.provider_id.is_external()
        || locked
          .store
          .accounts
          .iter()
          .find(|a| a.provider_id == slot.account_key.provider_id && a.uuid == slot.account_key.uuid)
          .is_some_and(Self::uses_native_direct_stage);
      let hiding_browser_wait = hiding_native_stage
        || (slot.account_key.provider_id.is_cue()
          && locked.cue_browser_waiting_uuid.as_deref() == Some(slot.account_key.uuid.as_str()))
        || (slot.account_key.provider_id.is_hark()
          && locked.hark_browser_waiting_uuid.as_deref() == Some(slot.account_key.uuid.as_str()));
      if slot.committed && !hiding_browser_wait {
        locked
          .warm_pool
          .get(&slot.account_key)
          .map(|e| e.webview_label.clone())
      } else {
        None
      }
    });

    let active_loading_label = locked.active_slot.as_ref().and_then(|slot| {
      if !slot.committed {
        locked
          .warm_pool
          .get(&slot.account_key)
          .map(|e| e.webview_label.clone())
      } else {
        None
      }
    });

    let stage_loading_behind = cfg!(target_os = "macos")
      && active_committed_label.is_none()
      && active_loading_label.is_some()
      && right_phys > 1
      && wv_height_phys > 1;
    let group_work_behind = cfg!(target_os = "macos")
      && active_committed_label.is_none()
      && right_phys > 1
      && wv_height_phys > 1;
    let group_work_offscreen_win = cfg!(windows)
      && right_phys > 1
      && wv_height_phys > 1;

    let base_zoom = (normalize_ui_zoom_percent(locked.store.settings.ui_zoom_percent) as f64) / 100.0;
    let mut extra_rects: HashMap<AccountKey, (i32, i32, u32, u32, Option<f64>)> = HashMap::new();
    if !locked.desktop_extra_blocked {
      for (key, lx, ly, lw, lh, extra_zoom) in &locked.desktop_extra_webviews {
        if !lw.is_finite() || !lh.is_finite() || !lx.is_finite() || !ly.is_finite() {
          continue;
        }
        let px = ((*lx * zoom_x) * scale).round().max(0.0) as u32;
        let py = ((*ly * zoom_y) * scale).round().max(0.0) as u32;
        if px >= phys_size.width || py >= phys_size.height {
          continue;
        }
        let pw = (((*lw * zoom_x) * scale).round().max(0.0) as u32)
          .min(phys_size.width.saturating_sub(px));
        let ph = (((*lh * zoom_y) * scale).round().max(0.0) as u32)
          .min(phys_size.height.saturating_sub(py));
        if pw > 1 && ph > 1 {
          extra_rects.insert(key.clone(), (px as i32, py as i32, pw, ph, *extra_zoom));
        }
      }
    }

    if let Some(mgr_wv) = app.get_webview("manager") {
      if locked.should_apply_webview_bounds("manager", (0, 0, phys_size.width, phys_size.height)) {
        let _ = mgr_wv.set_bounds(tauri::Rect {
          position: tauri::PhysicalPosition::new(0, 0).into(),
          size: tauri::PhysicalSize::new(phys_size.width, phys_size.height).into(),
        });
      }
    }

    let auto_approve = locked.store.settings.auto_approve;
    for entry in locked.warm_pool.values() {
      let keep_visible = Some(&entry.webview_label) == active_committed_label.as_ref()
        || (stage_loading_behind && Some(&entry.webview_label) == active_loading_label.as_ref())
        || extra_rects.contains_key(&entry.account_key);
      let keep_group_behind =
        group_work_behind && locked.in_flight_group_members.contains_key(&entry.account_key);
      let keep_group_offscreen_win = !keep_visible
        && group_work_offscreen_win
        && locked.in_flight_group_members.contains_key(&entry.account_key);
      if keep_group_behind {
        Self::resume_warm_entry_if_needed(app, entry, auto_approve);
        let rect = (left_phys as i32, top_phys as i32, right_phys, wv_height_phys);
        if locked.should_apply_webview_bounds(&entry.webview_label, rect) {
          if let Some(wv) = app.get_webview(&entry.webview_label) {
            let _ = wv.set_bounds(tauri::Rect {
              position: tauri::PhysicalPosition::new(rect.0, rect.1).into(),
              size: tauri::PhysicalSize::new(rect.2, rect.3).into(),
            });
            let _ = wv.show();
          }
        }
      } else if keep_group_offscreen_win {
        Self::resume_warm_entry_if_needed(app, entry, auto_approve);
        let offscreen_x = (phys_size.width.max(3000) + 1200) as i32;
        let park_w = right_phys.max(800);
        let park_h = wv_height_phys.max(600);
        let rect = (offscreen_x, top_phys as i32, park_w, park_h);
        if locked.should_apply_webview_bounds(&entry.webview_label, rect) {
          if let Some(wv) = app.get_webview(&entry.webview_label) {
            let _ = wv.set_bounds(tauri::Rect {
              position: tauri::PhysicalPosition::new(rect.0, rect.1).into(),
              size: tauri::PhysicalSize::new(rect.2, rect.3).into(),
            });
            let _ = wv.show();
          }
        }
      } else if !keep_visible {
        if locked.take_reset_extra_zoom(&entry.webview_label, base_zoom) {
          if let Some(wv) = app.get_webview(&entry.webview_label) {
            let _ = wv.set_zoom(base_zoom);
          }
        }
        if locked.should_hide_webview(&entry.webview_label) {
          if let Some(wv) = app.get_webview(&entry.webview_label) {
            let _ = wv.hide();
          }
        }
      }
    }

    #[cfg(target_os = "macos")]
    if group_work_behind {
      if let Some(mgr_wv) = app.get_webview("manager") {
        platform::raise_macos_webview_to_front(&mgr_wv);
      }
    }

    #[cfg(not(windows))]
    let has_active_committed = active_committed_label.is_some();
    if let Some(active_label) = active_committed_label {
      let active_in_extra = locked
        .active_slot
        .as_ref()
        .is_some_and(|s| extra_rects.contains_key(&s.account_key));
      if !active_in_extra {
        if let Some(acc_wv) = app.get_webview(&active_label) {
          if locked.modal_active || right_phys <= 1 || wv_height_phys <= 1 {
            if locked.should_hide_webview(&active_label) {
              let _ = acc_wv.hide();
            }
            Self::set_right_webview_input_frozen(&acc_wv, locked.modal_active);
            if locked.modal_active && extra_rects.is_empty() {
              if let Some(mgr_wv) = app.get_webview("manager") {
                platform::raise_desktop_webview_to_front(&mgr_wv);
                platform::focus_desktop_webview(&mgr_wv);
              }
            }
          } else {
            if let Some(entry) = locked
              .active_slot
              .as_ref()
              .and_then(|s| locked.warm_pool.get(&s.account_key))
            {
              Self::resume_warm_entry_if_needed(app, entry, auto_approve);
            }
            if locked.take_reset_extra_zoom(&active_label, base_zoom) {
              let _ = acc_wv.set_zoom(base_zoom);
            }
            let rect = (left_phys as i32, top_phys as i32, right_phys, wv_height_phys);
            if locked.should_apply_webview_bounds(&active_label, rect) {
              let _ = acc_wv.set_bounds(tauri::Rect {
                position: tauri::PhysicalPosition::new(rect.0, rect.1).into(),
                size: tauri::PhysicalSize::new(rect.2, rect.3).into(),
              });
              #[cfg(target_os = "macos")]
              platform::apply_macos_webview_bottom_corners(&acc_wv, 19.0);
              let _ = acc_wv.show();
            }
            platform::raise_desktop_webview_to_front(&acc_wv);
            Self::set_right_webview_input_frozen(&acc_wv, false);
          }
        }
      }
    } else if extra_rects.is_empty() {
      if let Some(mgr_wv) = app.get_webview("manager") {
        platform::raise_desktop_webview_to_front(&mgr_wv);
        if locked.modal_active || main_win.is_focused().unwrap_or(false) {
          platform::focus_desktop_webview(&mgr_wv);
        }
        #[cfg(target_os = "macos")]
        {
          if let Some(loading_label) =
            active_loading_label.filter(|_| right_phys > 1 && wv_height_phys > 1)
          {
            if locked.take_reset_extra_zoom(&loading_label, base_zoom) {
              if let Some(loading_wv) = app.get_webview(&loading_label) {
                let _ = loading_wv.set_zoom(base_zoom);
              }
            }
            let rect = (left_phys as i32, top_phys as i32, right_phys, wv_height_phys);
            if locked.should_apply_webview_bounds(&loading_label, rect) {
              if let Some(loading_wv) = app.get_webview(&loading_label) {
                let _ = loading_wv.set_bounds(tauri::Rect {
                  position: tauri::PhysicalPosition::new(rect.0, rect.1).into(),
                  size: tauri::PhysicalSize::new(rect.2, rect.3).into(),
                });
                platform::apply_macos_webview_bottom_corners(&loading_wv, 19.0);
                let _ = loading_wv.show();
                platform::raise_desktop_webview_to_front(&mgr_wv);
              }
            }
          }
        }
      }
    }

    for (key, (px, py, pw, ph, extra_zoom)) in &extra_rects {
      if let Some(entry) = locked.warm_pool.get(key) {
        Self::resume_warm_entry_if_needed(app, entry, auto_approve);
        let rect = (*px, *py, *pw, *ph);
        let target_zoom = (base_zoom * extra_zoom.unwrap_or(1.0)).clamp(0.4, 2.0);
        if let Some(wv) = app.get_webview(&entry.webview_label) {
          if locked.should_apply_extra_zoom(&entry.webview_label, target_zoom, base_zoom) {
            let _ = wv.set_zoom(target_zoom);
          }
          if locked.should_apply_webview_bounds(&entry.webview_label, rect) {
            let _ = wv.set_bounds(tauri::Rect {
              position: tauri::PhysicalPosition::new(rect.0, rect.1).into(),
              size: tauri::PhysicalSize::new(rect.2, rect.3).into(),
            });
            #[cfg(target_os = "macos")]
            platform::apply_macos_webview_bottom_corners(&wv, 14.0);
            let _ = wv.show();
          }
          platform::raise_desktop_webview_to_front(&wv);
          Self::set_right_webview_input_frozen(&wv, false);
        }
      }
    }
    if locked.desktop_extra_blocked {
      for (key, ..) in &locked.desktop_extra_webviews {
        if let Some(entry) = locked.warm_pool.get(key) {
          if locked.take_reset_extra_zoom(&entry.webview_label, base_zoom) {
            if let Some(wv) = app.get_webview(&entry.webview_label) {
              let _ = wv.set_zoom(base_zoom);
            }
          }
          if locked.should_hide_webview(&entry.webview_label) {
            if let Some(wv) = app.get_webview(&entry.webview_label) {
              let _ = wv.hide();
            }
          }
        }
      }
      #[cfg(not(windows))]
      if extra_rects.is_empty() && (!has_active_committed || locked.modal_active) {
        if let Some(mgr_wv) = app.get_webview("manager") {
          platform::raise_desktop_webview_to_front(&mgr_wv);
          let _ = mgr_wv.set_focus();
        }
      }
    }

    {
      let mut cache = locked.desktop_layout_cache.lock().unwrap_or_else(|e| e.into_inner());
      cache.retain(|label, _| {
        label == "manager" || locked.warm_pool.values().any(|e| e.webview_label == *label)
      });
      let mut zcache = locked.desktop_extra_zoom_cache.lock().unwrap_or_else(|e| e.into_inner());
      zcache.retain(|label, _| locked.warm_pool.values().any(|e| e.webview_label == *label));
    }
  }

  #[cfg(desktop)]
  pub async fn recompute_desktop_bounds(&self, app: &AppHandle) {
    let locked = self.inner.lock().await;
    Self::apply_desktop_layout_locked(app, &locked);
  }

  pub(super) async fn run_gemini_keepalive_tick(self: &Arc<Self>, app: &AppHandle) {
    let targets: Vec<(AccountKey, Option<Url>, PathBuf)> = {
      let locked = self.inner.lock().await;
      locked
        .store
        .accounts
        .iter()
        .filter(|a| {
          a.provider_id.is_gemini()
            && a.auth_state == AuthState::Authenticated
            && !crate::protocol_gemini::is_keepalive_paused(&a.uuid)
        })
        .filter_map(|a| {
          let key = AccountKey {
            provider_id: a.provider_id.clone(),
            uuid: a.uuid.clone(),
          };
          if locked.store.pending_cleanup.contains(&key) {
            return None;
          }
          let proxy = Self::resolve_account_effective_proxy(&locked.store, a)
            .ok()
            .flatten();
          let pdir = locked.app_data_dir.join("profiles").join(&a.uuid);
          Some((key, proxy, pdir))
        })
        .collect()
    };

    for (idx, (key, proxy_url, profile_dir)) in targets.into_iter().enumerate() {
      if idx > 0 {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
      }
      let Ok(cookie_header) = self.read_protocol_cookie_header_for_key(app, &key).await else {
        continue;
      };
      let outcome = crate::protocol_gemini::keepalive_rotate_once(
        &profile_dir,
        &key.uuid,
        proxy_url.as_ref(),
        &cookie_header,
      )
      .await;
      if let crate::protocol_gemini::GeminiRotateOutcome::AuthFailed(_) = outcome {
        self.apply_logged_out_state(app, key, 0).await;
      }
    }
  }

  pub fn start_observability_loop(self: &Arc<Self>) {
    let mgr = Arc::clone(self);
    tauri::async_runtime::spawn(async move {
      tokio::time::sleep(std::time::Duration::from_secs(5)).await;
      loop {
        mgr.flush_telemetry_tick().await;
        tokio::time::sleep(std::time::Duration::from_secs(120)).await;
      }
    });
  }

  pub fn trigger_telemetry_flush(self: &Arc<Self>) {
    if !crate::observability::is_telemetry_enabled() {
      return;
    }
    let mgr = Arc::clone(self);
    tauri::async_runtime::spawn(async move {
      mgr.flush_telemetry_tick().await;
    });
  }

  async fn flush_telemetry_tick(&self) {
    if !crate::observability::is_telemetry_enabled() {
      return;
    }
    let Some(official_url) = crate::self_hosted_sync::official_server_url() else {
      return;
    };
    let (token_opt, is_pro, locale) = {
      let locked = self.inner.lock().await;
      let acct = &locked.store.cloud_account;
      let is_official = acct.is_logged_in()
        && crate::self_hosted_sync::same_server_origin(&official_url, &acct.server_url);
      let tok = is_official.then(|| acct.access_token.clone());
      let pro = is_official
        && acct.plan.eq_ignore_ascii_case("pro")
        && (acct.plan_expires_at_ms == 0 || acct.plan_expires_at_ms > now_ms());
      let loc = if self.ui_english.load(Ordering::Relaxed) {
        "en"
      } else {
        "zh-CN"
      };
      (tok, pro, loc)
    };
    let _ = crate::observability::flush_telemetry_once(
      &official_url,
      token_opt.as_deref(),
      is_pro,
      locale,
    )
    .await;
  }

  async fn build_diagnostic_meta_and_auth(
    &self,
  ) -> (serde_json::Value, Option<String>, Option<String>, PathBuf) {
    let official_url = crate::self_hosted_sync::official_server_url();
    let locked = self.inner.lock().await;
    let mut provider_counts: HashMap<String, usize> = HashMap::new();
    let mut auth_count = 0usize;
    for acc in &locked.store.accounts {
      *provider_counts
        .entry(acc.provider_id.as_str().to_string())
        .or_insert(0) += 1;
      if acc.auth_state == AuthState::Authenticated {
        auth_count += 1;
      }
    }
    let acct = &locked.store.cloud_account;
    let is_official = acct.is_logged_in()
      && official_url
        .as_deref()
        .is_some_and(|u| crate::self_hosted_sync::same_server_origin(u, &acct.server_url));
    let official_token = is_official.then(|| acct.access_token.clone());
    let is_pro = is_official
      && acct.plan.eq_ignore_ascii_case("pro")
      && (acct.plan_expires_at_ms == 0 || acct.plan_expires_at_ms > now_ms());

    let meta = serde_json::json!({
      "appVersion": env!("CARGO_PKG_VERSION"),
      "platform": crate::observability::normalized_platform_name(),
      "osInfo": crate::observability::os_info_label(),
      "accountCount": locked.store.accounts.len(),
      "authenticatedCount": auth_count,
      "providerCounts": provider_counts,
      "groupCount": locked.store.group_chats.len(),
      "externalAgentCount": locked.store.external_agents.len(),
      "proxyPoolCount": locked.store.proxy_pools.len(),
      "relayProxyEnabled": locked.store.settings.relay_proxy.enabled,
      "enableProtocolTransport": locked.store.settings.enable_protocol_transport,
      "autoApprove": locked.store.settings.auto_approve,
      "preventSleep": locked.store.settings.prevent_sleep,
      "officialAccountLoggedIn": is_official,
      "isPro": is_pro,
      "cloudSyncProvider": format!("{:?}", locked.store.settings.webdav.provider),
      "autoSyncEnabled": locked.store.settings.webdav.auto_sync_enabled,
      "telemetryEnabled": locked.store.settings.telemetry_enabled,
    });
    (meta, official_url, official_token, locked.app_data_dir.clone())
  }

  pub async fn build_diagnostic_preview(&self) -> crate::observability::DiagnosticPreview {
    let (meta, official_url, _, _) = self.build_diagnostic_meta_and_auth().await;
    let (logs_preview, log_lines) = crate::observability::read_sanitized_logs(128 * 1024);
    let byte_size = logs_preview.len();
    crate::observability::DiagnosticPreview {
      report_server_configured: official_url.is_some(),
      platform: crate::observability::normalized_platform_name().to_string(),
      app_version: env!("CARGO_PKG_VERSION").to_string(),
      os_info: crate::observability::os_info_label(),
      log_lines,
      byte_size,
      meta,
      logs_preview,
    }
  }

  pub async fn export_diagnostic_bundle(
    &self,
    app: &AppHandle,
    summary: Option<String>,
  ) -> Result<crate::observability::DiagnosticSubmitResult, String> {
    let (meta, _, _, app_data_dir) = self.build_diagnostic_meta_and_auth().await;
    let clean_summary = crate::observability::sanitize_diagnostic_text(
      summary.as_deref().unwrap_or("").trim(),
    );
    let (logs, log_lines) = crate::observability::read_sanitized_logs(256 * 1024);
    let meta_pretty = serde_json::to_string_pretty(&meta).unwrap_or_else(|_| "{}".to_string());
    let bundle = format!(
      "=== Diehao Diagnostic Bundle ===\nGeneratedAtMs: {}\nSummary: {}\n\n--- Environment Meta (Sanitized) ---\n{}\n\n--- Logs (Sanitized) ---\n{}\n",
      now_ms(),
      if clean_summary.is_empty() { "(none)" } else { &clean_summary },
      meta_pretty,
      if logs.is_empty() { "(no logs recorded)" } else { &logs }
    );
    let byte_size = bundle.len();
    let filename = format!("diehao-diag-{}.txt", now_ms() / 1000);
    #[cfg(desktop)]
    let configured_dir = self.configured_download_directory();
    #[cfg(not(desktop))]
    let configured_dir: Option<PathBuf> = None;
    let base_dir = configured_dir
      .or_else(|| app.path().download_dir().ok().filter(|p| p.is_dir()))
      .unwrap_or_else(|| app_data_dir.clone());
    let dest = base_dir.join(&filename);
    let fallback_dest = app_data_dir.join(&filename);
    let written_path = if std::fs::write(&dest, bundle.as_bytes()).is_ok() {
      dest
    } else {
      std::fs::write(&fallback_dest, bundle.as_bytes())
        .map_err(|e| format!("写入本地诊断日志失败: {e}"))?;
      fallback_dest
    };
    crate::observability::record_feature("diag.export");
    let path_str = written_path.to_string_lossy().to_string();
    Ok(crate::observability::DiagnosticSubmitResult {
      report_id: None,
      uploaded: false,
      saved_local_path: Some(path_str.clone()),
      log_lines,
      byte_size,
      message: format!("已导出脱敏诊断日志：{path_str}"),
    })
  }

  pub async fn submit_diagnostic_report(
    &self,
    _app: &AppHandle,
    summary: Option<String>,
  ) -> Result<crate::observability::DiagnosticSubmitResult, String> {
    let (meta, official_url, official_token, _) = self.build_diagnostic_meta_and_auth().await;
    let Some(base_url) = official_url else {
      return Err("当前安装包未配置官方日志接收服务，请改用「导出本地日志」发给开发者".to_string());
    };
    let clean_summary = summary.as_deref().unwrap_or("").trim();
    let (logs, log_lines) = crate::observability::read_sanitized_logs(256 * 1024);
    let byte_size = logs.len();
    let report_id = crate::observability::submit_diagnostic_report_to_server(
      &base_url,
      official_token.as_deref(),
      clean_summary,
      &meta,
      &logs,
    )
    .await?;
    crate::observability::record_feature("diag.submit");
    Ok(crate::observability::DiagnosticSubmitResult {
      report_id: Some(report_id.clone()),
      uploaded: true,
      saved_local_path: None,
      log_lines,
      byte_size,
      message: format!("脱敏日志已上报，工单号：{report_id}"),
    })
  }
}

#[cfg(desktop)]
struct DesktopProbeResult {
  is_auth: bool,
  logged_out: bool,
  stale_session: bool,
  page_error: String,
  page_diag: String,
  typed: String,
  email: String,
  display_name: String,
  avatar: String,
  quota_text: String,
  quota_pct: Option<u8>,
  quota_detail: Option<QuotaDetail>,
  pending_hotkey: Option<u8>,
}
