use base64::Engine as _;
use std::borrow::Cow;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const POOL_FAILOVER_CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
const POOL_FIRST_BYTE_TIMEOUT: Duration = Duration::from_secs(5);
const POOL_CLIENT_FIRST_FLIGHT_WAIT: Duration = Duration::from_millis(800);
const PROXY_CONNECT_READ_TIMEOUT: Duration = Duration::from_secs(18);
const MAX_HEADER_BYTES: usize = 32 * 1024;
const POOL_FAIL_THRESHOLD: u8 = 2;
const POOL_COOLDOWN: Duration = Duration::from_secs(90);

struct BridgeEntry {
  local_url: url::Url,
  shutdown: Option<tokio::sync::oneshot::Sender<()>>,
  last_used_ms: Arc<AtomicU64>,
  alive: Arc<AtomicBool>,
}

fn is_transient_accept_error(err: &std::io::Error) -> bool {
  matches!(
    err.kind(),
    std::io::ErrorKind::WouldBlock
      | std::io::ErrorKind::Interrupted
      | std::io::ErrorKind::ConnectionAborted
      | std::io::ErrorKind::ConnectionReset
      | std::io::ErrorKind::TimedOut
  ) || matches!(err.raw_os_error(), Some(24 | 23 | 55 | 105 | 12))
}

const MAX_WEBVIEW_BRIDGE_ENTRIES: usize = 48;
const MAX_MEDIA_BRIDGE_ENTRIES: usize = 32;

static BRIDGE_MAP: OnceLock<Mutex<HashMap<(String, bool, bool), BridgeEntry>>> = OnceLock::new();
static BRIDGE_LAST_ERRORS: OnceLock<Mutex<HashMap<u16, (Instant, String)>>> = OnceLock::new();

fn is_client_disconnect_noise(message: &str) -> bool {
  let low = message.to_ascii_lowercase();
  low.contains("broken pipe")
    || low.contains("connection reset by peer")
    || low.contains("connection aborted")
    || low.contains("unexpected eof")
    || low.contains("early eof")
    || low.contains("canceled")
    || low.contains("cancelled")
    || low.contains("os error 32")
    || low.contains("os error 54")
    || low.contains("os error 104")
    || low.contains("os error 10053")
    || low.contains("os error 10054")
}

fn record_bridge_error(local_port: u16, message: &str) {
  let trimmed = message.trim();
  if local_port == 0 || trimmed.is_empty() || is_client_disconnect_noise(trimmed) {
    return;
  }
  let map = BRIDGE_LAST_ERRORS.get_or_init(|| Mutex::new(HashMap::new()));
  if let Ok(mut guard) = map.lock() {
    let now = Instant::now();
    guard.retain(|_, (ts, _)| now.duration_since(*ts) < Duration::from_secs(30));
    guard.insert(local_port, (now, trimmed.to_string()));
  }
}

pub fn take_recent_bridge_error_for_url(local_url: &url::Url) -> Option<String> {
  let host = local_url.host_str()?.trim_matches(['[', ']']);
  if host != "127.0.0.1" && host != "::1" && !host.eq_ignore_ascii_case("localhost") {
    return None;
  }
  let port = local_url.port()?;
  let map = BRIDGE_LAST_ERRORS.get()?;
  let mut guard = map.lock().ok()?;
  let (ts, msg) = guard.remove(&port)?;
  if Instant::now().duration_since(ts) <= Duration::from_secs(15) {
    Some(msg)
  } else {
    None
  }
}

trait ProxyStream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<Stream: AsyncRead + AsyncWrite + Unpin + Send> ProxyStream for Stream {}

pub fn hash_pool_node_index(account_uuid: &str, len: usize) -> usize {
  if len == 0 {
    return 0;
  }
  let mut hash: u64 = 14695981039346656037;
  for b in account_uuid.as_bytes() {
    hash ^= *b as u64;
    hash = hash.wrapping_mul(1099511628211);
  }
  (hash as usize) % len
}

#[derive(Debug, Clone)]
pub struct PoolRouteState {
  pub pool_id: String,
  pub proxies: Vec<url::Url>,
  pub pinned_index: usize,
  pub manual_pinned: bool,
  pub dynamic_rotating: bool,
  pub rr_cursor: usize,
  pub fail_counts: Vec<u8>,
  pub cooldown_until: Vec<Option<Instant>>,
}

impl PoolRouteState {
  fn new(
    account_uuid: &str,
    pool_id: &str,
    proxies: Vec<url::Url>,
    preferred_index: Option<usize>,
    dynamic_rotating: bool,
  ) -> Self {
    let manual_pinned = preferred_index.is_some_and(|i| i < proxies.len());
    let pinned_index = match preferred_index {
      Some(idx) if idx < proxies.len() => idx,
      _ => hash_pool_node_index(account_uuid, proxies.len()),
    };
    Self {
      pool_id: pool_id.to_string(),
      fail_counts: vec![0; proxies.len()],
      cooldown_until: vec![None; proxies.len()],
      proxies,
      pinned_index,
      manual_pinned,
      dynamic_rotating,
      rr_cursor: pinned_index,
    }
  }

  fn update_proxies(
    &mut self,
    account_uuid: Option<&str>,
    pool_id: &str,
    new_proxies: Vec<url::Url>,
    preferred_index: Option<Option<usize>>,
    dynamic_rotating: bool,
  ) {
    let pool_changed = self.pool_id != pool_id;
    self.pool_id = pool_id.to_string();
    self.dynamic_rotating = dynamic_rotating;
    let prev_pinned_url = self.proxies.get(self.pinned_index).map(|u| u.as_str().to_string());
    let (new_pinned, next_manual) = match preferred_index {
      Some(Some(idx)) if idx < new_proxies.len() => (idx, true),
      Some(Some(_)) => (hash_pool_node_index(account_uuid.unwrap_or_default(), new_proxies.len()), false),
      Some(None) => {
        if self.manual_pinned || pool_changed {
          (hash_pool_node_index(account_uuid.unwrap_or_default(), new_proxies.len()), false)
        } else {
          let kept = prev_pinned_url
            .and_then(|prev| new_proxies.iter().position(|u| u.as_str() == prev))
            .unwrap_or_else(|| {
              if new_proxies.is_empty() {
                0
              } else {
                self.pinned_index % new_proxies.len()
              }
            });
          (kept, false)
        }
      }
      None => {
        let kept = prev_pinned_url
          .and_then(|prev| new_proxies.iter().position(|u| u.as_str() == prev))
          .unwrap_or_else(|| {
            if new_proxies.is_empty() {
              0
            } else {
              self.pinned_index % new_proxies.len()
            }
          });
        (kept, self.manual_pinned)
      }
    };
    self.fail_counts = vec![0; new_proxies.len()];
    self.cooldown_until = vec![None; new_proxies.len()];
    self.proxies = new_proxies;
    self.pinned_index = new_pinned;
    self.manual_pinned = next_manual;
  }

  fn candidate_indices(&mut self) -> Vec<usize> {
    let now = Instant::now();
    for i in 0..self.proxies.len() {
      if let Some(until) = self.cooldown_until[i] {
        if now >= until {
          self.cooldown_until[i] = None;
          self.fail_counts[i] = 0;
        }
      }
    }
    let len = self.proxies.len();
    if len == 0 {
      return Vec::new();
    }
    if !self.dynamic_rotating || self.manual_pinned {
      let idx = self.pinned_index.min(len - 1);
      return vec![idx];
    }
    let start = if self.dynamic_rotating && len > 1 {
      let cur = self.rr_cursor % len;
      self.rr_cursor = self.rr_cursor.wrapping_add(1);
      cur
    } else {
      self.pinned_index.min(len - 1)
    };
    let mut out = Vec::with_capacity(len);
    for offset in 0..len {
      let idx = (start + offset) % len;
      if self.cooldown_until[idx].is_none() {
        out.push(idx);
      }
    }
    if out.is_empty() {
      // Half-open fallback: if every node is cooling down, probe the soonest-to-recover node
      // instead of hard-failing the entire pool for the full cooldown window.
      if let Some((best_idx, _)) = self
        .cooldown_until
        .iter()
        .enumerate()
        .min_by_key(|(_, until)| until.unwrap_or(now))
      {
        out.push(best_idx);
      }
    }
    out
  }

  fn mark_success(&mut self, idx: usize) {
    if idx < self.proxies.len() {
      self.fail_counts[idx] = 0;
      self.cooldown_until[idx] = None;
    }
  }

  fn mark_failure(&mut self, idx: usize) {
    let len = self.proxies.len();
    if idx < len {
      self.fail_counts[idx] = self.fail_counts[idx].saturating_add(1);
      if self.dynamic_rotating && self.fail_counts[idx] >= POOL_FAIL_THRESHOLD {
        self.cooldown_until[idx] = Some(Instant::now() + POOL_COOLDOWN);
      }
    }
  }
}

type PoolListenerEntry = (
  url::Url,
  Arc<RwLock<PoolRouteState>>,
  Arc<AtomicBool>,
  Arc<AtomicBool>,
  Arc<AtomicU64>,
);
static POOL_ACCOUNT_MAP: OnceLock<Mutex<HashMap<String, PoolListenerEntry>>> = OnceLock::new();

fn now_unix_ms() -> u64 {
  std::time::SystemTime::now()
    .duration_since(std::time::UNIX_EPOCH)
    .map(|d| d.as_millis() as u64)
    .unwrap_or(0)
}

#[cfg(target_os = "ios")]
fn is_local_listener_reachable(port: u16) -> bool {
  let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
  std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(80)).is_ok()
}

#[cfg(target_os = "ios")]
pub fn invalidate_unreachable_pool_listeners() {
  let Some(map) = POOL_ACCOUNT_MAP.get() else {
    return;
  };
  let entries: Vec<(String, u16, Arc<AtomicBool>, Arc<AtomicU64>)> = {
    let Ok(guard) = map.lock() else {
      return;
    };
    guard
      .iter()
      .filter_map(|(k, (u, _, _, alive, checked))| {
        Some((k.clone(), u.port()?, Arc::clone(alive), Arc::clone(checked)))
      })
      .collect()
  };
  let mut dead_keys = Vec::new();
  let now = now_unix_ms();
  for (key, port, alive, checked) in entries {
    if !alive.load(Ordering::Acquire) || !is_local_listener_reachable(port) {
      alive.store(false, Ordering::Release);
      dead_keys.push(key);
    } else {
      checked.store(now, Ordering::Relaxed);
    }
  }
  if !dead_keys.is_empty() {
    if let Ok(mut guard) = map.lock() {
      for key in dead_keys {
        if let Some((_, _, _, alive, _)) = guard.get(&key) {
          if !alive.load(Ordering::Acquire) {
            guard.remove(&key);
          }
        }
      }
    }
  }
}

pub fn is_dynamic_rotating_proxy(proxy_url: &url::Url) -> bool {
  if crate::platform::proxy_url_has_rand_template(proxy_url.as_str()) {
    return true;
  }
  let Some(map) = POOL_ACCOUNT_MAP.get() else {
    return false;
  };
  let Ok(guard) = map.lock() else {
    return false;
  };
  guard.values().any(|(local_url, _, dyn_flag, alive, _)| {
    alive.load(Ordering::Acquire)
      && local_url.as_str() == proxy_url.as_str()
      && dyn_flag.load(Ordering::Relaxed)
  })
}

pub fn resolve_pool_http_proxy(
  account_uuid: &str,
  pool_id: &str,
  proxies: Vec<url::Url>,
  preferred_index: Option<usize>,
  dynamic_rotating: bool,
) -> Result<url::Url, String> {
  if proxies.is_empty() {
    return Err("代理池内没有可用节点，已阻止直连".to_string());
  }
  let map = POOL_ACCOUNT_MAP.get_or_init(|| Mutex::new(HashMap::new()));
  let mut guard = map.lock().map_err(|_| "代理池路由锁异常".to_string())?;
  if let Some((local_url, state_arc, dyn_flag, alive, last_checked_ms)) = guard.get(account_uuid) {
    #[cfg_attr(not(target_os = "ios"), allow(unused_mut))]
    let mut still_alive = alive.load(Ordering::Acquire);
    #[cfg(target_os = "ios")]
    if still_alive {
      let now = now_unix_ms();
      let prev = last_checked_ms.load(Ordering::Relaxed);
      if now.saturating_sub(prev) > 3_000 {
        if local_url.port().is_some_and(is_local_listener_reachable) {
          last_checked_ms.store(now, Ordering::Relaxed);
        } else {
          alive.store(false, Ordering::Release);
          still_alive = false;
        }
      }
    }
    #[cfg(not(target_os = "ios"))]
    let _ = last_checked_ms;
    if still_alive {
      dyn_flag.store(dynamic_rotating, Ordering::Relaxed);
      let url_clone = local_url.clone();
      let pid = pool_id.to_string();
      let uuid_owned = account_uuid.to_string();
      match state_arc.try_write() {
        Ok(mut w) => w.update_proxies(
          Some(&uuid_owned),
          &pid,
          proxies,
          Some(preferred_index),
          dynamic_rotating,
        ),
        Err(_) => {
          let state_clone = Arc::clone(state_arc);
          tauri::async_runtime::spawn(async move {
            let mut w = state_clone.write().await;
            w.update_proxies(
              Some(&uuid_owned),
              &pid,
              proxies,
              Some(preferred_index),
              dynamic_rotating,
            );
          });
        }
      }
      return Ok(url_clone);
    }
    guard.remove(account_uuid);
  }

  let std_listener = std::net::TcpListener::bind("127.0.0.1:0")
    .map_err(|e| format!("启动代理池本地路由失败: {e}"))?;
  std_listener
    .set_nonblocking(true)
    .map_err(|e| format!("配置代理池监听失败: {e}"))?;
  let local_addr = std_listener
    .local_addr()
    .map_err(|e| format!("获取代理池端口失败: {e}"))?;
  let local_url = url::Url::parse(&format!("http://127.0.0.1:{}", local_addr.port()))
    .map_err(|e| format!("生成代理池地址失败: {e}"))?;

  let local_port = local_addr.port();
  let dyn_flag = Arc::new(AtomicBool::new(dynamic_rotating));
  let alive = Arc::new(AtomicBool::new(true));
  let alive_for_task = Arc::clone(&alive);
  let state_arc = Arc::new(RwLock::new(PoolRouteState::new(
    account_uuid,
    pool_id,
    proxies,
    preferred_index,
    dynamic_rotating,
  )));
  let state_for_task = Arc::clone(&state_arc);
  tauri::async_runtime::spawn(async move {
    let Ok(listener) = TcpListener::from_std(std_listener) else {
      alive_for_task.store(false, Ordering::Release);
      return;
    };
    let mut consecutive_errs: u32 = 0;
    loop {
      match listener.accept().await {
        Ok((stream, _)) => {
          consecutive_errs = 0;
          let st = Arc::clone(&state_for_task);
          tauri::async_runtime::spawn(async move {
            if let Err(err) = handle_pool_client(stream, st).await {
              record_bridge_error(local_port, &err);
            }
          });
        }
        Err(err) if is_transient_accept_error(&err) && consecutive_errs < 32 => {
          consecutive_errs += 1;
          tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(_) => break,
      }
    }
    alive_for_task.store(false, Ordering::Release);
  });

  guard.insert(
    account_uuid.to_string(),
    (
      local_url.clone(),
      state_arc,
      dyn_flag,
      alive,
      Arc::new(AtomicU64::new(now_unix_ms())),
    ),
  );
  Ok(local_url)
}

pub fn update_account_pool_route_if_present(
  account_uuid: &str,
  pool_id: &str,
  proxies: Vec<url::Url>,
  preferred_index: Option<usize>,
  dynamic_rotating: bool,
) {
  let Some(map) = POOL_ACCOUNT_MAP.get() else {
    return;
  };
  let (state_arc, dyn_flag) = {
    let Ok(guard) = map.lock() else {
      return;
    };
    let Some((_, state_arc, dyn_flag, _, _)) = guard.get(account_uuid) else {
      return;
    };
    (Arc::clone(state_arc), Arc::clone(dyn_flag))
  };
  dyn_flag.store(dynamic_rotating, Ordering::Relaxed);
  let pid = pool_id.to_string();
  let uuid_owned = account_uuid.to_string();
  match state_arc.try_write() {
    Ok(mut w) => w.update_proxies(
      Some(&uuid_owned),
      &pid,
      proxies,
      Some(preferred_index),
      dynamic_rotating,
    ),
    Err(_) => {
      let state_clone = Arc::clone(&state_arc);
      tauri::async_runtime::spawn(async move {
        let mut w = state_clone.write().await;
        w.update_proxies(
          Some(&uuid_owned),
          &pid,
          proxies,
          Some(preferred_index),
          dynamic_rotating,
        );
      });
    }
  };
}

fn format_connect_target(clean_host: &str, target_port: u16) -> String {
  if clean_host.contains(':') {
    format!("[{clean_host}]:{target_port}")
  } else {
    format!("{clean_host}:{target_port}")
  }
}

fn resolve_system_proxy_with_matcher(
  matcher: &hyper_util::client::proxy::matcher::Matcher,
  target_host: &str,
  target_port: u16,
) -> Option<url::Url> {
  let connect_host = format_connect_target(target_host, target_port);
  let uri = format!("https://{connect_host}/").parse().ok()?;
  let intercept = matcher.intercept(&uri)?;
  let mut upstream = url::Url::parse(&intercept.uri().to_string()).ok()?;
  let basic = intercept.basic_auth().and_then(|value| {
    let encoded = value.to_str().ok()?.strip_prefix("Basic ")?;
    let raw = base64::engine::general_purpose::STANDARD.decode(encoded).ok()?;
    String::from_utf8(raw).ok()
  });
  if let Some((username, password)) = intercept
    .raw_auth()
    .or_else(|| basic.as_deref().and_then(|raw| raw.split_once(':')))
  {
    let _ = upstream.set_username(username);
    let _ = upstream.set_password(Some(password));
  }
  Some(upstream)
}

fn is_socks5_scheme(scheme: &str) -> bool {
  matches!(scheme.to_ascii_lowercase().as_str(), "socks5" | "socks5h" | "socks")
}

fn is_loopback_or_private_host(host: &str) -> bool {
  let clean = host.trim().trim_matches(['[', ']']);
  if clean.eq_ignore_ascii_case("localhost") || clean.ends_with(".local") {
    return true;
  }
  match clean.parse::<IpAddr>() {
    Ok(IpAddr::V4(v4)) => {
      v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.is_unspecified()
    }
    Ok(IpAddr::V6(v6)) => {
      v6.is_loopback()
        || v6.is_unspecified()
        || (v6.segments()[0] & 0xfe00) == 0xfc00
        || (v6.segments()[0] & 0xffc0) == 0xfe80
    }
    Err(_) => false,
  }
}

fn host_matches_bypass_pattern(host: &str, pattern: &str) -> bool {
  let clean_host = host.trim().trim_matches(['[', ']']).to_ascii_lowercase();
  let pat = pattern.trim().to_ascii_lowercase();
  if clean_host.is_empty() || pat.is_empty() {
    return false;
  }
  if pat == "*" {
    return true;
  }
  if pat == "<local>" {
    return !clean_host.contains('.') || is_loopback_or_private_host(&clean_host);
  }
  let pat_host = pat
    .split_once("://")
    .map(|(_, rest)| rest)
    .unwrap_or(&pat)
    .split('/')
    .next()
    .unwrap_or(&pat);
  let pat_host = pat_host
    .rsplit_once(':')
    .filter(|(_, p)| p.chars().all(|c| c.is_ascii_digit()))
    .map(|(h, _)| h)
    .unwrap_or(pat_host)
    .trim_matches(['[', ']']);
  if pat_host.is_empty() {
    return false;
  }
  if let Some(suffix) = pat_host.strip_prefix("*.") {
    return clean_host == suffix || clean_host.ends_with(&format!(".{suffix}"));
  }
  if let Some(suffix) = pat_host.strip_prefix('.') {
    return clean_host == suffix || clean_host.ends_with(&format!(".{suffix}"));
  }
  if let Some(prefix) = pat_host.strip_suffix('*') {
    return clean_host.starts_with(prefix);
  }
  clean_host == pat_host || clean_host.ends_with(&format!(".{pat_host}"))
}

fn is_host_bypassed_by_env_no_proxy(host: &str) -> bool {
  for key in ["NO_PROXY", "no_proxy"] {
    if let Ok(raw) = std::env::var(key) {
      for item in raw.split([',', ';']) {
        if host_matches_bypass_pattern(host, item) {
          return true;
        }
      }
    }
  }
  false
}

fn normalize_proxy_scheme_url(mut parsed: url::Url) -> Option<url::Url> {
  if parsed.scheme().eq_ignore_ascii_case("socks") {
    let rewritten = format!("socks5{}", &parsed.as_str()[5..]);
    parsed = url::Url::parse(&rewritten).ok()?;
  }
  if matches!(
    parsed.scheme().to_ascii_lowercase().as_str(),
    "http" | "https" | "socks5" | "socks5h"
  ) && parsed.host_str().is_some()
    && parsed.port_or_known_default().is_some()
  {
    Some(parsed)
  } else {
    None
  }
}

fn resolve_env_fallback_proxy(target_host: &str) -> Option<url::Url> {
  if is_loopback_or_private_host(target_host) || is_host_bypassed_by_env_no_proxy(target_host) {
    return None;
  }
  for key in ["ALL_PROXY", "all_proxy", "HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"] {
    let Ok(raw) = std::env::var(key) else {
      continue;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
      continue;
    }
    let normalized = if trimmed.contains("://") {
      trimmed.to_string()
    } else {
      format!("http://{trimmed}")
    };
    if let Ok(parsed) = url::Url::parse(&normalized) {
      if let Some(clean) = normalize_proxy_scheme_url(parsed) {
        return Some(clean);
      }
    }
  }
  None
}

#[cfg(windows)]
fn resolve_windows_registry_socks_proxy(target_host: &str) -> Option<url::Url> {
  use windows::core::HSTRING;
  use windows::Win32::System::Registry::{
    RegGetValueW, HKEY_CURRENT_USER, RRF_RT_REG_DWORD, RRF_RT_REG_SZ,
  };

  if is_loopback_or_private_host(target_host) {
    return None;
  }
  let subkey = HSTRING::from(r"Software\Microsoft\Windows\CurrentVersion\Internet Settings");
  let enable_name = HSTRING::from("ProxyEnable");
  let mut enabled: u32 = 0;
  let mut enabled_size = size_of::<u32>() as u32;
  let enabled_res = unsafe {
    RegGetValueW(
      HKEY_CURRENT_USER,
      &subkey,
      &enable_name,
      RRF_RT_REG_DWORD,
      None,
      Some((&mut enabled as *mut u32).cast()),
      Some(&mut enabled_size),
    )
  };
  if enabled_res.is_err() || enabled == 0 {
    return None;
  }

  let override_name = HSTRING::from("ProxyOverride");
  let mut ov_buf = vec![0u16; 2048];
  let mut ov_bytes = (ov_buf.len() * size_of::<u16>()) as u32;
  let ov_res = unsafe {
    RegGetValueW(
      HKEY_CURRENT_USER,
      &subkey,
      &override_name,
      RRF_RT_REG_SZ,
      None,
      Some(ov_buf.as_mut_ptr().cast()),
      Some(&mut ov_bytes),
    )
  };
  if ov_res.is_ok() && ov_bytes >= 2 {
    let ov_raw = String::from_utf16_lossy(&ov_buf[..(ov_bytes as usize / size_of::<u16>())]);
    let ov_raw = ov_raw.trim_end_matches('\0');
    for pat in ov_raw.split([';', ',']) {
      if host_matches_bypass_pattern(target_host, pat) {
        return None;
      }
    }
  }

  let server_name = HSTRING::from("ProxyServer");
  let mut buf = vec![0u16; 1024];
  let mut buf_bytes = (buf.len() * size_of::<u16>()) as u32;
  let server_res = unsafe {
    RegGetValueW(
      HKEY_CURRENT_USER,
      &subkey,
      &server_name,
      RRF_RT_REG_SZ,
      None,
      Some(buf.as_mut_ptr().cast()),
      Some(&mut buf_bytes),
    )
  };
  if server_res.is_err() || buf_bytes < 2 {
    return None;
  }
  let raw = String::from_utf16_lossy(&buf[..(buf_bytes as usize / size_of::<u16>())]);
  let raw = raw.trim_end_matches('\0').trim();
  for entry in raw.split(';') {
    let entry = entry.trim();
    if let Some((scheme, addr)) = entry.split_once('=') {
      let scheme_low = scheme.trim().to_ascii_lowercase();
      if matches!(scheme_low.as_str(), "socks" | "socks5" | "socks5h") {
        let addr = addr.trim();
        let candidate = if addr.contains("://") {
          addr.to_string()
        } else {
          format!("socks5://{addr}")
        };
        if let Ok(parsed) = url::Url::parse(&candidate) {
          if let Some(clean) = normalize_proxy_scheme_url(parsed) {
            return Some(clean);
          }
        }
      }
    }
  }
  None
}

fn resolve_system_proxy_for_host(target_host: &str, target_port: u16) -> Option<url::Url> {
  if is_loopback_or_private_host(target_host) {
    return None;
  }
  let matcher = hyper_util::client::proxy::matcher::Matcher::from_system();
  if let Some(found) = resolve_system_proxy_with_matcher(&matcher, target_host, target_port) {
    return normalize_proxy_scheme_url(found);
  }
  #[cfg(windows)]
  if let Some(found) = resolve_windows_registry_socks_proxy(target_host) {
    return Some(found);
  }
  resolve_env_fallback_proxy(target_host)
}

pub fn detect_system_proxy_for_socks5(upstream: &url::Url) -> Option<url::Url> {
  if !is_socks5_scheme(upstream.scheme()) {
    return None;
  }
  let host = upstream.host_str()?.trim_matches(['[', ']']);
  if host.is_empty() || is_loopback_or_private_host(host) {
    return None;
  }
  let port = upstream.port_or_known_default()?;
  let sys = resolve_system_proxy_for_host(host, port)?;
  let sys_host = sys.host_str()?.trim_matches(['[', ']']);
  let sys_port = sys.port_or_known_default()?;
  if sys_host.eq_ignore_ascii_case(host) && sys_port == port {
    return None;
  }
  Some(sys)
}

pub async fn connect_proxied_tcp(
  proxy_url: Option<&url::Url>,
  target_host: &str,
  target_port: u16,
) -> Result<TcpStream, String> {
  let clean_host = target_host.trim_matches(['[', ']']);
  let connect_target = format_connect_target(clean_host, target_port);
  let effective_upstream = proxy_url
    .cloned()
    .or_else(|| resolve_system_proxy_for_host(clean_host, target_port));
  let Some(ref upstream) = effective_upstream else {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&connect_target))
      .await
      .map_err(|_| "直连目标主机超时".to_string())?
      .map_err(|e| format!("直连目标主机失败: {e}"))?;
    let _ = stream.set_nodelay(true);
    return Ok(stream);
  };

  let effective = resolve_local_http_proxy(upstream)?;
  let mut stream = connect_upstream_tcp(&effective).await?;
  let connect_req = format!(
    "CONNECT {connect_target} HTTP/1.1\r\nHost: {connect_target}\r\n\r\n"
  );
  stream
    .write_all(connect_req.as_bytes())
    .await
    .map_err(|e| format!("发送代理 CONNECT 失败: {e}"))?;
  let (resp_buf, resp_end) = tokio::time::timeout(PROXY_CONNECT_READ_TIMEOUT, read_http_head(&mut stream))
    .await
    .map_err(|_| "读取代理 CONNECT 响应超时".to_string())??;
  let status_line = std::str::from_utf8(&resp_buf[..resp_end])
    .unwrap_or_default()
    .lines()
    .next()
    .unwrap_or_default();
  let code = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|s| s.parse::<u16>().ok())
    .unwrap_or(0);
  if !(200..300).contains(&code) {
    return Err(format!("代理拒绝 WebSocket CONNECT: {status_line}"));
  }
  Ok(stream)
}

pub fn sync_pool_routes(pool_id: &str, proxies: &[url::Url], dynamic_rotating: bool) {
  let Some(map) = POOL_ACCOUNT_MAP.get() else {
    return;
  };
  let Ok(guard) = map.lock() else {
    return;
  };
  for (_, (_, state_arc, dyn_flag, _, _)) in guard.iter() {
    let pid = pool_id.to_string();
    let list = proxies.to_vec();
    match state_arc.try_write() {
      Ok(mut w) => {
        if w.pool_id == pid {
          dyn_flag.store(dynamic_rotating, Ordering::Relaxed);
          w.update_proxies(None, &pid, list, None, dynamic_rotating);
        }
      }
      Err(_) => {
        let state_clone = Arc::clone(state_arc);
        let dyn_clone = Arc::clone(dyn_flag);
        tauri::async_runtime::spawn(async move {
          let mut w = state_clone.write().await;
          if w.pool_id == pid {
            dyn_clone.store(dynamic_rotating, Ordering::Relaxed);
            w.update_proxies(None, &pid, list, None, dynamic_rotating);
          }
        });
      }
    }
  }
}

fn needs_local_bridge(proxy: &url::Url) -> bool {
  match proxy.scheme() {
    "http" => !proxy.username().is_empty() || proxy.password().is_some(),
    "https" | "socks" | "socks5" | "socks5h" => true,
    _ => false,
  }
}

pub fn resolve_local_http_proxy(upstream: &url::Url) -> Result<url::Url, String> {
  if !needs_local_bridge(upstream) {
    return Ok(upstream.clone());
  }
  resolve_http_proxy_bridge(upstream, false, false)
}

pub fn resolve_local_http_proxy_direct(upstream: &url::Url) -> Result<url::Url, String> {
  if !needs_local_bridge(upstream) {
    return Ok(upstream.clone());
  }
  resolve_http_proxy_bridge(upstream, false, true)
}

pub(crate) fn resolve_media_http_proxy(upstream: &url::Url) -> Result<url::Url, String> {
  if !matches!(upstream.scheme(), "http" | "https" | "socks5" | "socks5h") {
    return Err("媒体下载代理协议不受支持".to_string());
  }
  resolve_http_proxy_bridge(upstream, true, false)
}

fn resolve_http_proxy_bridge(
  upstream: &url::Url,
  public_only: bool,
  skip_system_proxy: bool,
) -> Result<url::Url, String> {
  let key = (upstream.as_str().to_string(), public_only, skip_system_proxy);
  let now = crate::storage::now_ms();
  let map = BRIDGE_MAP.get_or_init(|| Mutex::new(HashMap::new()));
  let mut guard = map.lock().map_err(|_| "代理桥接缓存锁异常".to_string())?;
  if let Some(existing) = guard.get_mut(&key) {
    if existing.alive.load(Ordering::Acquire) {
      existing.last_used_ms.store(now, Ordering::Relaxed);
      return Ok(existing.local_url.clone());
    }
    guard.remove(&key);
  }

  let std_listener = std::net::TcpListener::bind("127.0.0.1:0")
    .map_err(|e| format!("启动本地代理转发失败: {e}"))?;
  std_listener
    .set_nonblocking(true)
    .map_err(|e| format!("配置本地代理监听失败: {e}"))?;
  let local_addr = std_listener
    .local_addr()
    .map_err(|e| format!("获取本地代理端口失败: {e}"))?;
  let local_url = url::Url::parse(&format!("http://127.0.0.1:{}", local_addr.port()))
    .map_err(|e| format!("生成本地代理地址失败: {e}"))?;

  let max_entries = if public_only {
    MAX_MEDIA_BRIDGE_ENTRIES
  } else {
    MAX_WEBVIEW_BRIDGE_ENTRIES
  };
  while guard.keys().filter(|(_, p, _)| *p == public_only).count() >= max_entries {
    let Some(oldest_key) = guard
      .iter()
      .filter(|((_, p, _), _)| *p == public_only)
      .min_by_key(|(_, entry)| entry.last_used_ms.load(Ordering::Relaxed))
      .map(|(k, _)| k.clone())
    else {
      break;
    };
    if let Some(mut evicted) = guard.remove(&oldest_key) {
      crate::protocol_client::evict_protocol_http_client_by_local_url(evicted.local_url.as_str());
      if let Some(tx) = evicted.shutdown.take() {
        let _ = tx.send(());
      }
    }
  }

  let local_port = local_addr.port();
  let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
  let upstream_owned = upstream.clone();
  let last_used_ms = Arc::new(AtomicU64::new(now));
  let last_used_for_task = Arc::clone(&last_used_ms);
  let alive = Arc::new(AtomicBool::new(true));
  let alive_for_task = Arc::clone(&alive);
  tauri::async_runtime::spawn(async move {
    let Ok(listener) = TcpListener::from_std(std_listener) else {
      alive_for_task.store(false, Ordering::Release);
      return;
    };
    let mut consecutive_errs: u32 = 0;
    loop {
      tokio::select! {
        _ = &mut shutdown_rx => break,
        res = listener.accept() => {
          match res {
            Ok((stream, _)) => {
              consecutive_errs = 0;
              last_used_for_task.store(crate::storage::now_ms(), Ordering::Relaxed);
              let upstream_clone = upstream_owned.clone();
              tauri::async_runtime::spawn(async move {
                if let Err(err) =
                  handle_client(stream, upstream_clone, public_only, skip_system_proxy).await
                {
                  record_bridge_error(local_port, &err);
                }
              });
            }
            Err(err) if is_transient_accept_error(&err) && consecutive_errs < 32 => {
              consecutive_errs += 1;
              tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(_) => break,
          }
        }
      }
    }
    alive_for_task.store(false, Ordering::Release);
  });

  guard.insert(
    key,
    BridgeEntry {
      local_url: local_url.clone(),
      shutdown: Some(shutdown_tx),
      last_used_ms,
      alive,
    },
  );
  Ok(local_url)
}

fn decode_url_component(raw: &str) -> String {
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'%' && i + 2 < bytes.len() {
      if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
        if let Ok(val) = u8::from_str_radix(hex, 16) {
          out.push(val);
          i += 3;
          continue;
        }
      }
    }
    out.push(bytes[i]);
    i += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

fn build_basic_auth_header(upstream: &url::Url) -> Option<String> {
  if upstream.username().is_empty() && upstream.password().is_none() {
    return None;
  }
  let user = decode_url_component(upstream.username());
  let pass = upstream.password().map(decode_url_component).unwrap_or_default();
  let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
  Some(format!("Basic {token}"))
}

async fn read_http_head<S: AsyncRead + Unpin>(stream: &mut S) -> Result<(Vec<u8>, usize), String> {
  let mut buf = Vec::with_capacity(2048);
  let mut chunk = [0u8; 2048];
  loop {
    let n = stream
      .read(&mut chunk)
      .await
      .map_err(|e| format!("读取代理请求失败: {e}"))?;
    if n == 0 {
      return Err("客户端提前断开连接".to_string());
    }
    buf.extend_from_slice(&chunk[..n]);
    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
      return Ok((buf, pos + 4));
    }
    if buf.len() > MAX_HEADER_BYTES {
      return Err("HTTP 代理请求头过大".to_string());
    }
  }
}

fn split_host_port(authority: &str, default_port: u16) -> Result<(String, u16), String> {
  let trimmed = authority.trim();
  if let Some(rest) = trimmed.strip_prefix('[') {
    let (host, after) = rest.split_once(']').ok_or_else(|| "IPv6 目标格式无效".to_string())?;
    let port = if let Some(p) = after.strip_prefix(':') {
      p.parse::<u16>().map_err(|_| "目标端口无效".to_string())?
    } else if after.is_empty() {
      default_port
    } else {
      return Err("IPv6 目标格式无效".to_string());
    };
    return Ok((host.to_string(), port));
  }
  if let Some((host, port_str)) = trimmed.rsplit_once(':') {
    let port = port_str.parse::<u16>().map_err(|_| "目标端口无效".to_string())?;
    return Ok((host.to_string(), port));
  }
  Ok((trimmed.to_string(), default_port))
}

async fn connect_upstream_tcp(upstream: &url::Url) -> Result<TcpStream, String> {
  let host = upstream.host_str().ok_or_else(|| "代理缺少主机".to_string())?;
  let port = upstream.port_or_known_default().ok_or_else(|| "代理缺少端口".to_string())?;
  let address = (host.trim_matches(['[', ']']), port);
  let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address))
    .await
    .map_err(|_| "连接代理服务器超时".to_string())?
    .map_err(|e| format!("连接代理服务器失败: {e}"))?;
  let _ = stream.set_nodelay(true);
  Ok(stream)
}

async fn connect_direct_proxy_stream(proxy: &url::Url) -> Result<Box<dyn ProxyStream>, String> {
  let stream = connect_upstream_tcp(proxy).await?;
  if proxy.scheme() != "https" {
    return Ok(Box::new(stream));
  }
  let host = proxy.host_str().ok_or_else(|| "代理缺少主机".to_string())?.trim_matches(['[', ']']);
  let handshake = async {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let config = CONFIG.get_or_init(|| {
      let _ = crate::platform::default_rustls_crypto_provider().install_default();
      let mut roots = rustls::RootCertStore::empty();
      roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
      #[cfg(not(any(target_os = "android", target_os = "ios")))]
      {
        for cert in rustls_native_certs::load_native_certs().certs {
          let _ = roots.add(cert);
        }
      }
      let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        crate::platform::default_rustls_crypto_provider(),
      ))
      .with_safe_default_protocol_versions()
      .expect("valid TLS versions")
      .with_root_certificates(roots)
      .with_no_client_auth();
      cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
      Arc::new(cfg)
    });
    let server_name = rustls::pki_types::ServerName::try_from(host.to_string())
      .map_err(|err| err.to_string())?;
    tokio_rustls::TlsConnector::from(Arc::clone(config))
      .connect(server_name, stream).await.map_err(|err| err.to_string())
  };
  let stream = tokio::time::timeout(CONNECT_TIMEOUT, handshake)
    .await
    .map_err(|_| "HTTPS 代理握手超时".to_string())??;
  Ok(Box::new(stream))
}

async fn connect_via_pre_proxy(
  pre_proxy: &url::Url,
  target_host: &str,
  target_port: u16,
) -> Result<Box<dyn ProxyStream>, String> {
  let pre_label = format!(
    "{}:{}",
    pre_proxy.host_str().unwrap_or("unknown"),
    pre_proxy.port_or_known_default().unwrap_or(0)
  );
  let mut stream = connect_direct_proxy_stream(pre_proxy)
    .await
    .map_err(|e| format!("连接系统代理({pre_label})失败: {e}"))?;

  if is_socks5_scheme(pre_proxy.scheme()) {
    tokio::time::timeout(
      CONNECT_TIMEOUT,
      socks5_handshake_connect(&mut stream, pre_proxy, target_host, target_port),
    )
    .await
    .map_err(|_| format!("系统 SOCKS5 代理({pre_label})转发握手超时"))?
    .map_err(|e| format!("系统 SOCKS5 代理({pre_label})转发失败: {e}"))?;
    return Ok(stream);
  }

  let authority = format_connect_target(target_host.trim_matches(['[', ']']), target_port);
  let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
  if let Some(auth) = build_basic_auth_header(pre_proxy) {
    req.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
  }
  req.push_str("\r\n");
  stream
    .write_all(req.as_bytes())
    .await
    .map_err(|e| format!("发送系统代理({pre_label}) CONNECT 失败: {e}"))?;
  let (resp_buf, resp_end) = tokio::time::timeout(CONNECT_TIMEOUT, read_http_head(&mut stream))
    .await
    .map_err(|_| format!("读取系统代理({pre_label}) CONNECT 响应超时"))?
    .map_err(|e| format!("读取系统代理({pre_label})响应失败: {e}"))?;
  let status_line = std::str::from_utf8(&resp_buf[..resp_end])
    .unwrap_or_default()
    .lines()
    .next()
    .unwrap_or_default();
  let code = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|s| s.parse::<u16>().ok())
    .unwrap_or(0);
  if !(200..300).contains(&code) {
    if code == 407 {
      return Err(format!("系统代理({pre_label})需要认证 (407)"));
    }
    return Err(format!("系统代理({pre_label})拒绝转发至 SOCKS5: {status_line}"));
  }
  Ok(stream)
}

async fn connect_upstream(
  upstream: &url::Url,
  skip_system_proxy: bool,
) -> Result<Box<dyn ProxyStream>, String> {
  if !skip_system_proxy {
    if let Some(sys_proxy) = detect_system_proxy_for_socks5(upstream) {
      let socks_host = upstream
        .host_str()
        .ok_or_else(|| "SOCKS5 代理缺少主机".to_string())?;
      let socks_port = upstream
        .port_or_known_default()
        .ok_or_else(|| "SOCKS5 代理缺少端口".to_string())?;
      return connect_via_pre_proxy(&sys_proxy, socks_host, socks_port).await;
    }
  }
  connect_direct_proxy_stream(upstream).await
}

async fn socks5_handshake_connect<S: AsyncRead + AsyncWrite + Unpin>(
  stream: &mut S,
  upstream: &url::Url,
  target_host: &str,
  target_port: u16,
) -> Result<(), String> {
  let has_auth = !upstream.username().is_empty() || upstream.password().is_some();
  if has_auth {
    stream
      .write_all(&[0x05, 0x02, 0x00, 0x02])
      .await
      .map_err(|e| format!("SOCKS5 握手发送失败: {e}"))?;
  } else {
    stream
      .write_all(&[0x05, 0x01, 0x00])
      .await
      .map_err(|e| format!("SOCKS5 握手发送失败: {e}"))?;
  }

  let mut method_resp = [0u8; 2];
  stream
    .read_exact(&mut method_resp)
    .await
    .map_err(|e| format!("SOCKS5 握手响应读取失败: {e}"))?;
  if method_resp[0] != 0x05 {
    return Err("SOCKS5 协议版本不匹配".to_string());
  }

  match method_resp[1] {
    0x00 => {}
    0x02 => {
      if !has_auth {
        return Err("SOCKS5 代理需要认证，请提供用户名和密码".to_string());
      }
      let user = decode_url_component(upstream.username());
      let pass = upstream.password().map(decode_url_component).unwrap_or_default();
      let ubytes = user.as_bytes();
      let pbytes = pass.as_bytes();
      if ubytes.len() > 255 || pbytes.len() > 255 {
        return Err("SOCKS5 用户名或密码过长".to_string());
      }
      let mut auth_req = Vec::with_capacity(3 + ubytes.len() + pbytes.len());
      auth_req.push(0x01);
      auth_req.push(ubytes.len() as u8);
      auth_req.extend_from_slice(ubytes);
      auth_req.push(pbytes.len() as u8);
      auth_req.extend_from_slice(pbytes);
      stream
        .write_all(&auth_req)
        .await
        .map_err(|e| format!("SOCKS5 认证发送失败: {e}"))?;
      let mut auth_resp = [0u8; 2];
      stream
        .read_exact(&mut auth_resp)
        .await
        .map_err(|e| format!("SOCKS5 认证响应读取失败: {e}"))?;
      if auth_resp[1] != 0x00 {
        return Err("SOCKS5 用户名或密码错误".to_string());
      }
    }
    0xFF => return Err("SOCKS5 服务端拒绝了所有认证方式".to_string()),
    other => return Err(format!("不支持的 SOCKS5 认证方式: {other}")),
  }

  let mut req = Vec::with_capacity(32 + target_host.len());
  req.extend_from_slice(&[0x05, 0x01, 0x00]);
  let clean_host = target_host.trim_matches(['[', ']']);
  if let Ok(ip) = clean_host.parse::<IpAddr>() {
    match ip {
      IpAddr::V4(v4) => {
        req.push(0x01);
        req.extend_from_slice(&v4.octets());
      }
      IpAddr::V6(v6) => {
        req.push(0x04);
        req.extend_from_slice(&v6.octets());
      }
    }
  } else {
    let hbytes = clean_host.as_bytes();
    if hbytes.is_empty() || hbytes.len() > 255 {
      return Err("目标域名长度无效".to_string());
    }
    req.push(0x03);
    req.push(hbytes.len() as u8);
    req.extend_from_slice(hbytes);
  }
  req.extend_from_slice(&target_port.to_be_bytes());

  stream
    .write_all(&req)
    .await
    .map_err(|e| format!("SOCKS5 CONNECT 发送失败: {e}"))?;

  let mut reply_head = [0u8; 4];
  stream
    .read_exact(&mut reply_head)
    .await
    .map_err(|e| format!("SOCKS5 CONNECT 响应读取失败: {e}"))?;
  if reply_head[0] != 0x05 || reply_head[1] != 0x00 {
    return Err(format!("SOCKS5 CONNECT 失败，状态码: {}", reply_head[1]));
  }
  match reply_head[3] {
    0x01 => {
      let mut skip = [0u8; 6];
      stream.read_exact(&mut skip).await.map_err(|e| e.to_string())?;
    }
    0x03 => {
      let mut len_buf = [0u8; 1];
      stream.read_exact(&mut len_buf).await.map_err(|e| e.to_string())?;
      let mut skip = vec![0u8; len_buf[0] as usize + 2];
      stream.read_exact(&mut skip).await.map_err(|e| e.to_string())?;
    }
    0x04 => {
      let mut skip = [0u8; 18];
      stream.read_exact(&mut skip).await.map_err(|e| e.to_string())?;
    }
    _ => return Err("SOCKS5 返回未知地址类型".to_string()),
  }
  Ok(())
}

fn expand_per_connection_rand_placeholder(upstream: &url::Url) -> Cow<'_, url::Url> {
  if !crate::platform::proxy_url_has_rand_template(upstream.as_str()) {
    return Cow::Borrowed(upstream);
  }
  let rand_hex: String = uuid::Uuid::new_v4().simple().to_string().chars().take(8).collect();
  let expanded = upstream
    .as_str()
    .replace("%7B", "{")
    .replace("%7b", "{")
    .replace("%7D", "}")
    .replace("%7d", "}")
    .replace("{rand}", &rand_hex)
    .replace("{RAND}", &rand_hex);
  match url::Url::parse(&expanded) {
    Ok(parsed) => Cow::Owned(parsed),
    Err(_) => Cow::Borrowed(upstream),
  }
}

async fn connect_upstream_for_request(
  upstream: &url::Url,
  head_str: &str,
  method: &str,
  target: &str,
  version: &str,
  skip_system_proxy: bool,
) -> Result<(Box<dyn ProxyStream>, bool, Vec<u8>), String> {
  let effective_upstream = expand_per_connection_rand_placeholder(upstream);
  let upstream = effective_upstream.as_ref();
  if method.eq_ignore_ascii_case("CONNECT") {
    let (target_host, target_port) = split_host_port(target, 443)?;
    let mut remote = connect_upstream(upstream, skip_system_proxy).await?;
    if matches!(upstream.scheme(), "http" | "https") {
      let authority = match target_host.parse::<std::net::Ipv6Addr>() {
        Ok(ip) => format!("[{ip}]:{target_port}"),
        Err(_) => format!("{target_host}:{target_port}"),
      };
      let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
      if let Some(auth) = build_basic_auth_header(upstream) {
        req.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
      }
      req.push_str("\r\n");
      remote
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("发送上游 CONNECT 失败: {e}"))?;
      let (resp_buf, resp_end) = tokio::time::timeout(CONNECT_TIMEOUT, read_http_head(&mut remote))
        .await
        .map_err(|_| "读取上游代理 CONNECT 响应超时".to_string())??;
      let status_line = std::str::from_utf8(&resp_buf[..resp_end])
        .unwrap_or_default()
        .lines()
        .next()
        .unwrap_or_default();
      let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
      if !(200..300).contains(&code) {
        return Err(format!("上游 HTTP 代理拒绝 CONNECT: {status_line}"));
      }
      return Ok((remote, true, resp_buf[resp_end..].to_vec()));
    } else {
      tokio::time::timeout(
        CONNECT_TIMEOUT,
        socks5_handshake_connect(&mut remote, upstream, &target_host, target_port),
      )
      .await
      .map_err(|_| "SOCKS5 代理握手超时".to_string())??;
      return Ok((remote, true, Vec::new()));
    }
  }

  let parsed_target = url::Url::parse(target).map_err(|_| "不支持的明文代理请求目标".to_string())?;
  let target_host = parsed_target
    .host_str()
    .ok_or_else(|| "明文请求缺少目标主机".to_string())?
    .to_string();
  let target_port = parsed_target.port_or_known_default().unwrap_or(80);
  let mut remote = connect_upstream(upstream, skip_system_proxy).await?;
  let mut lines = head_str.split("\r\n");
  let _ = lines.next();

  if matches!(upstream.scheme(), "http" | "https") {
    let mut rebuilt = format!("{method} {target} {version}\r\n");
    for line in lines {
      if line.is_empty() {
        break;
      }
      if line.to_ascii_lowercase().starts_with("proxy-authorization:") {
        continue;
      }
      rebuilt.push_str(line);
      rebuilt.push_str("\r\n");
    }
    if let Some(auth) = build_basic_auth_header(upstream) {
      rebuilt.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
    }
    rebuilt.push_str("\r\n");
    remote.write_all(rebuilt.as_bytes()).await.map_err(|e| e.to_string())?;
  } else {
    tokio::time::timeout(
      CONNECT_TIMEOUT,
      socks5_handshake_connect(&mut remote, upstream, &target_host, target_port),
    )
    .await
    .map_err(|_| "SOCKS5 代理握手超时".to_string())??;
    let path_and_query = match parsed_target.query() {
      Some(q) => format!("{}?{q}", parsed_target.path()),
      None => parsed_target.path().to_string(),
    };
    let mut rebuilt = format!("{method} {path_and_query} {version}\r\n");
    for line in lines {
      if line.is_empty() {
        break;
      }
      if line.to_ascii_lowercase().starts_with("proxy-connection:") {
        continue;
      }
      rebuilt.push_str(line);
      rebuilt.push_str("\r\n");
    }
    rebuilt.push_str("\r\n");
    remote.write_all(rebuilt.as_bytes()).await.map_err(|e| e.to_string())?;
  }

  Ok((remote, false, Vec::new()))
}

async fn finish_tunnel(
  mut client: TcpStream,
  mut remote: Box<dyn ProxyStream>,
  send_200: bool,
  extra_downstream: Vec<u8>,
  extra_upstream: &[u8],
) -> Result<(), String> {
  if send_200 {
    client
      .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
      .await
      .map_err(|e| format!("响应本地 CONNECT 失败: {e}"))?;
  }
  if !extra_upstream.is_empty() {
    remote.write_all(extra_upstream).await.map_err(|e| e.to_string())?;
  }
  if !extra_downstream.is_empty() {
    client.write_all(&extra_downstream).await.map_err(|e| e.to_string())?;
  }
  let _ = tokio::io::copy_bidirectional(&mut client, &mut remote).await;
  Ok(())
}

async fn handle_client(
  mut client: TcpStream,
  upstream: url::Url,
  public_only: bool,
  skip_system_proxy: bool,
) -> Result<(), String> {
  let _ = client.set_nodelay(true);
  let (buf, head_end) = tokio::time::timeout(CONNECT_TIMEOUT, read_http_head(&mut client))
    .await
    .map_err(|_| "读取代理请求超时".to_string())??;
  let head_str = std::str::from_utf8(&buf[..head_end]).map_err(|_| "HTTP 请求头非 UTF-8".to_string())?;
  let request_line = head_str.split("\r\n").next().ok_or_else(|| "缺少 HTTP 请求行".to_string())?;
  let mut parts = request_line.split_whitespace();
  let method = parts.next().ok_or_else(|| "缺少 HTTP 方法".to_string())?;
  let target = parts.next().ok_or_else(|| "缺少请求目标".to_string())?;
  let version = parts.next().unwrap_or("HTTP/1.1");
  let extra_bytes = &buf[head_end..];

  if public_only {
    return handle_public_media_request(client, &upstream, head_str, method, target, extra_bytes).await;
  }

  match connect_upstream_for_request(
    &upstream,
    head_str,
    method,
    target,
    version,
    skip_system_proxy,
  )
  .await
  {
    Ok((remote, send_200, extra_downstream)) => {
      finish_tunnel(client, remote, send_200, extra_downstream, extra_bytes).await
    }
    Err(err) => {
      if method.eq_ignore_ascii_case("CONNECT") {
        let _ = client.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
      }
      Err(err)
    }
  }
}

async fn handle_public_media_request(
  mut client: TcpStream,
  upstream: &url::Url,
  head: &str,
  method: &str,
  target: &str,
  buffered: &[u8],
) -> Result<(), String> {
  let plain_url = match method {
    "CONNECT" => None,
    "GET" if buffered.is_empty() => Some(
      url::Url::parse(target)
        .ok()
        .filter(|url| url.scheme() == "http" && url.username().is_empty() && url.password().is_none())
        .ok_or_else(|| "无效的媒体代理请求".to_string())?,
    ),
    _ => return Err("不支持的媒体代理请求".to_string()),
  };
  let (host, port) = if let Some(url) = &plain_url {
    let host = url.host_str().ok_or_else(|| "媒体地址缺少主机".to_string())?;
    (host.trim_matches(['[', ']']).to_string(), url.port().unwrap_or(80))
  } else {
    split_host_port(target, 443)?
  };
  let addresses_res = tokio::time::timeout(
    CONNECT_TIMEOUT,
    crate::protocol_client::resolve_public_media_addrs(&host, port, Some(upstream)),
  )
  .await;
  let Ok(Ok(addresses)) = addresses_res else {
    let _ = client.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
    return Err("媒体代理无法解析公网地址".to_string());
  };

  let mut tunnel_conn: Option<(Box<dyn ProxyStream>, Vec<u8>)> = None;
  let mut target_ip_authority: Option<String> = None;
  let mut direct_http_auth_header: Option<String> = None;
  if let Ok(Some(found)) = tokio::time::timeout(CONNECT_TIMEOUT, async {
    for address in &addresses {
      if let Ok((remote, _, pending)) = connect_upstream_for_request(
        upstream,
        "",
        "CONNECT",
        &address.to_string(),
        "HTTP/1.1",
        false,
      )
      .await
      {
        return Some((remote, pending, address.to_string()));
      }
    }
    None
  })
  .await
  {
    tunnel_conn = Some((found.0, found.1));
    target_ip_authority = Some(found.2);
  } else if plain_url.is_some() && matches!(upstream.scheme(), "http" | "https") {
    if let Some(first_addr) = addresses.first() {
      let effective_upstream = expand_per_connection_rand_placeholder(upstream);
      if let Ok(Ok(remote)) = tokio::time::timeout(
        CONNECT_TIMEOUT,
        connect_upstream(effective_upstream.as_ref(), false),
      )
      .await
      {
        tunnel_conn = Some((remote, Vec::new()));
        target_ip_authority = Some(first_addr.to_string());
        direct_http_auth_header = Some(
          build_basic_auth_header(effective_upstream.as_ref()).unwrap_or_default(),
        );
      }
    }
  }

  let Some((mut remote, pending)) = tunnel_conn else {
    let _ = client.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
    return Err("媒体代理无法连接到公网地址".to_string());
  };
  if let Some(url) = plain_url {
    let via_http_proxy = direct_http_auth_header.is_some() && target_ip_authority.is_some();
    let mut path_and_query = url.path().to_string();
    if let Some(query) = url.query() {
      path_and_query.push('?');
      path_and_query.push_str(query);
    }
    let req_target = if via_http_proxy {
      format!("http://{}{}", target_ip_authority.as_deref().unwrap_or_default(), path_and_query)
    } else {
      path_and_query
    };
    let mut request = format!("GET {req_target} HTTP/1.1\r\n");
    if let Some(ref auth) = direct_http_auth_header {
      if !auth.is_empty() {
        request.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
      }
    }
    let mut has_host_header = false;
    for line in head.split("\r\n").skip(1).take_while(|line| !line.is_empty()) {
      let Some((name, _)) = line.split_once(':') else { continue };
      let lower = name.to_ascii_lowercase();
      if matches!(
        lower.as_str(),
        "connection" | "proxy-connection" | "proxy-authorization" | "cookie"
          | "content-length" | "transfer-encoding" | "upgrade"
      ) {
        continue;
      }
      if lower == "host" {
        has_host_header = true;
      }
      request.push_str(line);
      request.push_str("\r\n");
    }
    if !has_host_header {
      let host_hdr = match host.parse::<std::net::Ipv6Addr>() {
        Ok(v6) if port == 80 => format!("[{v6}]"),
        Ok(v6) => format!("[{v6}]:{port}"),
        Err(_) if port == 80 => host.clone(),
        Err(_) => format!("{host}:{port}"),
      };
      request.push_str(&format!("Host: {host_hdr}\r\n"));
    }
    request.push_str("Connection: close\r\n\r\n");
    remote.write_all(request.as_bytes()).await.map_err(|err| err.to_string())?;
    client.write_all(&pending).await.map_err(|err| err.to_string())?;
    tokio::time::timeout(Duration::from_secs(30), tokio::io::copy(&mut remote, &mut client))
      .await
      .map_err(|_| "读取媒体响应超时".to_string())?
      .map_err(|err| err.to_string())?;
    Ok(())
  } else {
    finish_tunnel(client, remote, true, pending, buffered).await
  }
}

async fn handle_pool_client(mut client: TcpStream, state: Arc<RwLock<PoolRouteState>>) -> Result<(), String> {
  let _ = client.set_nodelay(true);
  let (buf, head_end) = tokio::time::timeout(CONNECT_TIMEOUT, read_http_head(&mut client))
    .await
    .map_err(|_| "读取代理请求头超时".to_string())??;
  let head_str = std::str::from_utf8(&buf[..head_end]).map_err(|_| "HTTP 请求头非 UTF-8".to_string())?;
  let request_line = head_str.split("\r\n").next().ok_or_else(|| "缺少 HTTP 请求行".to_string())?;
  let mut parts = request_line.split_whitespace();
  let method = parts.next().ok_or_else(|| "缺少 HTTP 方法".to_string())?;
  let target = parts.next().ok_or_else(|| "缺少请求目标".to_string())?;
  let version = parts.next().unwrap_or("HTTP/1.1");
  let extra_bytes = &buf[head_end..];

  let (candidates, proxies_snapshot) = {
    let mut guard = state.write().await;
    (guard.candidate_indices(), guard.proxies.clone())
  };

  if candidates.is_empty() {
    let _ = client
      .write_all(b"HTTP/1.1 502 Bad Gateway\r\nX-Proxy-Pool-Error: all-upstreams-unavailable\r\n\r\n")
      .await;
    return Err("代理池内所有节点均不可用，已拦截直连".to_string());
  }

  let capped_candidates: Vec<usize> = candidates.into_iter().take(4).collect();
  let total_candidates = capped_candidates.len();
  let is_connect = method.eq_ignore_ascii_case("CONNECT");
  let mut client_200_sent = false;
  let mut buffered_client_flight: Option<Vec<u8>> = if !extra_bytes.is_empty() {
    Some(extra_bytes.to_vec())
  } else {
    None
  };

  for (pos, idx) in capped_candidates.into_iter().enumerate() {
    let Some(upstream) = proxies_snapshot.get(idx) else {
      continue;
    };
    let has_more = pos + 1 < total_candidates;
    let connect_timeout = if has_more {
      POOL_FAILOVER_CONNECT_TIMEOUT
    } else {
      CONNECT_TIMEOUT
    };
    let first_byte_timeout = if has_more {
      POOL_FIRST_BYTE_TIMEOUT
    } else {
      CONNECT_TIMEOUT
    };

    let res = tokio::time::timeout(
      connect_timeout,
      connect_upstream_for_request(upstream, head_str, method, target, version),
    )
    .await;
    let Ok(Ok((mut remote, send_200, extra_downstream))) = res else {
      let mut guard = state.write().await;
      guard.mark_failure(idx);
      continue;
    };

    if is_connect {
      if send_200 && !client_200_sent {
        if let Err(err) = client
          .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
          .await
        {
          return Err(format!("响应本地 CONNECT 失败: {err}"));
        }
        client_200_sent = true;
      }

      // Buffer the client's first flight (e.g. TLS ClientHello) so that if a local
      // sing-box/mixed proxy optimistically returned 200 Connection Established before
      // dialing a dead/blackholed remote node, we detect the hang/EOF on the first
      // server byte and transparently replay ClientHello onto the next healthy node.
      if buffered_client_flight.is_none() {
        let mut first_buf = vec![0u8; 4096];
        match tokio::time::timeout(POOL_CLIENT_FIRST_FLIGHT_WAIT, client.read(&mut first_buf)).await
        {
          Ok(Ok(n)) if n > 0 => {
            first_buf.truncate(n);
            buffered_client_flight = Some(first_buf);
          }
          Ok(Ok(_)) | Ok(Err(_)) => {
            return Ok(());
          }
          Err(_) => {
            // Rare server-speaks-first protocol: fall back to direct bidirectional tunnel.
            {
              let mut guard = state.write().await;
              guard.mark_success(idx);
            }
            return finish_tunnel(client, remote, false, extra_downstream, &[]).await;
          }
        }
      }

      if let Some(ref first_flight) = buffered_client_flight {
        if tokio::time::timeout(connect_timeout, remote.write_all(first_flight))
          .await
          .ok()
          .and_then(|r| r.ok())
          .is_none()
        {
          let mut guard = state.write().await;
          guard.mark_failure(idx);
          continue;
        }
      }

      let first_down = if !extra_downstream.is_empty() {
        Ok(extra_downstream)
      } else {
        let mut down_buf = vec![0u8; 4096];
        match tokio::time::timeout(first_byte_timeout, remote.read(&mut down_buf)).await {
          Ok(Ok(n)) if n > 0 => {
            down_buf.truncate(n);
            Ok(down_buf)
          }
          _ => Err(()),
        }
      };

      match first_down {
        Ok(initial_downstream) => {
          {
            let mut guard = state.write().await;
            guard.mark_success(idx);
          }
          return finish_tunnel(client, remote, false, initial_downstream, &[]).await;
        }
        Err(()) => {
          let mut guard = state.write().await;
          guard.mark_failure(idx);
          continue;
        }
      }
    } else {
      if !extra_bytes.is_empty()
        && tokio::time::timeout(connect_timeout, remote.write_all(extra_bytes))
          .await
          .ok()
          .and_then(|r| r.ok())
          .is_none()
      {
        let mut guard = state.write().await;
        guard.mark_failure(idx);
        continue;
      }

      let first_down = if !extra_downstream.is_empty() {
        Ok(extra_downstream)
      } else {
        let mut down_buf = vec![0u8; 4096];
        match tokio::time::timeout(first_byte_timeout, remote.read(&mut down_buf)).await {
          Ok(Ok(n)) if n > 0 => {
            down_buf.truncate(n);
            Ok(down_buf)
          }
          _ => Err(()),
        }
      };

      match first_down {
        Ok(initial_downstream) => {
          {
            let mut guard = state.write().await;
            guard.mark_success(idx);
          }
          return finish_tunnel(client, remote, false, initial_downstream, &[]).await;
        }
        Err(()) => {
          let mut guard = state.write().await;
          guard.mark_failure(idx);
          continue;
        }
      }
    }
  }

  if !client_200_sent {
    let _ = client
      .write_all(b"HTTP/1.1 502 Bad Gateway\r\nX-Proxy-Pool-Error: failover-exhausted\r\n\r\n")
      .await;
  }
  Err("代理池节点连接全部失败，已阻止直连".to_string())
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::net::SocketAddr;

  async fn spawn_mock_socks5(require_auth: Option<(&'static str, &'static str)>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
      let (mut sock, _) = listener.accept().await.unwrap();
      let mut head = [0u8; 2];
      sock.read_exact(&mut head).await.unwrap();
      let mut methods = vec![0u8; head[1] as usize];
      sock.read_exact(&mut methods).await.unwrap();
      if let Some((expected_user, expected_pass)) = require_auth {
        assert!(methods.contains(&0x02));
        sock.write_all(&[0x05, 0x02]).await.unwrap();
        let mut ver_ulen = [0u8; 2];
        sock.read_exact(&mut ver_ulen).await.unwrap();
        let mut u = vec![0u8; ver_ulen[1] as usize];
        sock.read_exact(&mut u).await.unwrap();
        let mut plen = [0u8; 1];
        sock.read_exact(&mut plen).await.unwrap();
        let mut p = vec![0u8; plen[0] as usize];
        sock.read_exact(&mut p).await.unwrap();
        let ok = u == expected_user.as_bytes() && p == expected_pass.as_bytes();
        sock.write_all(&[0x01, if ok { 0x00 } else { 0x01 }]).await.unwrap();
        if !ok {
          return;
        }
      } else {
        sock.write_all(&[0x05, 0x00]).await.unwrap();
      }
      let mut req_head = [0u8; 4];
      sock.read_exact(&mut req_head).await.unwrap();
      match req_head[3] {
        0x01 => {
          let mut skip = [0u8; 6];
          sock.read_exact(&mut skip).await.unwrap();
        }
        0x03 => {
          let mut len = [0u8; 1];
          sock.read_exact(&mut len).await.unwrap();
          let mut skip = vec![0u8; len[0] as usize + 2];
          sock.read_exact(&mut skip).await.unwrap();
        }
        _ => panic!("unexpected atyp"),
      }
      sock.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0]).await.unwrap();
      let mut payload = [0u8; 4];
      sock.read_exact(&mut payload).await.unwrap();
      assert_eq!(&payload, b"PING");
      sock.write_all(b"PONG").await.unwrap();
    });
    addr
  }

  #[tokio::test]
  async fn socks5_bridge_supports_no_auth_and_user_pass_auth() {
    for (auth, url_prefix) in [
      (None, "socks5://".to_string()),
      (Some(("alice", "s3cr@t")), "socks5://alice:s3cr%40t@".to_string()),
    ] {
      let mock_addr = spawn_mock_socks5(auth).await;
      let upstream = url::Url::parse(&format!("{url_prefix}{mock_addr}")).unwrap();
      let local_proxy = resolve_local_http_proxy(&upstream).unwrap();
      assert_eq!(local_proxy.scheme(), "http");

      let mut stream = TcpStream::connect(format!(
        "127.0.0.1:{}",
        local_proxy.port().unwrap()
      ))
      .await
      .unwrap();
      stream
        .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
        .await
        .unwrap();
      let (resp, end) = read_http_head(&mut stream).await.unwrap();
      assert!(std::str::from_utf8(&resp[..end]).unwrap().contains("200"));

      stream.write_all(b"PING").await.unwrap();
      let mut pong = [0u8; 4];
      stream.read_exact(&mut pong).await.unwrap();
      assert_eq!(&pong, b"PONG");
    }
  }

  #[tokio::test]
  async fn socks5_direct_bridge_uses_distinct_listener_and_connects() {
    let mock_addr = spawn_mock_socks5(None).await;
    let upstream = url::Url::parse(&format!("socks5://{mock_addr}")).unwrap();
    let default_local = resolve_local_http_proxy(&upstream).unwrap();
    let direct_local = resolve_local_http_proxy_direct(&upstream).unwrap();
    assert_ne!(default_local, direct_local);
    assert_eq!(direct_local.scheme(), "http");

    let mut stream = TcpStream::connect(format!(
      "127.0.0.1:{}",
      direct_local.port().unwrap()
    ))
    .await
    .unwrap();
    stream
      .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
      .await
      .unwrap();
    let (resp, end) = read_http_head(&mut stream).await.unwrap();
    assert!(std::str::from_utf8(&resp[..end]).unwrap().contains("200"));

    stream.write_all(b"PING").await.unwrap();
    let mut pong = [0u8; 4];
    stream.read_exact(&mut pong).await.unwrap();
    assert_eq!(&pong, b"PONG");
  }

  #[tokio::test]
  async fn pool_router_does_not_failover_non_dynamic_and_blocks_direct() {
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let live_addr = spawn_mock_socks5(None).await;
    let dead_url = url::Url::parse(&format!("socks5://{dead_addr}")).unwrap();
    let live_url = url::Url::parse(&format!("socks5://{live_addr}")).unwrap();

    let local_pool = resolve_pool_http_proxy(
      "acc-pool-test",
      "pool-1",
      vec![dead_url.clone(), live_url.clone()],
      Some(0),
      false,
    )
    .unwrap();

    let mut blocked_stream = TcpStream::connect(format!("127.0.0.1:{}", local_pool.port().unwrap()))
      .await
      .unwrap();
    blocked_stream
      .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
      .await
      .unwrap();
    let (fail_resp, fail_end) = read_http_head(&mut blocked_stream).await.unwrap();
    assert!(std::str::from_utf8(&fail_resp[..fail_end]).unwrap().contains("502"));

    sync_pool_routes("pool-1", &[live_url, dead_url], false);
    let mut live_st = PoolRouteState::new(
      "acc-no-failover",
      "pool-no-fo",
      vec![
        url::Url::parse("socks5://127.0.0.1:19011").unwrap(),
        url::Url::parse("socks5://127.0.0.1:19012").unwrap(),
      ],
      None,
      false,
    );
    let pinned = live_st.pinned_index;
    assert_eq!(live_st.candidate_indices(), vec![pinned]);
    for _ in 0..5 {
      live_st.mark_failure(pinned);
    }
    assert_eq!(live_st.pinned_index, pinned);
    assert_eq!(live_st.candidate_indices(), vec![pinned]);
  }

  #[tokio::test]
  async fn pool_router_fails_over_when_optimistic_connect_drops_first_byte() {
    // Simulate a local sing-box/mixed proxy that optimistically replies 200 Connection
    // Established immediately, then EOFs/drops the tunnel when the remote node is dead.
    let blackhole_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blackhole_addr = blackhole_listener.local_addr().unwrap();
    let blackhole_hit = Arc::new(AtomicBool::new(false));
    let blackhole_hit_srv = Arc::clone(&blackhole_hit);
    tokio::spawn(async move {
      if let Ok((mut sock, _)) = blackhole_listener.accept().await {
        blackhole_hit_srv.store(true, Ordering::SeqCst);
        let _ = read_http_head(&mut sock).await;
        let _ = sock
          .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
          .await;
        let mut junk = [0u8; 64];
        let _ = sock.read(&mut junk).await;
        // Close immediately without returning a single remote byte (simulating dead outbound)
      }
    });

    let live_addr = spawn_mock_socks5(None).await;
    let blackhole_url = url::Url::parse(&format!("http://{blackhole_addr}")).unwrap();
    let live_url = url::Url::parse(&format!("socks5://{live_addr}")).unwrap();
    assert_eq!(hash_pool_node_index("acc-optimistic-1", 2), 0);

    let local_pool = resolve_pool_http_proxy(
      "acc-optimistic-1",
      "pool-optimistic",
      vec![blackhole_url, live_url],
      None,
      false,
    )
    .unwrap();

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", local_pool.port().unwrap()))
      .await
      .unwrap();
    stream
      .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
      .await
      .unwrap();
    let (resp, end) = read_http_head(&mut stream).await.unwrap();
    assert!(std::str::from_utf8(&resp[..end]).unwrap().contains("200"));
    stream.write_all(b"PING").await.unwrap();
    let mut pong = [0u8; 4];
    stream.read_exact(&mut pong).await.unwrap();
    assert_eq!(&pong, b"PONG");
    assert!(blackhole_hit.load(Ordering::SeqCst));
  }

  #[tokio::test]
  async fn pool_router_respects_preferred_index_pinning_and_dynamic_rotation() {
    let url_a = url::Url::parse("socks5://127.0.0.1:19001").unwrap();
    let url_b = url::Url::parse("socks5://127.0.0.1:19002").unwrap();
    let mut st = PoolRouteState::new("acc-pin", "pool-pin", vec![url_a.clone(), url_b.clone()], Some(1), false);
    assert_eq!(st.pinned_index, 1);
    assert!(st.manual_pinned);
    assert_eq!(st.candidate_indices().first().copied(), Some(1));

    st.update_proxies(Some("acc-pin"), "pool-pin", vec![url_a.clone(), url_b.clone()], Some(Some(0)), false);
    assert_eq!(st.pinned_index, 0);
    assert!(st.manual_pinned);

    let mut dyn_st = PoolRouteState::new("acc-dyn", "pool-dyn", vec![url_a, url_b], None, true);
    let first = dyn_st.candidate_indices().first().copied().unwrap();
    let second = dyn_st.candidate_indices().first().copied().unwrap();
    assert_ne!(first, second);

    let tpl_url = url::Url::parse("socks5://user-session-%7Brand%7D:pass@us.novproxy.io:1000").unwrap();
    let e1 = expand_per_connection_rand_placeholder(&tpl_url).into_owned();
    let e2 = expand_per_connection_rand_placeholder(&tpl_url).into_owned();
    assert!(!e1.as_str().contains("7B") && !e1.as_str().contains("{rand}"));
    assert_ne!(e1.username(), e2.username());
  }

  #[test]
  fn system_proxy_matcher_resolves_http_and_ipv6_connect_target() {
    assert_eq!(format_connect_target("muse.ai", 443), "muse.ai:443");
    assert_eq!(format_connect_target("2001:db8::1", 443), "[2001:db8::1]:443");

    let matcher = hyper_util::client::proxy::matcher::Matcher::builder()
      .https("http://alice:s3cr3t@127.0.0.1:7890".to_string())
      .build();
    let resolved = resolve_system_proxy_with_matcher(&matcher, "gateway.muse.ai", 443)
      .expect("system proxy resolved");
    assert_eq!(resolved.scheme(), "http");
    assert_eq!(resolved.host_str(), Some("127.0.0.1"));
    assert_eq!(resolved.port(), Some(7890));
    assert_eq!(resolved.username(), "alice");
    assert_eq!(resolved.password(), Some("s3cr3t"));
  }
}
