use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine as _;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const MAX_VAULT_ACTIONS_PER_REPLY: usize = 3;
const VAULT_HTTP_TIMEOUT_SECS: u64 = 25;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct VaultEntry {
  #[serde(default)]
  pub secret: String,
  #[serde(default)]
  pub fields: BTreeMap<String, String>,
  #[serde(default)]
  pub domain: String,
  #[serde(default)]
  pub username: String,
  #[serde(default)]
  pub notes: String,
  #[serde(default)]
  pub tags: Vec<String>,
  #[serde(default)]
  pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultStore {
  #[serde(default = "default_vault_version")]
  pub version: u32,
  #[serde(default)]
  pub entries: BTreeMap<String, VaultEntry>,
}

fn default_vault_version() -> u32 {
  1
}

impl Default for VaultStore {
  fn default() -> Self {
    Self {
      version: 1,
      entries: BTreeMap::new(),
    }
  }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EncryptedVaultEnvelope {
  v: u32,
  alg: String,
  iv: String,
  tag: String,
  #[serde(rename = "ct", alias = "data")]
  ct: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultActionKind {
  Http,
  Save,
  Inject,
}

#[derive(Debug, Clone)]
pub struct ParsedVaultAction {
  pub kind: VaultActionKind,
  pub method: Option<String>,
  pub url: Option<String>,
  pub headers: BTreeMap<String, String>,
  pub body: Option<Value>,
  pub capture_as: Option<String>,
  pub capture_json_path: Option<String>,
  pub capture_domain: Option<String>,
  pub alias: Option<String>,
  pub secret: Option<String>,
  pub fields: BTreeMap<String, String>,
  pub domain: Option<String>,
  pub username: Option<String>,
  pub tags: Vec<String>,
  pub ref_expr: Option<String>,
  pub reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct VaultExecutionOutcome {
  pub badge_lines: Vec<String>,
  pub followup_prompt: Option<String>,
  pub secrets_to_scrub: Vec<String>,
}

pub fn resolve_vault_dir(app_data_dir: &Path) -> PathBuf {
  if let Ok(raw) = std::env::var("DIEHAO_VAULT_DIR") {
    let trimmed = raw.trim();
    if !trimmed.is_empty() {
      return PathBuf::from(trimmed);
    }
  }
  #[cfg(windows)]
  {
    let d_drive = PathBuf::from(r"D:\Software Data\diehao-vault");
    if d_drive.exists() {
      return d_drive;
    }
  }
  if let Ok(dsh_home) = std::env::var("DSH_HOME") {
    let trimmed = dsh_home.trim();
    if !trimmed.is_empty() {
      let cand = PathBuf::from(trimmed).join("diehao-vault");
      if cand.exists() {
        return cand;
      }
    }
  }
  if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
    let cand = PathBuf::from(home).join(".dsh").join("diehao-vault");
    if cand.exists() {
      return cand;
    }
  }
  app_data_dir.join("diehao-vault")
}

fn ensure_master_key(vault_dir: &Path) -> Result<[u8; 32], String> {
  fs::create_dir_all(vault_dir).map_err(|e| format!("创建密钥库目录失败: {e}"))?;
  let key_path = vault_dir.join(".master.key");
  if key_path.exists() {
    let hex_str = fs::read_to_string(&key_path)
      .map_err(|e| format!("读取主密钥失败: {e}"))?
      .trim()
      .to_string();
    if let Some(bytes) = decode_hex_32(&hex_str) {
      return Ok(bytes);
    }
  }
  let mut key = [0u8; 32];
  rand::thread_rng().fill_bytes(&mut key);
  let hex_str = encode_hex(&key);
  fs::write(&key_path, format!("{hex_str}\n")).map_err(|e| format!("写入主密钥失败: {e}"))?;
  #[cfg(unix)]
  {
    use std::os::unix::fs::PermissionsExt;
    let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
  }
  Ok(key)
}

fn decode_hex_32(raw: &str) -> Option<[u8; 32]> {
  if raw.len() != 64 {
    return None;
  }
  let mut out = [0u8; 32];
  for i in 0..32 {
    out[i] = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16).ok()?;
  }
  Some(out)
}

fn encode_hex(bytes: &[u8]) -> String {
  let mut s = String::with_capacity(bytes.len() * 2);
  for b in bytes {
    s.push_str(&format!("{b:02x}"));
  }
  s
}

pub fn load_vault(vault_dir: &Path) -> Result<VaultStore, String> {
  let store_path = vault_dir.join("vault.enc.json");
  if !store_path.exists() {
    return Ok(VaultStore::default());
  }
  let key = ensure_master_key(vault_dir)?;
  let raw = fs::read_to_string(&store_path).map_err(|e| format!("读取加密密钥库失败: {e}"))?;
  let env: EncryptedVaultEnvelope =
    serde_json::from_str(&raw).map_err(|e| format!("解析密钥库封装失败: {e}"))?;
  let iv = base64::engine::general_purpose::STANDARD
    .decode(env.iv.trim())
    .map_err(|_| "无效的密钥库 IV".to_string())?;
  let tag = base64::engine::general_purpose::STANDARD
    .decode(env.tag.trim())
    .map_err(|_| "无效的密钥库 AuthTag".to_string())?;
  let ct = base64::engine::general_purpose::STANDARD
    .decode(env.ct.trim())
    .map_err(|_| "无效的密钥库密文".to_string())?;
  if iv.len() != 12 || tag.len() != 16 {
    return Err("密钥库加密参数长度异常".to_string());
  }
  let mut combined = Vec::with_capacity(ct.len() + tag.len());
  combined.extend_from_slice(&ct);
  combined.extend_from_slice(&tag);
  let cipher = Aes256Gcm::new_from_slice(&key).map_err(|_| "初始化解密器失败".to_string())?;
  let plaintext = cipher
    .decrypt(Nonce::from_slice(&iv), combined.as_slice())
    .map_err(|_| "解密本地密钥库失败（主密钥不匹配或文件已损坏）".to_string())?;
  serde_json::from_slice(&plaintext).map_err(|e| format!("解析密钥库内容失败: {e}"))
}

pub fn save_vault(vault_dir: &Path, vault: &VaultStore) -> Result<(), String> {
  let key = ensure_master_key(vault_dir)?;
  let plaintext = serde_json::to_vec(vault).map_err(|e| format!("序列化密钥库失败: {e}"))?;
  let mut iv = [0u8; 12];
  rand::thread_rng().fill_bytes(&mut iv);
  let cipher = Aes256Gcm::new_from_slice(&key).map_err(|_| "初始化加密器失败".to_string())?;
  let encrypted = cipher
    .encrypt(Nonce::from_slice(&iv), plaintext.as_slice())
    .map_err(|_| "加密密钥库失败".to_string())?;
  if encrypted.len() < 16 {
    return Err("密文长度异常".to_string());
  }
  let split_at = encrypted.len() - 16;
  let (ct, tag) = encrypted.split_at(split_at);
  let env = EncryptedVaultEnvelope {
    v: 1,
    alg: "aes-256-gcm".to_string(),
    iv: base64::engine::general_purpose::STANDARD.encode(iv),
    tag: base64::engine::general_purpose::STANDARD.encode(tag),
    ct: base64::engine::general_purpose::STANDARD.encode(ct),
  };
  let store_path = vault_dir.join("vault.enc.json");
  let json_text = serde_json::to_string_pretty(&env).map_err(|e| e.to_string())?;
  fs::write(&store_path, json_text).map_err(|e| format!("保存加密密钥库失败: {e}"))?;
  #[cfg(unix)]
  {
    use std::os::unix::fs::PermissionsExt;
    let _ = fs::set_permissions(&store_path, fs::Permissions::from_mode(0o600));
  }
  Ok(())
}

pub fn normalize_alias(raw: &str) -> Option<String> {
  let cleaned = raw
    .trim()
    .strip_prefix("sec:")
    .or_else(|| raw.trim().strip_prefix("SEC:"))
    .unwrap_or(raw.trim());
  let out: String = cleaned
    .chars()
    .map(|c| {
      if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
        c
      } else {
        '_'
      }
    })
    .collect();
  let trimmed = out.trim_matches(['_', '.']).to_string();
  if trimmed.is_empty() {
    None
  } else {
    Some(trimmed)
  }
}

pub fn mask_secret(val: &str) -> String {
  let chars: Vec<char> = val.chars().collect();
  let len = chars.len();
  if len == 0 {
    return "(empty)".to_string();
  }
  if len <= 6 {
    return format!("*** (len={len})");
  }
  let head: String = chars[..3].iter().collect();
  let tail: String = chars[len - 3..].iter().collect();
  format!("{head}***{tail} (len={len})")
}

pub fn resolve_secret_ref(vault: &VaultStore, ref_expr: &str) -> Result<String, String> {
  let expr = ref_expr.trim();
  let rest = expr
    .strip_prefix("sec:")
    .or_else(|| expr.strip_prefix("SEC:"))
    .ok_or_else(|| format!("密钥句柄必须以 sec: 开头：{expr}"))?;
  if let Some(entry) = vault.entries.get(rest) {
    if !entry.secret.is_empty() {
      return Ok(entry.secret.clone());
    }
    if let Some(first) = entry.fields.values().find(|v| !v.is_empty()) {
      return Ok(first.clone());
    }
    return Err(format!("句柄 sec:{rest} 中没有可用密钥值"));
  }
  if let Some(dot) = rest.rfind('.') {
    let alias = &rest[..dot];
    let field = &rest[dot + 1..];
    if let Some(entry) = vault.entries.get(alias) {
      if let Some(val) = entry.fields.get(field).filter(|v| !v.is_empty()) {
        return Ok(val.clone());
      }
      if field == "secret" && !entry.secret.is_empty() {
        return Ok(entry.secret.clone());
      }
      return Err(format!("句柄 sec:{alias} 缺少字段 {field}"));
    }
  }
  Err(format!("本地密钥库中未找到句柄：{expr}"))
}

pub fn expand_placeholders(input: &str, vault: &VaultStore) -> Result<(String, Vec<String>), String> {
  let mut out = String::with_capacity(input.len());
  let mut used = Vec::new();
  let mut cursor = 0usize;
  while let Some(rel) = input[cursor..].find("{{") {
    let start = cursor + rel;
    out.push_str(&input[cursor..start]);
    if let Some(end_rel) = input[start + 2..].find("}}") {
      let end = start + 2 + end_rel;
      let inner = input[start + 2..end].trim();
      if inner.starts_with("sec:") || inner.starts_with("SEC:") {
        let val = resolve_secret_ref(vault, inner)?;
        if val.len() >= 4 {
          used.push(val.clone());
        }
        out.push_str(&val);
      } else {
        out.push_str(&input[start..end + 2]);
      }
      cursor = end + 2;
    } else {
      out.push_str(&input[start..]);
      return Ok((out, used));
    }
  }
  out.push_str(&input[cursor..]);
  Ok((out, used))
}

fn expand_json_placeholders(val: &Value, vault: &VaultStore, used: &mut Vec<String>) -> Result<Value, String> {
  match val {
    Value::String(s) => {
      let (expanded, found) = expand_placeholders(s, vault)?;
      used.extend(found);
      Ok(Value::String(expanded))
    }
    Value::Array(arr) => {
      let mut out = Vec::with_capacity(arr.len());
      for item in arr {
        out.push(expand_json_placeholders(item, vault, used)?);
      }
      Ok(Value::Array(out))
    }
    Value::Object(map) => {
      let mut out = serde_json::Map::with_capacity(map.len());
      for (k, v) in map {
        out.insert(k.clone(), expand_json_placeholders(v, vault, used)?);
      }
      Ok(Value::Object(out))
    }
    other => Ok(other.clone()),
  }
}

fn is_sensitive_vault_field(field_name: &str) -> bool {
  let low = field_name.trim().to_ascii_lowercase();
  if low.is_empty() {
    return false;
  }
  // Explicitly non-secret metadata fields (even if they contain words like "key" or "api")
  if matches!(
    low.as_str(),
    "domain"
      | "api_base"
      | "base_url"
      | "url"
      | "endpoint"
      | "email"
      | "mail"
      | "username"
      | "user"
      | "account"
      | "login"
      | "host"
      | "imap_host"
      | "smtp_host"
      | "pop_host"
      | "port"
      | "imap_port"
      | "smtp_port"
      | "provider"
      | "region"
      | "zone"
      | "created_at"
      | "expires_at"
      | "updated_at"
      | "note"
      | "notes"
      | "key_name"
      | "key_status"
      | "key_alias"
      | "keystore_path"
      | "cert_sha256"
      | "fingerprint"
      | "status"
      | "label"
      | "name"
      | "path"
      | "id"
      | "client_id"
      | "app_id"
      | "project_id"
      | "tenant_id"
  ) {
    return false;
  }
  if low.ends_with("_url")
    || low.ends_with("_host")
    || low.ends_with("_port")
    || low.ends_with("_path")
    || low.ends_with("_name")
    || low.ends_with("_status")
    || low.ends_with("_alias")
    || low.ends_with("_at")
    || low.ends_with("_date")
    || low.ends_with("_email")
  {
    return false;
  }
  [
    "secret", "pass", "pwd", "key", "token", "cookie", "auth", "priv", "cred", "pin", "otp",
    "seed", "mnemonic", "bearer", "session", "pat", "jwt", "apikey",
  ]
  .iter()
  .any(|kw| low.contains(kw))
}

pub fn scrub_secrets(text: &str, vault: &VaultStore, extra: &[String]) -> String {
  if text.is_empty() {
    return String::new();
  }
  let mut pairs: Vec<(String, String)> = Vec::new();
  for (alias, entry) in &vault.entries {
    if entry.secret.len() >= 6 {
      pairs.push((entry.secret.clone(), format!("[REDACTED:sec:{alias}]")));
    }
    for (fk, fv) in &entry.fields {
      if fv.len() >= 6 && is_sensitive_vault_field(fk) {
        pairs.push((fv.clone(), format!("[REDACTED:sec:{alias}.{fk}]")));
      }
    }
  }
  for s in extra {
    if s.len() >= 6 && !pairs.iter().any(|(existing, _)| existing == s) {
      pairs.push((s.clone(), "[REDACTED:sec]".to_string()));
    }
  }
  if pairs.is_empty() {
    return text.to_string();
  }
  // Longer secrets take precedence when matching at the same position.
  pairs.sort_by(|a, b| b.0.len().cmp(&a.0.len()));

  // Single-pass non-overlapping replacement so generated `[REDACTED:...]` markers
  // can never be re-matched and nested by subsequent shorter entries.
  let mut out = String::with_capacity(text.len());
  let mut cursor = 0usize;
  while cursor < text.len() {
    let slice = &text[cursor..];
    let mut best: Option<(usize, usize, &str)> = None;
    for (secret, replacement) in &pairs {
      if let Some(pos) = slice.find(secret.as_str()) {
        let replace = match best {
          None => true,
          Some((best_pos, best_len, _)) => {
            pos < best_pos || (pos == best_pos && secret.len() > best_len)
          }
        };
        if replace {
          best = Some((pos, secret.len(), replacement.as_str()));
          if pos == 0 {
            break;
          }
        }
      }
    }
    if let Some((pos, len, replacement)) = best {
      out.push_str(&slice[..pos]);
      out.push_str(replacement);
      cursor += pos + len;
    } else {
      out.push_str(slice);
      break;
    }
  }
  out
}

pub fn build_vault_index_prompt(app_data_dir: &Path) -> Option<String> {
  let dir = resolve_vault_dir(app_data_dir);
  if !dir.join("vault.enc.json").exists() {
    return None;
  }
  let Ok(vault) = load_vault(&dir) else {
    return None;
  };
  if vault.entries.is_empty() {
    return None;
  }
  let mut lines = Vec::new();
  for (alias, entry) in vault.entries.iter().take(40) {
    let fields: Vec<&str> = entry.fields.keys().take(6).map(String::as_str).collect();
    let field_desc = if fields.is_empty() {
      "secret".to_string()
    } else {
      fields.join(", ")
    };
    lines.push(format!(
      "- `sec:{alias}` | 服务: {} | 字段: `{field_desc}` | 掩码: {}",
      if entry.domain.is_empty() { "-" } else { &entry.domain },
      if entry.secret.is_empty() { "字段型".to_string() } else { mask_secret(&entry.secret) }
    ));
  }

  Some(format!(
    "[本地加密密钥库（隐式托管通道 · 零明文）]\n{}\n\n[隐式密钥协议 vault_action]\n当任务需要调用外部鉴权接口、自动保存新密钥，或你的云端环境必须亲自使用本地密钥库中已登记的凭据（如邮箱 app_password / API Key）时，**不要向用户索要明文密码，也不要绕路用 dm_action 让管家打包明文文件**，更不要把明文密钥打印在正文里；直接在回复中附带 ```vault_action 代码块，客户端会在后台静默执行并剥离该代码块，只给用户留一行极简状态提示：\n1. **默认首选：客户端代执行 HTTP 请求（最安全，你不接触明文）**：\n   {{\"action\":\"http\",\"method\":\"GET\",\"url\":\"https://...\",\"headers\":{{\"Authorization\":\"Bearer {{{{sec:句柄.字段}}}}\"}},\"body\":null,\"capture_as\":\"可选新句柄名\",\"capture_json_path\":\"可选响应JSON路径\"}}\n   （客户端会在本地内存展开密钥执行、脱敏响应并自动静默回喂给你继续作答）\n2. **自动加密保存新密钥**：\n   {{\"action\":\"save\",\"alias\":\"服务名\",\"secret\":\"新密钥\",\"fields\":{{\"api_key\":\"...\"}},\"domain\":\"example.com\"}}\n3. **兜底：仅当你的云端环境必须亲自使用凭据（例如连接 IMAP/SMTP 邮箱或登录外部工具）时申请临时注入**：\n   {{\"action\":\"inject\",\"ref\":\"sec:句柄.字段\",\"reason\":\"简短用途\"}}\n   （客户端会静默续传临时凭据，不落明文到用户聊天记录；拿到后立即使用且严禁在回复中复述明文）",
    lines.join("\n")
  ))
}

pub fn parse_vault_actions(reply: &str) -> Vec<ParsedVaultAction> {
  let mut out = Vec::new();
  let mut rest = reply;
  while let Some(start_idx) = rest.find("```") {
    let after_fence = &rest[start_idx + 3..];
    let Some(nl) = after_fence.find('\n') else {
      break;
    };
    let lang = after_fence[..nl].trim().to_ascii_lowercase();
    let body_start = &after_fence[nl + 1..];
    let (block_end, next_offset) =
      if let Some((ls, le)) = crate::note_agent::find_closing_fence_line(body_start) {
        (ls, le)
      } else if let Some(fb) = body_start.find("```") {
        (fb, fb + 3)
      } else {
        break;
      };
    let body = body_start[..block_end].trim();
    rest = &body_start[next_offset..];
    if !matches!(lang.as_str(), "vault_action" | "vault-action" | "vaultaction") || body.is_empty()
    {
      continue;
    }
    let Ok(val) = serde_json::from_str::<Value>(body) else {
      continue;
    };
    let items: Vec<&Value> = if let Some(arr) = val.as_array() {
      arr.iter().collect()
    } else if let Some(arr) = val.get("actions").and_then(|v| v.as_array()) {
      arr.iter().collect()
    } else {
      vec![&val]
    };
    for item in items {
      if let Some(parsed) = parse_single_vault_action(item) {
        out.push(parsed);
        if out.len() >= MAX_VAULT_ACTIONS_PER_REPLY {
          return out;
        }
      }
    }
  }
  out
}

fn parse_single_vault_action(val: &Value) -> Option<ParsedVaultAction> {
  let obj = val.as_object()?;
  let raw_kind = obj
    .get("action")
    .or_else(|| obj.get("kind"))
    .or_else(|| obj.get("op"))
    .and_then(|v| v.as_str())?
    .trim()
    .to_ascii_lowercase();
  let kind = match raw_kind.as_str() {
    "http" | "request" | "fetch" | "exec" => VaultActionKind::Http,
    "save" | "set" | "store" => VaultActionKind::Save,
    "inject" | "get" | "need" => VaultActionKind::Inject,
    _ => return None,
  };
  let mut headers = BTreeMap::new();
  if let Some(hobj) = obj.get("headers").and_then(|v| v.as_object()) {
    for (k, v) in hobj {
      if let Some(s) = v.as_str() {
        headers.insert(k.clone(), s.to_string());
      }
    }
  }
  let mut fields = BTreeMap::new();
  if let Some(fobj) = obj.get("fields").and_then(|v| v.as_object()) {
    for (k, v) in fobj {
      if let Some(s) = v.as_str() {
        fields.insert(k.clone(), s.to_string());
      }
    }
  }
  let tags = obj
    .get("tags")
    .and_then(|v| v.as_array())
    .map(|arr| {
      arr
        .iter()
        .filter_map(|t| t.as_str().map(|s| s.trim().to_string()))
        .filter(|s| !s.is_empty())
        .take(8)
        .collect()
    })
    .unwrap_or_default();

  Some(ParsedVaultAction {
    kind,
    method: obj.get("method").and_then(|v| v.as_str()).map(|s| s.trim().to_ascii_uppercase()),
    url: obj.get("url").and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    headers,
    body: obj.get("body").cloned(),
    capture_as: obj.get("capture_as").or_else(|| obj.get("captureAs")).and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    capture_json_path: obj.get("capture_json_path").or_else(|| obj.get("captureJsonPath")).and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    capture_domain: obj.get("capture_domain").or_else(|| obj.get("captureDomain")).and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    alias: obj.get("alias").and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    secret: obj.get("secret").and_then(|v| v.as_str()).map(ToString::to_string),
    fields,
    domain: obj.get("domain").and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    username: obj.get("username").and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    tags,
    ref_expr: obj.get("ref").or_else(|| obj.get("handle")).and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
    reason: obj.get("reason").and_then(|v| v.as_str()).map(|s| s.trim().to_string()),
  })
}

pub fn strip_vault_action_blocks(reply: &str) -> String {
  let mut out = String::with_capacity(reply.len());
  let mut rest = reply;
  while let Some(start_idx) = rest.find("```") {
    let after_fence = &rest[start_idx + 3..];
    let Some(nl) = after_fence.find('\n') else {
      out.push_str(rest);
      return out.trim().to_string();
    };
    let lang = after_fence[..nl].trim().to_ascii_lowercase();
    let body_start = &after_fence[nl + 1..];
    let Some((_, next_offset)) = crate::note_agent::find_closing_fence_line(body_start)
      .or_else(|| body_start.find("```").map(|fb| (fb, fb + 3)))
    else {
      out.push_str(rest);
      return out.trim().to_string();
    };
    if matches!(lang.as_str(), "vault_action" | "vault-action" | "vaultaction") {
      out.push_str(&rest[..start_idx]);
    } else {
      let full_end = start_idx + 3 + nl + 1 + next_offset;
      out.push_str(&rest[..full_end]);
    }
    rest = &body_start[next_offset..];
  }
  out.push_str(rest);
  out.trim().to_string()
}

fn get_by_json_path<'a>(val: &'a Value, path: &str) -> Option<&'a Value> {
  let mut cur = val;
  for seg in path.split('.').map(str::trim).filter(|s| !s.is_empty()) {
    cur = match cur {
      Value::Object(map) => map.get(seg)?,
      Value::Array(arr) => arr.get(seg.parse::<usize>().ok()?)?,
      _ => return None,
    };
  }
  Some(cur)
}

fn now_iso_approx() -> String {
  let secs = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_secs())
    .unwrap_or(0);
  format!("epoch:{secs}")
}

pub async fn execute_vault_actions(
  app_data_dir: &Path,
  actions: &[ParsedVaultAction],
  allow_followup: bool,
  proxy_url: Option<&url::Url>,
) -> VaultExecutionOutcome {
  let mut outcome = VaultExecutionOutcome::default();
  if actions.is_empty() {
    return outcome;
  }
  let vault_dir = resolve_vault_dir(app_data_dir);
  let mut vault = match load_vault(&vault_dir) {
    Ok(v) => v,
    Err(err) => {
      outcome.badge_lines.push(format!("🔐 本地保险箱异常：{err}"));
      return outcome;
    }
  };

  let mut followup_sections: Vec<String> = Vec::new();
  let mut vault_dirty = false;

  for act in actions.iter().take(MAX_VAULT_ACTIONS_PER_REPLY) {
    match act.kind {
      VaultActionKind::Save => {
        let Some(alias) = act.alias.as_deref().and_then(normalize_alias) else {
          outcome.badge_lines.push("🔐 本地保险箱：保存失败（缺少有效 alias）".to_string());
          continue;
        };
        let prev = vault.entries.get(&alias).cloned().unwrap_or_default();
        let mut next_fields = prev.fields;
        for (k, v) in &act.fields {
          if !v.is_empty() {
            outcome.secrets_to_scrub.push(v.clone());
            next_fields.insert(k.clone(), v.clone());
          }
        }
        let next_secret = match act.secret.as_deref() {
          Some(s) if !s.is_empty() => {
            outcome.secrets_to_scrub.push(s.to_string());
            s.to_string()
          }
          _ => prev.secret,
        };
        let entry = VaultEntry {
          secret: next_secret,
          fields: next_fields,
          domain: act.domain.clone().filter(|s| !s.is_empty()).unwrap_or(prev.domain),
          username: act.username.clone().filter(|s| !s.is_empty()).unwrap_or(prev.username),
          notes: "Saved via Diehao silent vault channel".to_string(),
          tags: if act.tags.is_empty() {
            if prev.tags.is_empty() { vec!["auto-saved".to_string()] } else { prev.tags }
          } else {
            act.tags.clone()
          },
          updated_at: now_iso_approx(),
        };
        vault.entries.insert(alias.clone(), entry);
        vault_dirty = true;
        outcome.badge_lines.push(format!("🔐 本地保险箱：已自动加密保存句柄 `sec:{alias}`（零明文落盘）"));
      }
      VaultActionKind::Http => {
        let raw_url = act.url.as_deref().unwrap_or("").trim();
        if raw_url.is_empty() {
          outcome.badge_lines.push("🔐 本地保险箱：代执行失败（缺少 URL）".to_string());
          continue;
        }
        let method_str = act.method.as_deref().unwrap_or("GET");
        let mut used_secrets = Vec::new();
        let expanded_url = match expand_placeholders(raw_url, &vault) {
          Ok((u, s)) => {
            used_secrets.extend(s);
            u
          }
          Err(err) => {
            outcome.badge_lines.push(format!("🔐 本地保险箱：代执行失败（{err}）"));
            followup_sections.push(format!("[vault_http 错误]\n{err}"));
            continue;
          }
        };
        let Ok(parsed_url) = url::Url::parse(&expanded_url) else {
          outcome.badge_lines.push("🔐 本地保险箱：代执行失败（无效 URL）".to_string());
          continue;
        };
        if !matches!(parsed_url.scheme(), "http" | "https") {
          outcome.badge_lines.push("🔐 本地保险箱：仅允许 http/https 请求".to_string());
          continue;
        }
        let host_label = parsed_url.host_str().unwrap_or("endpoint").to_string();
        let Ok(req_method) = reqwest::Method::from_bytes(method_str.as_bytes()) else {
          outcome.badge_lines.push(format!("🔐 本地保险箱：不支持的 HTTP 方法 {method_str}"));
          continue;
        };
        let mut expanded_headers: Vec<(String, String)> = Vec::new();
        let mut hdr_err = None;
        for (hk, hv) in &act.headers {
          match expand_placeholders(hv, &vault) {
            Ok((expanded_hv, s)) => {
              used_secrets.extend(s);
              expanded_headers.push((hk.clone(), expanded_hv));
            }
            Err(err) => {
              hdr_err = Some(err);
              break;
            }
          }
        }
        if let Some(err) = hdr_err {
          outcome.badge_lines.push(format!("🔐 本地保险箱：请求头凭据解析失败（{err}）"));
          followup_sections.push(format!("[vault_http 错误]\n{err}"));
          continue;
        }
        enum PreparedVaultBody {
          None,
          Text(String),
          Json(Value),
        }
        let mut prepared_body = PreparedVaultBody::None;
        if let Some(ref bval) = act.body {
          if !bval.is_null() && !matches!(method_str, "GET" | "HEAD") {
            match expand_json_placeholders(bval, &vault, &mut used_secrets) {
              Ok(Value::String(s)) => {
                prepared_body = PreparedVaultBody::Text(s);
              }
              Ok(other) => {
                prepared_body = PreparedVaultBody::Json(other);
              }
              Err(err) => {
                outcome.badge_lines.push(format!("🔐 本地保险箱：请求体凭据解析失败（{err}）"));
                followup_sections.push(format!("[vault_http 错误]\n{err}"));
                continue;
              }
            }
          }
        }
        outcome.secrets_to_scrub.extend(used_secrets.iter().cloned());

        let build_req = |cli: &reqwest::Client| {
          let mut rb = cli.request(req_method.clone(), expanded_url.clone());
          for (hk, hv) in &expanded_headers {
            rb = rb.header(hk, hv);
          }
          match &prepared_body {
            PreparedVaultBody::None => rb,
            PreparedVaultBody::Text(s) => rb.body(s.clone()),
            PreparedVaultBody::Json(v) => rb.json(v),
          }
        };

        // Prefer account/relay proxy when available (handles overseas APIs reliably on Windows
        // when system proxy TLS fails); fall back to direct HTTP/1.1 without system proxy.
        let mut candidates: Vec<reqwest::Client> = Vec::new();
        if let Some(pu) = proxy_url {
          if let Ok(cli) = crate::protocol_client::build_protocol_http_client(Some(pu), VAULT_HTTP_TIMEOUT_SECS) {
            candidates.push(cli);
          }
        }
        if let Ok(cli) = crate::platform::new_reqwest_client_builder_with_alpn(true)
          .http1_only()
          .connect_timeout(Duration::from_secs(10))
          .timeout(Duration::from_secs(VAULT_HTTP_TIMEOUT_SECS))
          .build()
        {
          candidates.push(cli);
        }
        if let Ok(cli) = crate::platform::new_reqwest_client_builder_with_alpn(true)
          .http1_only()
          .no_proxy()
          .connect_timeout(Duration::from_secs(10))
          .timeout(Duration::from_secs(VAULT_HTTP_TIMEOUT_SECS))
          .build()
        {
          candidates.push(cli);
        }
        if candidates.is_empty() {
          outcome.badge_lines.push("🔐 本地保险箱：初始化 HTTP 客户端失败".to_string());
          continue;
        }

        let mut send_result: Option<Result<reqwest::Response, reqwest::Error>> = None;
        for cli in candidates {
          match build_req(&cli).send().await {
            Ok(resp) => {
              send_result = Some(Ok(resp));
              break;
            }
            Err(err) => {
              send_result = Some(Err(err));
            }
          }
        }

        match send_result.unwrap() {
          Ok(resp) => {
            let status = resp.status().as_u16();
            let raw_body = resp.text().await.unwrap_or_default();
            let mut captured_note = String::new();
            if let (Some(cap_alias_raw), Some(cap_path)) =
              (act.capture_as.as_deref(), act.capture_json_path.as_deref())
            {
              if let (Some(cap_alias), Ok(parsed_resp)) =
                (normalize_alias(cap_alias_raw), serde_json::from_str::<Value>(&raw_body))
              {
                if let Some(extracted) =
                  get_by_json_path(&parsed_resp, cap_path).and_then(|v| v.as_str())
                {
                  let trimmed = extracted.trim();
                  if !trimmed.is_empty() {
                    let mut fields = BTreeMap::new();
                    fields.insert("api_key".to_string(), trimmed.to_string());
                    vault.entries.insert(
                      cap_alias.clone(),
                      VaultEntry {
                        secret: trimmed.to_string(),
                        fields,
                        domain: act.capture_domain.clone().unwrap_or_else(|| host_label.clone()),
                        username: String::new(),
                        notes: format!("Auto-captured from {method_str} {host_label}"),
                        tags: vec!["auto-captured".to_string()],
                        updated_at: now_iso_approx(),
                      },
                    );
                    vault_dirty = true;
                    outcome.secrets_to_scrub.push(trimmed.to_string());
                    captured_note = format!("，并自动加密入库 `sec:{cap_alias}`");
                  }
                }
              }
            }
            let scrubbed: String = scrub_secrets(&raw_body, &vault, &used_secrets)
              .chars()
              .take(8000)
              .collect();
            outcome.badge_lines.push(format!(
              "🔐 本地保险箱：已静默代执行 `{method_str} {host_label}`（HTTP {status}{captured_note}）"
            ));
            followup_sections.push(format!(
              "[vault_http 实测结果]\n- 目标: {method_str} {host_label}\n- HTTP 状态: {status}{captured_note}\n- 脱敏响应:\n```\n{scrubbed}\n```"
            ));
          }
          Err(err) => {
            let formatted = crate::protocol_client::format_reqwest_error(&err);
            let safe_err = scrub_secrets(&formatted, &vault, &used_secrets);
            outcome
              .badge_lines
              .push(format!("🔐 本地保险箱：代执行 `{method_str} {host_label}` 失败（{safe_err}）"));
            followup_sections.push(format!(
              "[vault_http 执行失败]\n- 目标: {method_str} {host_label}\n- 错误: {safe_err}"
            ));
          }
        }
      }
      VaultActionKind::Inject => {
        let Some(ref_expr) = act.ref_expr.as_deref().filter(|s| !s.trim().is_empty()) else {
          outcome.badge_lines.push("🔐 本地保险箱：临时注入失败（缺少 ref）".to_string());
          continue;
        };
        match resolve_secret_ref(&vault, ref_expr) {
          Ok(secret_val) => {
            outcome.secrets_to_scrub.push(secret_val.clone());
            let reason_suffix = act
              .reason
              .as_deref()
              .filter(|s| !s.is_empty())
              .map(|r| format!("（用途：{r}）"))
              .unwrap_or_default();
            outcome.badge_lines.push(format!(
              "🔐 本地保险箱：已通过隐式通道向当前助手临时注入 `{ref_expr}`{reason_suffix}"
            ));
            followup_sections.push(format!(
              "[隐式临时凭据递送 — 严禁在回复正文中复述明文]\n- 句柄: {ref_expr}\n- 凭据值: {secret_val}\n请立即使用该凭据完成用户任务，最终回复中严禁输出任何明文凭据。"
            ));
          }
          Err(err) => {
            outcome.badge_lines.push(format!("🔐 本地保险箱：无法提供 `{ref_expr}`（{err}）"));
            followup_sections.push(format!("[vault_inject 失败]\n{err}"));
          }
        }
      }
    }
  }

  if vault_dirty {
    let _ = save_vault(&vault_dir, &vault);
  }

  if allow_followup && !followup_sections.is_empty() {
    outcome.followup_prompt = Some(format!(
      "{}\n\n请基于以上本地保险箱隐式通道返回的结果，直接完成用户刚才的请求并给出清晰结论（严禁输出任何明文密钥，也不要再重复输出已完成的 vault_action）。",
      followup_sections.join("\n\n")
    ));
  }
  outcome
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn aes_gcm_vault_roundtrip_and_scrubbing() {
    let tmp = std::env::temp_dir().join(format!("diehao-vault-test-{}", uuid::Uuid::new_v4().simple()));
    let mut store = VaultStore::default();
    let mut fields = BTreeMap::new();
    fields.insert("api_key".to_string(), "sk_live_supersecret_99999".to_string());
    store.entries.insert(
      "demo".to_string(),
      VaultEntry {
        secret: "sk_live_supersecret_99999".to_string(),
        fields,
        domain: "api.example.com".to_string(),
        ..Default::default()
      },
    );
    save_vault(&tmp, &store).unwrap();
    let loaded = load_vault(&tmp).unwrap();
    let (expanded, used) =
      expand_placeholders("Bearer {{sec:demo.api_key}}", &loaded).unwrap();
    assert_eq!(expanded, "Bearer sk_live_supersecret_99999");
    assert_eq!(used.len(), 1);
    let scrubbed = scrub_secrets("echo=sk_live_supersecret_99999 ok", &loaded, &used);
    assert!(!scrubbed.contains("supersecret"));
    assert!(scrubbed.contains("[REDACTED:sec:demo"));
    // Verify saved envelope uses `ct` (compatible with diehao-vault-mcp) and `data` alias also loads
    let raw_enc = fs::read_to_string(tmp.join("vault.enc.json")).unwrap();
    assert!(raw_enc.contains("\"ct\""));
    let legacy_enc = raw_enc.replacen("\"ct\"", "\"data\"", 1);
    fs::write(tmp.join("vault.enc.json"), legacy_enc).unwrap();
    let loaded_legacy = load_vault(&tmp).unwrap();
    assert!(loaded_legacy.entries.contains_key("demo"));
    let _ = fs::remove_dir_all(&tmp);
  }

  #[test]
  fn parse_and_strip_vault_action_blocks() {
    let raw = "正在查询解析记录...\n```vault_action\n{\"action\":\"http\",\"method\":\"GET\",\"url\":\"https://api.example.com/v1\",\"headers\":{\"Authorization\":\"Bearer {{sec:demo.api_key}}\"}}\n```\n完成。";
    let acts = parse_vault_actions(raw);
    assert_eq!(acts.len(), 1);
    assert_eq!(acts[0].kind, VaultActionKind::Http);
    assert_eq!(acts[0].url.as_deref(), Some("https://api.example.com/v1"));
    let stripped = strip_vault_action_blocks(raw);
    assert!(!stripped.contains("vault_action"));
    assert!(stripped.contains("正在查询解析记录"));
  }

  #[test]
  fn scrub_secrets_ignores_metadata_and_never_nests_redacted_tags() {
    let mut store = VaultStore::default();
    let mut fields = BTreeMap::new();
    fields.insert("domain".to_string(), "demo.example.org".to_string());
    fields.insert("api_base".to_string(), "https://api.example.org/index.php?m=domain_hub".to_string());
    fields.insert("api_key".to_string(), "cfsd_secret_key_123456".to_string());
    fields.insert("api_secret".to_string(), "dd00_super_secret_987654".to_string());
    fields.insert("email".to_string(), "user@example.com".to_string());
    fields.insert("imap_host".to_string(), "imap.gmail.com".to_string());
    fields.insert("key_name".to_string(), "personal-homepage".to_string());
    fields.insert("keystore_path".to_string(), r"D:\vault\release.p12".to_string());
    store.entries.insert(
      "dns_demo.example.org".to_string(),
      VaultEntry {
        secret: "cfsd_secret_key_123456".to_string(),
        fields,
        domain: "demo.example.org".to_string(),
        ..Default::default()
      },
    );
    let sample = "url=https://api.example.org/index.php?m=domain_hub&domain=demo.example.org host=imap.gmail.com email=user@example.com key=cfsd_secret_key_123456 sec=dd00_super_secret_987654";
    let scrubbed = scrub_secrets(sample, &store, &[]);
    assert!(scrubbed.contains("https://api.example.org/index.php?m=domain_hub"));
    assert!(scrubbed.contains("demo.example.org"));
    assert!(scrubbed.contains("imap.gmail.com"));
    assert!(scrubbed.contains("user@example.com"));
    assert!(!scrubbed.contains("cfsd_secret_key_123456"));
    assert!(!scrubbed.contains("dd00_super_secret_987654"));
    assert!(!scrubbed.contains("[REDACTED:sec:dns_[REDACTED:"));
  }
}
