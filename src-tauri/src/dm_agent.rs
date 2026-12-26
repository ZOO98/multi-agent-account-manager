//! Native silent cross-agent direct messaging channel (`dm_action`).
//!
//! Allows any member in single chat (e.g. Muse「源氏」) to privately consult or delegate
//! to any other online member (other Muse accounts, Butler, Local/Cloud DSH, or Local CLI
//! such as Antigravity) without switching to a group chat or making the user relay messages.
//!
//! Loop safety:
//! - Only invoked when `allow_read_followup == true` (top-level user turn).
//! - Peer consultations never trigger nested `dm_action` follow-ups (strict max depth = 1).
//! - Self-targeting is rejected.

use crate::storage::{AccountKey, AccountsStoreFile, AuthState, ExternalAgentKind};
use serde_json::Value;

pub const MAX_DM_ACTIONS_PER_REPLY: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmActionRequest {
  pub to: String,
  pub message: String,
}

fn is_dm_fence_lang(lang: &str) -> bool {
  matches!(
    lang.trim().to_ascii_lowercase().as_str(),
    "dm_action" | "dm-action" | "dmaction" | "agent_dm" | "peer_dm"
  )
}

fn push_dm_from_value(val: &Value, out: &mut Vec<DmActionRequest>) {
  if out.len() >= MAX_DM_ACTIONS_PER_REPLY {
    return;
  }
  match val {
    Value::Array(items) => {
      for item in items {
        push_dm_from_value(item, out);
        if out.len() >= MAX_DM_ACTIONS_PER_REPLY {
          break;
        }
      }
    }
    Value::Object(map) => {
      let to = map
        .get("to")
        .or_else(|| map.get("target"))
        .or_else(|| map.get("alias"))
        .or_else(|| map.get("member"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("");
      let message = map
        .get("message")
        .or_else(|| map.get("prompt"))
        .or_else(|| map.get("content"))
        .or_else(|| map.get("query"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("");
      if !to.is_empty() && !message.is_empty() {
        out.push(DmActionRequest {
          to: to.chars().take(80).collect(),
          message: message.chars().take(4000).collect(),
        });
      }
    }
    _ => {}
  }
}

pub fn parse_dm_actions(text: &str) -> Vec<DmActionRequest> {
  let mut out = Vec::new();
  let mut in_dm_fence = false;
  let mut buf = String::new();

  for line in text.lines() {
    let trimmed = line.trim();
    if !in_dm_fence {
      if let Some(rest) = trimmed.strip_prefix("```") {
        let lang = rest.split_whitespace().next().unwrap_or("");
        if is_dm_fence_lang(lang) {
          in_dm_fence = true;
          buf.clear();
        }
      }
    } else if trimmed.starts_with("```") {
      if let Ok(val) = serde_json::from_str::<Value>(buf.trim()) {
        push_dm_from_value(&val, &mut out);
      }
      in_dm_fence = false;
      buf.clear();
      if out.len() >= MAX_DM_ACTIONS_PER_REPLY {
        break;
      }
    } else {
      buf.push_str(line);
      buf.push('\n');
    }
  }
  out
}

pub fn strip_dm_action_blocks(text: &str) -> String {
  let mut out = String::with_capacity(text.len());
  let mut in_dm_fence = false;
  for line in text.lines() {
    let trimmed = line.trim();
    if !in_dm_fence {
      if let Some(rest) = trimmed.strip_prefix("```") {
        let lang = rest.split_whitespace().next().unwrap_or("");
        if is_dm_fence_lang(lang) {
          in_dm_fence = true;
          continue;
        }
      }
      out.push_str(line);
      out.push('\n');
    } else if trimmed.starts_with("```") {
      in_dm_fence = false;
    }
  }
  out.trim().to_string()
}

pub fn build_dm_roster_prompt(store: &AccountsStoreFile, self_key: &AccountKey) -> Option<String> {
  let mut peers: Vec<String> = Vec::new();

  for acc in &store.accounts {
    if acc.auth_state == AuthState::LoggedOut {
      continue;
    }
    if acc.provider_id == self_key.provider_id && acc.uuid == self_key.uuid {
      continue;
    }
    let name = acc.alias.trim();
    if !name.is_empty() {
      peers.push(format!("- {name} ({})", acc.provider_id.as_str()));
    }
  }

  for ext in &store.external_agents {
    if self_key.provider_id.is_external() && ext.id == self_key.uuid {
      continue;
    }
    let name = ext.name.trim();
    if name.is_empty() {
      continue;
    }
    let ready = match ext.kind {
      ExternalAgentKind::OpenaiApi => !ext.base_url.trim().is_empty(),
      ExternalAgentKind::LocalCli => cfg!(desktop) && !ext.command.trim().is_empty(),
    };
    if !ready {
      continue;
    }
    let tag = match ext.kind {
      ExternalAgentKind::OpenaiApi => "api",
      ExternalAgentKind::LocalCli => "cli",
    };
    peers.push(format!("- {name} ({tag})"));
  }

  if peers.is_empty() {
    return None;
  }
  peers.truncate(24);

  Some(format!(
    "[叠号内部静默直连通道（dm_action）]\n\
    你在单聊中已打通与其他在线成员的后台直连通道，无需用户手动转话或拉群。当前可直连成员：\n\
    {}\n\n\
    当用户要求你联系/询问/派活给上述成员，或你需要私下向他们核对进度、调用本机/服务器能力时，直接输出 1~3 个如下代码块（叠号会在后台静默转达并把对方真实回复带回给你继续汇总）：\n\
    ```dm_action\n\
    {{\"to\": \"成员名称\", \"message\": \"你要私下询问或委托执行的具体内容\"}}\n\
    ```\n\
    规则：普通问答切勿无故调用；发起直连时只需写简短提示语 + `dm_action` 代码块，拿到回传后再汇总最终结论给用户。若需使用本地加密密钥库（`sec:`）中的凭据，优先直接用 `vault_action` 通道，无需绕路让管家打包明文文件。",
    peers.join("\n")
  ))
}

pub fn extract_local_file_links(text: &str) -> Vec<(String, String)> {
  let mut out = Vec::new();
  let mut rest = text;
  while let Some(open_br) = rest.find('[') {
    let after_br = &rest[open_br + 1..];
    let Some(close_br) = after_br.find("](<") else {
      rest = after_br;
      continue;
    };
    let name = after_br[..close_br].trim();
    let after_lt = &after_br[close_br + 3..];
    let Some(close_gt) = after_lt.find(">)") else {
      rest = after_lt;
      continue;
    };
    let raw_path = after_lt[..close_gt].trim();
    if !raw_path.is_empty() && !out.iter().any(|(_, p)| p == raw_path) {
      out.push((name.to_string(), raw_path.to_string()));
    }
    rest = &after_lt[close_gt + 2..];
    if out.len() >= 4 {
      break;
    }
  }
  out
}

pub fn build_dm_followup_prompt(
  orig_user_msg: &str,
  results: &[(String, bool, String)],
) -> String {
  let mut sections = Vec::with_capacity(results.len());
  for (peer_name, ok, reply) in results {
    let status = if *ok { "已回复" } else { "联络失败" };
    sections.push(format!("### 来自「{peer_name}」（{status}）\n{reply}"));
  }
  format!(
    "[叠号内部直连回执 — 请基于以下私下联络结果直接汇总回复用户，不要再输出 dm_action]\n\
    用户原问题：{orig_user_msg}\n\n\
    {}\n\n\
    请结合以上真实回传结果，用清晰、简洁的语言向用户做最终汇报。",
    sections.join("\n\n")
  )
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::providers::ProviderId;
  use crate::storage::{AccountRecord, ExternalAgentRecord};

  #[test]
  fn parse_and_strip_dm_action_blocks() {
    let raw = "好的，我私下问一下他们。\n```dm_action\n{\"to\": \"源老二\", \"message\": \"今天签到进度如何？\"}\n```\n```dm_action\n[{\"target\": \"Antigravity（本机）\", \"prompt\": \"查下磁盘空间\"}, {\"alias\": \"源老三\", \"content\": \"报个进度\"}, {\"to\": \"源老四\", \"message\": \"超上限忽略\"}]\n```\n稍候汇报。";
    let acts = parse_dm_actions(raw);
    assert_eq!(acts.len(), 3);
    assert_eq!(acts[0].to, "源老二");
    assert_eq!(acts[0].message, "今天签到进度如何？");
    assert_eq!(acts[1].to, "Antigravity（本机）");
    assert_eq!(acts[2].to, "源老三");

    let stripped = strip_dm_action_blocks(raw);
    assert!(stripped.contains("好的，我私下问一下他们。"));
    assert!(stripped.contains("稍候汇报。"));
    assert!(!stripped.contains("dm_action"));
    assert!(!stripped.contains("今天签到进度如何"));

    let links = extract_local_file_links(
      "已打包完成：\n[creds.zip](<D:\\tmp\\creds.zip>)\n![preview.png](<D:\\tmp\\preview.png>)",
    );
    assert_eq!(links.len(), 2);
    assert_eq!(links[0], ("creds.zip".to_string(), r"D:\tmp\creds.zip".to_string()));
    assert_eq!(links[1], ("preview.png".to_string(), r"D:\tmp\preview.png".to_string()));
  }

  #[test]
  fn build_dm_roster_excludes_self_and_empty_returns_none() {
    let mut store = AccountsStoreFile::default();
    let self_key = AccountKey {
      provider_id: ProviderId::muse(),
      uuid: "11111111-1111-4111-8111-111111111111".to_string(),
    };
    assert!(build_dm_roster_prompt(&store, &self_key).is_none());

    store.accounts.push(AccountRecord {
      provider_id: ProviderId::muse(),
      uuid: self_key.uuid.clone(),
      alias: "源氏".to_string(),
      created_at_ms: 0,
      auto_alias: false,
      proxy_url: None,
      proxy_via_relay: false,
      proxy_pool_id: None,
      proxy_pool_node_id: None,
      proxy_session_nonce: None,
      timezone: None,
      avatar_url: None,
      quota_text: None,
      quota_percent: None,
      quota_detail: None,
      auth_state: AuthState::Authenticated,
      auth_updated_at_ms: 0,
      cookie_expires_at_ms: None,
      cookie_session_only: false,
      lightweight_chat: false,
      cue_agents: Vec::new(),
      active_cue_agent_uid: None,
    });
    assert!(build_dm_roster_prompt(&store, &self_key).is_none());

    store.accounts.push(AccountRecord {
      provider_id: ProviderId::muse(),
      uuid: "22222222-2222-4222-8222-222222222222".to_string(),
      alias: "源老二".to_string(),
      created_at_ms: 0,
      auto_alias: false,
      proxy_url: None,
      proxy_via_relay: false,
      proxy_pool_id: None,
      proxy_pool_node_id: None,
      proxy_session_nonce: None,
      timezone: None,
      avatar_url: None,
      quota_text: None,
      quota_percent: None,
      quota_detail: None,
      auth_state: AuthState::Authenticated,
      auth_updated_at_ms: 0,
      cookie_expires_at_ms: None,
      cookie_session_only: false,
      lightweight_chat: false,
      cue_agents: Vec::new(),
      active_cue_agent_uid: None,
    });
    store.external_agents.push(ExternalAgentRecord {
      id: "butler".to_string(),
      kind: ExternalAgentKind::OpenaiApi,
      name: "管家".to_string(),
      base_url: "https://example.com/v1".to_string(),
      api_key: String::new(),
      model: "test".to_string(),
      command: String::new(),
      args: vec![],
      workdir: None,
      created_at_ms: 0,
      provider_preset: String::new(),
      supports_vision: false,
      enable_computer_use: false,
      host_device_id: None,
      host_device_name: None,
      avatar_url: None,
      system_prompt: None,
    });

    let roster = build_dm_roster_prompt(&store, &self_key).expect("roster present");
    assert!(roster.contains("源老二 (muse)"));
    assert!(roster.contains("管家 (api)"));
    assert!(!roster.contains("- 源氏 (muse)"));
  }
}
