//! Cross-platform built-in Diehao Control Tools + HTTP MCP tool loop for OpenAI-compatible API agents
//! (such as the built-in Butler「管家」) on BOTH Desktop AND Mobile (Android/iOS).
//!
//! Zero stdio child processes and zero local TCP ports required:
//! - Diehao control tools execute directly in-process against `SessionManager`.
//! - Enabled HTTP MCP servers (`McpTransportKind::Http`) execute via `reqwest` JSON-RPC 2.0.

use crate::providers::ProviderId;
use crate::session_manager::SessionManager;
use crate::storage::{
  AccountKey, AccountRecord, AuthState, ExternalAgentRecord, GroupChatRecord, GroupReplyStatus,
  GroupWorkflowMode, McpServerConfig, McpTransportKind,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tauri::AppHandle;

const MAX_BUTLER_TOOL_STEPS: u32 = 8;
const HTTP_MCP_TIMEOUT: Duration = Duration::from_secs(25);

/// Decide whether an OpenAI-compatible external agent should receive built-in Diehao control tools.
/// Skips `dsh-*` bridge routes because DSH already runs its own internal tool/MCP runtime.
pub fn should_enable_builtin_butler_tools(agent: &ExternalAgentRecord) -> bool {
  let model_low = agent.model.trim().to_ascii_lowercase();
  if model_low.starts_with("dsh-") {
    return false;
  }
  true
}

pub fn is_builtin_control_tool(name: &str) -> bool {
  matches!(
    name,
    "diehao_list_accounts"
      | "diehao_list_proxies"
      | "diehao_test_proxy_pool"
      | "diehao_check_accounts_proxy_health"
      | "diehao_set_account_proxy"
      | "diehao_list_groups"
      | "diehao_get_group_messages"
      | "diehao_stop_group"
      | "diehao_reset_group_thread"
      | "diehao_update_group_workflow"
      | "diehao_list_notes"
      | "diehao_upsert_note"
      | "diehao_send_file"
      | "diehao_studio_list_projects"
      | "diehao_studio_create_workflow"
      | "diehao_studio_run_workflow"
      | "diehao_studio_get_status"
  )
}

pub fn is_readonly_builtin_control_tool(name: &str) -> bool {
  matches!(
    name,
    "diehao_list_accounts"
      | "diehao_list_proxies"
      | "diehao_test_proxy_pool"
      | "diehao_check_accounts_proxy_health"
      | "diehao_list_groups"
      | "diehao_get_group_messages"
      | "diehao_list_notes"
      | "diehao_studio_list_projects"
      | "diehao_studio_get_status"
  )
}

pub fn builtin_control_tool_schemas() -> Vec<Value> {
  #[allow(unused_mut)]
  let mut list = vec![
    tool_schema(
      "diehao_list_accounts",
      "查询叠号中已登录的 AI 账号列表、在线状态、剩余额度（严格脱敏，不含 Cookie 或密码）。",
      json!({
        "type": "object",
        "properties": {
          "provider_id": { "type": "string", "description": "可选，按平台筛选（如 muse、hark、cue、xiaodou、dot）。" },
          "only_online": { "type": "boolean", "description": "可选，为 true 时仅返回在线账号。" }
        }
      }),
    ),
    tool_schema(
      "diehao_list_proxies",
      "查看叠号全部代理池与节点清单（已脱敏）及各账号当前代理绑定状态。",
      json!({
        "type": "object",
        "properties": {
          "provider_id": { "type": "string", "description": "可选，仅筛选指定平台账号（如 muse）。" }
        }
      }),
    ),
    tool_schema(
      "diehao_test_proxy_pool",
      "对指定代理池的全部启用节点执行目标平台连通性与延迟（RTT）实测，按可用优先、延迟从低到高排序返回。",
      json!({
        "type": "object",
        "properties": {
          "pool_id": { "type": "string", "description": "可选，代理池 ID。" },
          "pool_name": { "type": "string", "description": "可选，代理池名称（精确或包含匹配）。" },
          "provider_id": { "type": "string", "description": "目标平台（默认 muse）。" }
        }
      }),
    ),
    tool_schema(
      "diehao_check_accounts_proxy_health",
      "实测指定平台下全部已登录账号当前绑定代理的连通性与延迟，快速定位超时/断连账号。",
      json!({
        "type": "object",
        "properties": {
          "provider_id": { "type": "string", "description": "目标平台（默认 muse）。" }
        }
      }),
    ),
    tool_schema(
      "diehao_set_account_proxy",
      "为指定账号切换代理池/节点、清除代理改直连，或轮换动态代理会话换 IP，立即生效。",
      json!({
        "type": "object",
        "properties": {
          "account_uuid": { "type": "string" },
          "alias": { "type": "string", "description": "账号别名（如 源老六）。" },
          "provider_id": { "type": "string" },
          "proxy_pool_id": { "type": "string" },
          "proxy_pool_name": { "type": "string" },
          "proxy_pool_node_id": { "type": "string" },
          "proxy_pool_node_name": { "type": "string" },
          "clear_proxy": { "type": "boolean" },
          "rotate_session": { "type": "boolean" }
        }
      }),
    ),
    tool_schema(
      "diehao_list_groups",
      "列出叠号中的多 Agent 群聊、协作模式与脱敏成员信息。",
      json!({ "type": "object", "properties": {} }),
    ),
    tool_schema(
      "diehao_get_group_messages",
      "读取指定群聊最近 N 条消息（含发送者、状态 status、阶段标签与报错），用于排查卡住成员。",
      json!({
        "type": "object",
        "properties": {
          "group_id": { "type": "string" },
          "group_name": { "type": "string" },
          "limit": { "type": "number", "description": "返回条数（默认 15，最大 50）。" }
        }
      }),
    ),
    tool_schema(
      "diehao_stop_group",
      "紧急停止指定群聊当前运行/卡死的协作回合。",
      json!({
        "type": "object",
        "properties": {
          "group_id": { "type": "string" },
          "group_name": { "type": "string" }
        }
      }),
    ),
    tool_schema(
      "diehao_reset_group_thread",
      "重置群聊中指定成员的远端会话绑定。",
      json!({
        "type": "object",
        "properties": {
          "group_id": { "type": "string" },
          "group_name": { "type": "string" },
          "member_alias": { "type": "string" },
          "provider_id": { "type": "string" },
          "account_uuid": { "type": "string" }
        }
      }),
    ),
    tool_schema(
      "diehao_update_group_workflow",
      "修改群聊协作模式（parallel / commander / review / a2a_relay）、指定指挥官或调整最大轮数。",
      json!({
        "type": "object",
        "properties": {
          "group_id": { "type": "string" },
          "group_name": { "type": "string" },
          "workflow_mode": { "type": "string" },
          "commander_alias": { "type": "string" },
          "max_relay_hops": { "type": "number" }
        },
        "required": ["workflow_mode"]
      }),
    ),
    tool_schema(
      "diehao_list_notes",
      "搜索或列出叠号全局笔记本中的笔记条目。",
      json!({
        "type": "object",
        "properties": {
          "query": { "type": "string" },
          "limit": { "type": "number" }
        }
      }),
    ),
    tool_schema(
      "diehao_upsert_note",
      "新建或更新叠号全局笔记本中的一条笔记。",
      json!({
        "type": "object",
        "properties": {
          "id": { "type": "string" },
          "title": { "type": "string" },
          "content": { "type": "string" },
          "tags": { "type": "array", "items": { "type": "string" } },
          "pinned": { "type": "boolean" }
        },
        "required": ["title", "content"]
      }),
    ),
  ];
  #[cfg(desktop)]
  {
    list.push(tool_schema(
      "diehao_send_file",
      "将本机文件（文档/图片/日志/压缩包等，单文件≤50MB，最多6个）发送到叠号群聊或指定 AI 账号。发往群聊时静默投递为可下载文件卡片并同步手机；发往指定账号时直接上传附件到该账号会话中。",
      json!({
        "type": "object",
        "properties": {
          "file_paths": { "type": "array", "items": { "type": "string" }, "description": "本机文件绝对路径数组（1~6个）。" },
          "alias": { "type": "string", "description": "可选，目标 AI 账号别名。" },
          "account_uuid": { "type": "string", "description": "可选，目标 AI 账号 UUID。" },
          "provider_id": { "type": "string", "description": "可选，目标账号平台（如 muse）。" },
          "group_id": { "type": "string", "description": "可选，目标群聊 ID。" },
          "group_name": { "type": "string", "description": "可选，目标群聊名称。" },
          "caption": { "type": "string", "description": "可选，附带说明文本。" }
        },
        "required": ["file_paths"]
      }),
    ));
    list.push(tool_schema(
      "diehao_studio_list_projects",
      "列出叠号创意工作台（Studio）的无限画布项目与能力池。",
      json!({ "type": "object", "properties": {} }),
    ));
    list.push(tool_schema(
      "diehao_studio_create_workflow",
      "在叠号创意工作台（无限画布）自动创建多节点工作流并自动排版连线，可选自动运行。",
      json!({
        "type": "object",
        "properties": {
          "name": { "type": "string", "description": "工作流项目名称。" },
          "nodes": { "type": "array", "items": { "type": "object" } },
          "edges": { "type": "array", "items": { "type": "object" } },
          "auto_run": { "type": "boolean" }
        },
        "required": ["nodes"]
      }),
    ));
    list.push(tool_schema(
      "diehao_studio_run_workflow",
      "启动指定的叠号创意工作台画布项目运行。",
      json!({
        "type": "object",
        "properties": {
          "project_id": { "type": "string" },
          "target_node_id": { "type": "string" },
          "scope": { "type": "string" }
        },
        "required": ["project_id"]
      }),
    ));
    list.push(tool_schema(
      "diehao_studio_get_status",
      "查询指定叠号创意工作台画布项目的节点状态与已完成产物路径。",
      json!({
        "type": "object",
        "properties": {
          "project_id": { "type": "string" }
        },
        "required": ["project_id"]
      }),
    ));
  }
  list
}

fn tool_schema(name: &str, description: &str, parameters: Value) -> Value {
  json!({
    "type": "function",
    "function": {
      "name": name,
      "description": description,
      "parameters": parameters,
    }
  })
}

fn redact_proxy_uri(raw: &str) -> String {
  if let Ok(mut parsed) = url::Url::parse(raw.trim()) {
    if !parsed.username().is_empty() || parsed.password().is_some() {
      let _ = parsed.set_username("***");
      let _ = parsed.set_password(None);
    }
    return parsed.to_string();
  }
  raw.chars().take(48).collect()
}

fn resolve_account<'a>(
  accounts: &'a [AccountRecord],
  account_uuid: Option<&str>,
  alias: Option<&str>,
  provider_id: Option<&str>,
) -> Result<&'a AccountRecord, String> {
  if let Some(uid) = account_uuid.map(str::trim).filter(|s| !s.is_empty()) {
    return accounts
      .iter()
      .find(|a| a.uuid == uid)
      .ok_or_else(|| format!("未找到 UUID 为「{uid}」的账号"));
  }
  if let Some(name) = alias.map(str::trim).filter(|s| !s.is_empty()) {
    let lower = name.to_lowercase();
    if let Some(acc) = accounts.iter().find(|a| {
      a.alias.to_lowercase() == lower
        && provider_id
          .map(str::trim)
          .filter(|p| !p.is_empty())
          .map(|p| a.provider_id.as_str().eq_ignore_ascii_case(p))
          .unwrap_or(true)
    }) {
      return Ok(acc);
    }
    return accounts
      .iter()
      .find(|a| a.alias.to_lowercase().contains(&lower))
      .ok_or_else(|| format!("未找到别名匹配「{name}」的账号"));
  }
  Err("请提供 alias 或 account_uuid".to_string())
}

fn resolve_group<'a>(
  groups: &'a [GroupChatRecord],
  args: &Value,
) -> Result<&'a GroupChatRecord, String> {
  let gid_arg = args.get("group_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
  let gname_arg = args.get("group_name").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
  if let Some(gid) = gid_arg {
    groups.iter().find(|g| g.id == gid).ok_or_else(|| format!("未找到群聊 ID「{gid}」"))
  } else if let Some(gname) = gname_arg {
    let lower = gname.to_lowercase();
    groups
      .iter()
      .find(|g| g.name.to_lowercase() == lower)
      .or_else(|| groups.iter().find(|g| g.name.to_lowercase().contains(&lower)))
      .ok_or_else(|| format!("未找到名称匹配「{gname}」的群聊"))
  } else {
    Err("请至少提供 group_id 或 group_name".to_string())
  }
}

fn resolve_group_member(
  snap: &crate::session_manager::ManagerSnapshot,
  group: &GroupChatRecord,
  args: &Value,
) -> Result<AccountKey, String> {
  if let (Some(pid_raw), Some(uid_raw)) = (
    args.get("provider_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()),
    args.get("account_uuid").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()),
  ) {
    let pid = ProviderId::parse(pid_raw).ok_or_else(|| format!("无效平台「{pid_raw}」"))?;
    return Ok(AccountKey { provider_id: pid, uuid: uid_raw.to_string() });
  }
  let alias_arg = args
    .get("member_alias")
    .or_else(|| args.get("alias"))
    .and_then(|v| v.as_str())
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .ok_or_else(|| "请提供 member_alias，或同时提供 provider_id 与 account_uuid".to_string())?;
  let lower = alias_arg.to_lowercase();
  let mut partial: Option<AccountKey> = None;
  for mk in &group.members {
    let name = if mk.provider_id.is_external() {
      snap.external_agents.iter().find(|e| e.id == mk.uuid).map(|e| e.name.as_str()).unwrap_or("")
    } else {
      snap.accounts.iter().find(|a| a.provider_id == mk.provider_id && a.uuid == mk.uuid).map(|a| a.alias.as_str()).unwrap_or("")
    };
    let nl = name.to_lowercase();
    if nl == lower {
      return Ok(mk.clone());
    }
    if partial.is_none() && nl.contains(&lower) {
      partial = Some(mk.clone());
    }
  }
  partial.ok_or_else(|| format!("群聊「{}」中未找到成员「{alias_arg}」", group.name))
}

fn status_str(status: GroupReplyStatus) -> &'static str {
  match status {
    GroupReplyStatus::Queued => "queued",
    GroupReplyStatus::Sending => "sending",
    GroupReplyStatus::Streaming => "streaming",
    GroupReplyStatus::WaitingApproval => "waiting_approval",
    GroupReplyStatus::Done => "done",
    GroupReplyStatus::NeedsAuth => "needs_auth",
    GroupReplyStatus::Error => "error",
  }
}

pub async fn execute_builtin_control_tool(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  tool_name: &str,
  args: &Value,
) -> Result<Value, String> {
  match tool_name {
    "diehao_list_accounts" => {
      let snap = mgr.get_snapshot().await;
      let provider_filter = args.get("provider_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
      let only_online = args.get("only_online").and_then(|v| v.as_bool()).unwrap_or(false);
      let items: Vec<Value> = snap
        .accounts
        .iter()
        .filter(|a| provider_filter.map(|p| a.provider_id.as_str().eq_ignore_ascii_case(p)).unwrap_or(true))
        .filter(|a| !only_online || a.auth_state != AuthState::LoggedOut)
        .map(|a| {
          let auth_state = match a.auth_state {
            AuthState::Authenticated => "logged_in",
            AuthState::LoggedOut => "logged_out",
            AuthState::Unknown => "unknown",
          };
          json!({
            "provider_id": a.provider_id.as_str(),
            "account_uuid": a.uuid,
            "alias": a.alias,
            "auth_state": auth_state,
            "quota_summary": a.quota_text.clone().unwrap_or_default(),
            "quota_percent": a.quota_percent,
          })
        })
        .collect();
      Ok(json!({ "count": items.len(), "accounts": items }))
    }
    "diehao_list_proxies" => {
      let snap = mgr.get_snapshot().await;
      let provider_filter = args.get("provider_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
      let pools: Vec<Value> = snap
        .proxy_pools
        .iter()
        .map(|p| {
          let nodes: Vec<Value> = p
            .subscription_nodes
            .iter()
            .map(|n| json!({ "node_id": n.id, "name": n.name, "protocol": n.protocol, "enabled": n.enabled }))
            .collect();
          json!({
            "pool_id": p.id,
            "name": p.name,
            "dynamic_rotating": p.dynamic_rotating,
            "node_count": nodes.len(),
            "nodes": nodes,
          })
        })
        .collect();
      let bindings: Vec<Value> = snap
        .accounts
        .iter()
        .filter(|a| provider_filter.map(|p| a.provider_id.as_str().eq_ignore_ascii_case(p)).unwrap_or(true))
        .map(|a| {
          let pool_name = a.proxy_pool_id.as_deref().and_then(|pid| snap.proxy_pools.iter().find(|p| p.id == pid).map(|p| p.name.as_str()));
          let node_name = match (a.proxy_pool_id.as_deref(), a.proxy_pool_node_id.as_deref()) {
            (Some(pid), Some(nid)) => snap.proxy_pools.iter().find(|p| p.id == pid).and_then(|p| p.subscription_nodes.iter().find(|n| n.id == nid)).map(|n| n.name.as_str()),
            _ => None,
          };
          json!({
            "provider_id": a.provider_id.as_str(),
            "account_uuid": a.uuid,
            "alias": a.alias,
            "proxy_pool_id": a.proxy_pool_id,
            "proxy_pool_name": pool_name,
            "proxy_pool_node_id": a.proxy_pool_node_id,
            "proxy_pool_node_name": node_name,
          })
        })
        .collect();
      Ok(json!({ "pool_count": pools.len(), "pools": pools, "account_bindings": bindings }))
    }
    "diehao_test_proxy_pool" => {
      let snap = mgr.get_snapshot().await;
      let pool_id_arg = args.get("pool_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
      let pool_name_arg = args.get("pool_name").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
      let pool = if let Some(pid) = pool_id_arg {
        snap.proxy_pools.iter().find(|p| p.id == pid).ok_or_else(|| format!("未找到代理池 ID「{pid}」"))?
      } else if let Some(pname) = pool_name_arg {
        let low = pname.to_lowercase();
        snap.proxy_pools.iter().find(|p| p.name.to_lowercase() == low)
          .or_else(|| snap.proxy_pools.iter().find(|p| p.name.to_lowercase().contains(&low)))
          .ok_or_else(|| format!("未找到代理池「{pname}」"))?
      } else {
        snap.proxy_pools.first().ok_or_else(|| "当前未配置任何代理池".to_string())?
      };
      let target_provider = args.get("provider_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()).unwrap_or("muse");
      let mut results = mgr
        .test_proxy_pool(app, target_provider, &pool.proxies, Some(pool.subscription_nodes.clone()), pool.bypass_tun, None)
        .await?;
      results.sort_by(|a, b| b.ok.cmp(&a.ok).then_with(|| a.latency_ms.cmp(&b.latency_ms)));
      let items: Vec<Value> = results
        .into_iter()
        .map(|r| {
          let label = r.node_id.as_deref()
            .and_then(|nid| pool.subscription_nodes.iter().find(|n| n.id == nid))
            .map(|n| n.name.clone())
            .unwrap_or_else(|| redact_proxy_uri(&r.proxy));
          json!({ "node_id": r.node_id, "label": label, "ok": r.ok, "latency_ms": r.latency_ms, "message": r.message })
        })
        .collect();
      Ok(json!({ "pool_id": pool.id, "pool_name": pool.name, "results": items }))
    }
    "diehao_check_accounts_proxy_health" => {
      let target_provider = args.get("provider_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()).unwrap_or("muse");
      let snap = mgr.get_snapshot().await;
      let res = mgr.check_accounts_proxy_health(target_provider).await?;
      let items: Vec<Value> = res
        .into_iter()
        .map(|h| {
          let alias = snap.accounts.iter().find(|a| a.provider_id == h.provider_id && a.uuid == h.uuid).map(|a| a.alias.clone()).unwrap_or_else(|| h.uuid.clone());
          json!({ "provider_id": h.provider_id.as_str(), "account_uuid": h.uuid, "alias": alias, "ok": h.ok, "latency_ms": h.latency_ms, "route_label": h.route_label, "message": h.message })
        })
        .collect();
      Ok(json!({ "provider_id": target_provider, "count": items.len(), "results": items }))
    }
    "diehao_set_account_proxy" => {
      let snap_before = mgr.get_snapshot().await;
      let acc = resolve_account(
        &snap_before.accounts,
        args.get("account_uuid").and_then(|v| v.as_str()),
        args.get("alias").and_then(|v| v.as_str()),
        args.get("provider_id").and_then(|v| v.as_str()),
      )?
      .clone();
      let rotate = args.get("rotate_session").and_then(|v| v.as_bool()).unwrap_or(false);
      let clear = args.get("clear_proxy").and_then(|v| v.as_bool()).unwrap_or(false);
      let snap_after = if rotate {
        mgr.rotate_account_proxy_session(app, acc.provider_id.as_str(), &acc.uuid).await?
      } else if clear {
        mgr.update_account_settings(app, acc.provider_id.as_str(), &acc.uuid, &acc.alias, Some(""), None, Some(""), Some(""), Some(false)).await?
      } else {
        let pool_id_arg = args.get("proxy_pool_id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
        let pool_name_arg = args.get("proxy_pool_name").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
        let pool = if let Some(pid) = pool_id_arg {
          snap_before.proxy_pools.iter().find(|p| p.id == pid)
        } else if let Some(pname) = pool_name_arg {
          let low = pname.to_lowercase();
          snap_before.proxy_pools.iter().find(|p| p.name.to_lowercase() == low)
            .or_else(|| snap_before.proxy_pools.iter().find(|p| p.name.to_lowercase().contains(&low)))
        } else if let Some(cur) = acc.proxy_pool_id.as_deref() {
          snap_before.proxy_pools.iter().find(|p| p.id == cur)
        } else {
          None
        }
        .ok_or_else(|| "请提供有效的 proxy_pool_id / proxy_pool_name".to_string())?;
        let node_id = if let Some(nid) = args.get("proxy_pool_node_id").and_then(|v| v.as_str()).map(str::trim) {
          nid.to_string()
        } else if let Some(nname) = args.get("proxy_pool_node_name").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()) {
          let low = nname.to_lowercase();
          pool.subscription_nodes.iter().find(|n| n.name.to_lowercase() == low)
            .or_else(|| pool.subscription_nodes.iter().find(|n| n.name.to_lowercase().contains(&low)))
            .map(|n| n.id.clone())
            .ok_or_else(|| format!("代理池「{}」中未找到节点「{nname}」", pool.name))?
        } else {
          String::new()
        };
        mgr.update_account_settings(app, acc.provider_id.as_str(), &acc.uuid, &acc.alias, Some(""), None, Some(&pool.id), Some(&node_id), Some(false)).await?
      };
      let updated = snap_after.accounts.iter().find(|a| a.provider_id == acc.provider_id && a.uuid == acc.uuid);
      Ok(json!({
        "ok": true,
        "alias": acc.alias,
        "proxy_pool_id": updated.and_then(|a| a.proxy_pool_id.clone()),
        "proxy_pool_node_id": updated.and_then(|a| a.proxy_pool_node_id.clone()),
      }))
    }
    "diehao_list_groups" => {
      let snap = mgr.get_snapshot().await;
      let groups: Vec<Value> = snap
        .group_chats
        .iter()
        .map(|g| {
          let members: Vec<Value> = g
            .members
            .iter()
            .map(|mk| {
              let alias = if mk.provider_id.is_external() {
                snap
                  .external_agents
                  .iter()
                  .find(|e| e.id == mk.uuid)
                  .map(|e| e.name.clone())
                  .unwrap_or_else(|| mk.uuid.clone())
              } else {
                snap
                  .accounts
                  .iter()
                  .find(|a| a.provider_id == mk.provider_id && a.uuid == mk.uuid)
                  .map(|a| a.alias.clone())
                  .unwrap_or_else(|| mk.uuid.clone())
              };
              json!({
                "provider_id": mk.provider_id.as_str(),
                "account_uuid": mk.uuid,
                "alias": alias,
              })
            })
            .collect();
          json!({
            "group_id": g.id,
            "name": g.name,
            "workflow_mode": g.workflow_mode,
            "member_count": members.len(),
            "members": members,
          })
        })
        .collect();
      Ok(json!({ "count": groups.len(), "groups": groups }))
    }
    "diehao_get_group_messages" => {
      let snap = mgr.get_snapshot().await;
      let group = resolve_group(&snap.group_chats, args)?;
      let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(15).clamp(1, 50) as usize;
      let start = group.messages.len().saturating_sub(limit);
      let msgs: Vec<Value> = group.messages[start..]
        .iter()
        .map(|m| json!({
          "id": m.id,
          "role": m.role,
          "sender_name": m.sender_name,
          "status": status_str(m.status),
          "stage_label": m.stage_label,
          "error": m.error,
          "content": m.content.chars().take(400).collect::<String>(),
        }))
        .collect();
      Ok(json!({ "group_id": group.id, "group_name": group.name, "messages": msgs }))
    }
    "diehao_stop_group" => {
      let snap = mgr.get_snapshot().await;
      let group = resolve_group(&snap.group_chats, args)?;
      let gid = group.id.clone();
      let gname = group.name.clone();
      mgr.stop_group_relay(app, gid.clone()).await?;
      Ok(json!({ "ok": true, "group_id": gid, "group_name": gname }))
    }
    "diehao_reset_group_thread" => {
      let snap = mgr.get_snapshot().await;
      let group = resolve_group(&snap.group_chats, args)?;
      let gid = group.id.clone();
      let member = resolve_group_member(&snap, group, args)?;
      mgr.reset_group_thread_binding(gid.clone(), member.clone()).await?;
      Ok(json!({ "ok": true, "group_id": gid, "reset_member": format!("{}:{}", member.provider_id.as_str(), member.uuid) }))
    }
    "diehao_update_group_workflow" => {
      let snap = mgr.get_snapshot().await;
      let group = resolve_group(&snap.group_chats, args)?;
      let gid = group.id.clone();
      let raw = args.get("workflow_mode").and_then(|v| v.as_str()).unwrap_or("").trim().to_ascii_lowercase();
      let mode = match raw.as_str() {
        "parallel" => GroupWorkflowMode::Parallel,
        "commander" => GroupWorkflowMode::Commander,
        "review" => GroupWorkflowMode::Review,
        "a2a_relay" | "a2a" => GroupWorkflowMode::A2aRelay,
        _ => return Err("workflow_mode 仅支持 parallel / commander / review / a2a_relay".to_string()),
      };
      let hops = args.get("max_relay_hops").and_then(|v| v.as_u64()).map(|n| n.clamp(1, 15) as u8).unwrap_or(group.max_relay_hops.clamp(1, 15));
      let commander = if args.get("commander_alias").and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty()) {
        let mut fake = serde_json::Map::new();
        fake.insert("member_alias".to_string(), args["commander_alias"].clone());
        Some(resolve_group_member(&snap, group, &Value::Object(fake))?)
      } else {
        group.commander.clone()
      };
      mgr.update_group_workflow(gid.clone(), mode, hops, commander, None, None, None).await?;
      Ok(json!({ "ok": true, "group_id": gid, "workflow_mode": mode, "max_relay_hops": hops }))
    }
    "diehao_list_notes" => {
      let snap = mgr.get_snapshot().await;
      let q = args.get("query").and_then(|v| v.as_str()).map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());
      let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(20).clamp(1, 100) as usize;
      let items: Vec<Value> = snap
        .notes
        .iter()
        .filter(|n| q.as_ref().map(|kw| n.title.to_lowercase().contains(kw) || n.content.to_lowercase().contains(kw)).unwrap_or(true))
        .take(limit)
        .map(|n| json!({ "id": n.id, "title": n.title, "content": n.content, "tags": n.tags, "pinned": n.pinned }))
        .collect();
      Ok(json!({ "count": items.len(), "notes": items }))
    }
    "diehao_upsert_note" => {
      let id = args.get("id").and_then(|v| v.as_str());
      let title = args.get("title").and_then(|v| v.as_str()).unwrap_or("").to_string();
      let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("").to_string();
      let tags = args.get("tags").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(ToString::to_string)).collect()).unwrap_or_default();
      let pinned = args.get("pinned").and_then(|v| v.as_bool()).unwrap_or(false);
      let snap = mgr.upsert_note(app, id, &title, &content, tags, pinned, Some("管家工具")).await?;
      let latest = snap.notes.first().map(|n| json!({ "id": n.id, "title": n.title }));
      Ok(json!({ "ok": true, "note": latest }))
    }
    #[cfg(desktop)]
    "diehao_send_file" => {
      use base64::Engine as _;
      let arr = args
        .get("file_paths")
        .or_else(|| args.get("attachment_paths"))
        .and_then(|v| v.as_array())
        .filter(|a| !a.is_empty())
        .ok_or_else(|| "缺少必填参数 file_paths（至少提供 1 个本机文件绝对路径）".to_string())?;
      if arr.len() > 6 {
        return Err("单次最多发送 6 个文件".to_string());
      }
      let mut attachments = Vec::with_capacity(arr.len());
      for item in arr {
        let raw_path = item
          .as_str()
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .ok_or_else(|| "file_paths 中包含空路径".to_string())?;
        let path = std::path::Path::new(raw_path);
        if !path.is_file() {
          return Err(format!("文件不存在或不是普通文件: {raw_path}"));
        }
        let meta = std::fs::metadata(path).map_err(|e| format!("读取文件元数据失败: {e}"))?;
        if meta.len() > 50 * 1024 * 1024 {
          return Err(format!("文件超过 50MB 上限: {raw_path}"));
        }
        let bytes = std::fs::read(path).map_err(|e| format!("读取文件失败: {e}"))?;
        let name = path
          .file_name()
          .and_then(|s| s.to_str())
          .unwrap_or("attachment")
          .to_string();
        let mime_type = SessionManager::mime_from_cache_filename(&name).to_string();
        let data_base64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
        attachments.push(crate::protocol_client::DirectUploadAttachment {
          name,
          mime_type,
          data_base64,
          size: bytes.len(),
          local_path: Some(raw_path.to_string()),
          extracted_text: None,
        });
      }
      let caption = args.get("caption").and_then(|v| v.as_str()).unwrap_or("").trim();
      let has_group = args.get("group_id").and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty())
        || args.get("group_name").and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty());
      let has_account = args.get("account_uuid").and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty())
        || args.get("alias").and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty())
        || args.get("provider_id").and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty());
      if !has_group && !has_account {
        return Err("请指定目标群聊（group_id/group_name）或目标账号（alias/account_uuid/provider_id）".to_string());
      }
      if has_group {
        let snap = mgr.get_snapshot().await;
        let group = resolve_group(&snap.group_chats, args)?;
        let gid = group.id.clone();
        let gname = group.name.clone();
        let (msg_id, media) = mgr
          .deliver_local_files_to_group(app, &gid, "管家", caption, attachments)
          .await?;
        Ok(json!({
          "ok": true,
          "mode": "group_silent_deliver",
          "group_id": gid,
          "group_name": gname,
          "message_id": msg_id,
          "file_count": media.len(),
        }))
      } else {
        let snap_before = mgr.get_snapshot().await;
        let acc = resolve_account(
          &snap_before.accounts,
          args.get("account_uuid").and_then(|v| v.as_str()),
          args.get("alias").and_then(|v| v.as_str()),
          args.get("provider_id").and_then(|v| v.as_str()),
        )?
        .clone();
        let prompt = if caption.is_empty() {
          "请查收管家发送的本机文件。".to_string()
        } else {
          caption.to_string()
        };
        let file_count = attachments.len();
        mgr
          .send_direct_message(app, acc.provider_id.as_str(), &acc.uuid, &prompt, Some(attachments))
          .await?;
        Ok(json!({
          "ok": true,
          "mode": "direct_upload",
          "account": {
            "provider_id": acc.provider_id.as_str(),
            "account_uuid": acc.uuid,
            "alias": acc.alias,
          },
          "file_count": file_count,
        }))
      }
    }
    #[cfg(not(desktop))]
    "diehao_send_file" => {
      Err("本机文件发送工具（diehao_send_file）仅支持桌面端运行".to_string())
    }
    #[cfg(desktop)]
    "diehao_studio_list_projects"
    | "diehao_studio_create_workflow"
    | "diehao_studio_run_workflow"
    | "diehao_studio_get_status" => {
      crate::extensions::execute_studio_mcp_tool(app, mgr, tool_name, args).await
    }
    #[cfg(not(desktop))]
    "diehao_studio_list_projects"
    | "diehao_studio_create_workflow"
    | "diehao_studio_run_workflow"
    | "diehao_studio_get_status" => {
      Err("创意工作台（Studio）工具仅支持桌面端运行".to_string())
    }
    other => Err(format!("未知内置控制工具: {other}")),
  }
}

// ── Cross-platform HTTP MCP discovery & execution (works on Android & Desktop) ──

#[derive(Clone)]
struct HttpMcpBinding {
  server: McpServerConfig,
  session_id: Option<String>,
  remote_name: String,
}

fn parse_mcp_http_response(raw: &str, expected_id: u64) -> Result<Value, String> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Err("HTTP MCP 响应为空".to_string());
  }
  if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
    return Ok(v);
  }
  let mut candidate = None;
  for line in trimmed.lines() {
    if let Some(data) = line.trim().strip_prefix("data:") {
      let s = data.trim();
      if s.is_empty() || s == "[DONE]" { continue; }
      if let Ok(v) = serde_json::from_str::<Value>(s) {
        if v.get("id").and_then(|x| x.as_u64()) == Some(expected_id) {
          return Ok(v);
        }
        candidate = Some(v);
      }
    }
  }
  candidate.ok_or_else(|| "无法解析 HTTP MCP JSON 响应".to_string())
}

async fn http_mcp_rpc(
  client: &reqwest::Client,
  srv: &McpServerConfig,
  session_id: Option<&str>,
  id: u64,
  method: &str,
  params: Value,
) -> Result<(Option<String>, Value), String> {
  let url = srv.url.trim();
  let mut req = client
    .post(url)
    .header(reqwest::header::CONTENT_TYPE, "application/json")
    .header(reqwest::header::ACCEPT, "application/json, text/event-stream");
  if !srv.bearer_token.trim().is_empty() {
    req = req.bearer_auth(srv.bearer_token.trim());
  }
  if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
    req = req.header("Mcp-Session-Id", sid);
  }
  let resp = req
    .json(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
    .send()
    .await
    .map_err(|e| format!("HTTP MCP 请求失败: {e}"))?;
  let new_sid = resp
    .headers()
    .get("mcp-session-id")
    .and_then(|v| v.to_str().ok())
    .map(|s| s.trim().to_string())
    .filter(|s| !s.is_empty());
  let status = resp.status();
  let text = resp.text().await.unwrap_or_default();
  if !status.is_success() {
    return Err(format!("HTTP MCP {status}: {}", text.chars().take(200).collect::<String>()));
  }
  let parsed = parse_mcp_http_response(&text, id)?;
  if let Some(err) = parsed.get("error") {
    let msg = err.get("message").and_then(|v| v.as_str()).unwrap_or("MCP error");
    return Err(format!("HTTP MCP 错误: {msg}"));
  }
  Ok((new_sid.or_else(|| session_id.map(ToString::to_string)), parsed.get("result").cloned().unwrap_or(Value::Null)))
}

pub async fn test_http_mcp_server(
  srv: &McpServerConfig,
) -> Result<Vec<crate::storage::McpDiscoveredToolInfo>, String> {
  if srv.transport != McpTransportKind::Http {
    return Err("移动端仅支持测试 HTTP MCP 服务".to_string());
  }
  if srv.url.trim().is_empty() {
    return Err("请填写 HTTP MCP 服务地址".to_string());
  }
  let client = crate::platform::new_reqwest_client_builder()
    .connect_timeout(Duration::from_secs(6))
    .timeout(HTTP_MCP_TIMEOUT)
    .build()
    .map_err(|e| format!("初始化 HTTP 客户端失败: {e}"))?;
  let (sid, _) = http_mcp_rpc(
    &client,
    srv,
    None,
    1,
    "initialize",
    json!({
      "protocolVersion": "2024-11-05",
      "capabilities": {},
      "clientInfo": { "name": "diehao", "version": env!("CARGO_PKG_VERSION") }
    }),
  )
  .await?;
  let (_, list_val) = http_mcp_rpc(&client, srv, sid.as_deref(), 2, "tools/list", json!({})).await?;
  let arr = list_val
    .get("tools")
    .and_then(|v| v.as_array())
    .cloned()
    .unwrap_or_default();
  let mut tools = Vec::new();
  for t in arr {
    let Some(name) = t.get("name").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
      continue;
    };
    let description = t
      .get("description")
      .and_then(|v| v.as_str())
      .unwrap_or("")
      .trim()
      .to_string();
    tools.push(crate::storage::McpDiscoveredToolInfo {
      name: name.to_string(),
      description,
    });
  }
  Ok(tools)
}

async fn discover_http_mcp_tools(
  mcp_servers: &[McpServerConfig],
) -> (Vec<Value>, HashMap<String, HttpMcpBinding>) {
  let http_servers: Vec<&McpServerConfig> = mcp_servers
    .iter()
    .filter(|s| s.enabled && s.transport == McpTransportKind::Http && !s.url.trim().is_empty())
    .collect();
  if http_servers.is_empty() {
    return (Vec::new(), HashMap::new());
  }
  let Ok(client) = crate::platform::new_reqwest_client_builder()
    .connect_timeout(Duration::from_secs(6))
    .timeout(HTTP_MCP_TIMEOUT)
    .build()
  else {
    return (Vec::new(), HashMap::new());
  };
  let mut schemas = Vec::new();
  let mut bindings = HashMap::new();
  for srv in http_servers {
    let Ok((sid, _)) = http_mcp_rpc(
      &client,
      srv,
      None,
      1,
      "initialize",
      json!({ "protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": { "name": "diehao", "version": env!("CARGO_PKG_VERSION") } }),
    )
    .await else {
      continue;
    };
    let Ok((sid2, list_val)) = http_mcp_rpc(&client, srv, sid.as_deref(), 2, "tools/list", json!({})).await else {
      continue;
    };
    let arr = list_val.get("tools").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let clean_sid: String = srv.id.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).take(16).collect();
    for t in arr {
      let Some(rname) = t.get("name").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
        continue;
      };
      let clean_t: String = rname.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).take(32).collect();
      let exposed = format!("mcp__{clean_sid}__{clean_t}");
      if bindings.contains_key(&exposed) { continue; }
      let desc = t.get("description").and_then(|v| v.as_str()).unwrap_or(rname);
      let mut params = t.get("inputSchema").cloned().unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
      if let Some(obj) = params.as_object_mut() {
        obj.remove("$schema");
        if !obj.contains_key("type") { obj.insert("type".to_string(), json!("object")); }
        if !obj.contains_key("properties") { obj.insert("properties".to_string(), json!({})); }
      }
      schemas.push(tool_schema(&exposed, &format!("[MCP:{}] {}", srv.name, desc), params));
      bindings.insert(
        exposed,
        HttpMcpBinding {
          server: srv.clone(),
          session_id: sid2.clone(),
          remote_name: rname.to_string(),
        },
      );
    }
  }
  (schemas, bindings)
}

fn resolve_http_mcp_binding<'a>(
  bindings: &'a HashMap<String, HttpMcpBinding>,
  tool_name: &str,
) -> Option<&'a HttpMcpBinding> {
  if let Some(exact) = bindings.get(tool_name) {
    return Some(exact);
  }
  let stripped = tool_name.rsplit("__").next().unwrap_or(tool_name);
  let mut matched: Option<&'a HttpMcpBinding> = None;
  for b in bindings.values() {
    if b.remote_name == tool_name || b.remote_name == stripped {
      if matched.is_some() {
        return None;
      }
      matched = Some(b);
    }
  }
  matched
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_openai_butler_tool_loop<F>(
  app: &AppHandle,
  mgr: &Arc<SessionManager>,
  agent: &ExternalAgentRecord,
  system_prompt: &str,
  history_turns: &[(String, String)],
  user_prompt: &str,
  attachments: &[crate::protocol_client::DirectUploadAttachment],
  mcp_servers: &[McpServerConfig],
  include_brain_workspace_tools: bool,
  mut on_progress: F,
) -> Result<String, String>
where
  F: FnMut(String),
{
  let endpoint = crate::group_transport::build_openai_endpoint(&agent.base_url);
  let mut client = crate::platform::new_reqwest_client_builder_with_alpn(true)
    .http1_only()
    .tcp_nodelay(true)
    .connect_timeout(Duration::from_secs(15))
    .timeout(Duration::from_secs(120))
    .build()
    .map_err(|e| format!("初始化 API 客户端失败: {e}"))?;

  let mut tools = builtin_control_tool_schemas();
  if include_brain_workspace_tools {
    tools.extend(crate::brain_workspace::brain_workspace_tool_schemas());
  }
  let (http_mcp_schemas, http_mcp_bindings) = discover_http_mcp_tools(mcp_servers).await;
  tools.extend(http_mcp_schemas);

  let os_label = crate::platform::current_platform_name();
  let extra_mcp_note = if http_mcp_bindings.is_empty() {
    String::new()
  } else {
    format!("，另外已连接 {} 个远程 HTTP MCP 工具（前缀 `mcp__`）", http_mcp_bindings.len())
  };
  let studio_note = if cfg!(desktop) {
    "、`diehao_send_file`、`diehao_studio_list_projects`、`diehao_studio_create_workflow`、`diehao_studio_run_workflow`、`diehao_studio_get_status`"
  } else {
    ""
  };
  let ws_note = if include_brain_workspace_tools {
    "以及内置大脑记忆/技能工具（`brain_workspace_read`、`brain_memory_update`、`brain_list_skills`、`brain_read_skill`）"
  } else {
    ""
  };
  let tool_instruction = format!(
    "当前运行平台：{os_label}。你已原生内置叠号控制面工具（`diehao_list_accounts`、`diehao_list_proxies`、`diehao_test_proxy_pool`、`diehao_check_accounts_proxy_health`、`diehao_set_account_proxy`、`diehao_list_groups`、`diehao_get_group_messages`、`diehao_stop_group`、`diehao_reset_group_thread`、`diehao_update_group_workflow`、`diehao_list_notes`、`diehao_upsert_note`{studio_note}）{ws_note}{extra_mcp_note}。\n\
    当用户要求查询账号/额度、测代理池/切节点/换IP、急停或重置群聊、切换协作模式、整理读写笔记本、查创意工作台或维护长期记忆/技能时，**直接调用工具执行并回报实测结果**；普通问答或点名报数直接回复，不要无故调用工具。"
  );
  let full_sys = if system_prompt.trim().is_empty() {
    tool_instruction
  } else {
    format!("{}\n\n{}", system_prompt.trim(), tool_instruction)
  };

  let mut messages: Vec<Value> = vec![json!({ "role": "system", "content": full_sys })];
  for (role, text) in history_turns {
    if !text.trim().is_empty() && matches!(role.as_str(), "user" | "assistant") {
      messages.push(json!({ "role": role, "content": text }));
    }
  }
  messages.push(json!({
    "role": "user",
    "content": crate::group_transport::build_openai_user_content(user_prompt, attachments)
  }));

  let app_data_dir = mgr.app_data_dir().await;
  let available_tool_names: Vec<String> = tools
    .iter()
    .filter_map(|t| t.get("function").and_then(|f| f.get("name")).and_then(|v| v.as_str()).map(ToString::to_string))
    .collect();

  let mut last_sig: Option<String> = None;
  let mut repeat_cnt: u32 = 0;

  for step in 1..=MAX_BUTLER_TOOL_STEPS {
    let body = json!({
      "model": agent.model,
      "stream": false,
      "messages": messages,
      "tools": tools,
      "tool_choice": "auto",
    });
    let body_bytes = serde_json::to_vec(&body).map_err(|e| format!("序列化请求失败: {e}"))?;
    let build_req = |cli: &reqwest::Client| {
      let mut r = cli
        .post(&endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body_bytes.clone());
      if !agent.api_key.trim().is_empty() {
        r = r.bearer_auth(agent.api_key.trim());
      }
      r
    };
    let resp = match build_req(&client).send().await {
      Ok(r) => r,
      Err(err) if crate::protocol_client::is_pre_send_connect_or_tls_error(&err) => {
        client = crate::platform::new_reqwest_client_builder_with_alpn(true)
          .http1_only()
          .tcp_nodelay(true)
          .pool_max_idle_per_host(0)
          .connect_timeout(Duration::from_secs(15))
          .timeout(Duration::from_secs(120))
          .build()
          .map_err(|e| format!("重建 API 客户端失败: {e}"))?;
        build_req(&client)
          .send()
          .await
          .map_err(|e| format!("请求模型 API 失败: {}", crate::protocol_client::format_reqwest_error(&e)))?
      }
      Err(e) => {
        return Err(format!("请求模型 API 失败: {}", crate::protocol_client::format_reqwest_error(&e)));
      }
    };
    let status = resp.status();
    let raw_json = resp.text().await.map_err(|e| format!("读取模型响应失败: {e}"))?;
    if !status.is_success() {
      // Fallback to plain chat if upstream model endpoint rejects OpenAI `tools` parameter (e.g. HTTP 400)
      if step == 1 && status.as_u16() == 400 && raw_json.to_ascii_lowercase().contains("tool") {
        return crate::group_transport::execute_openai_api_turn_with_attachments_and_history(
          agent,
          system_prompt,
          history_turns,
          user_prompt,
          attachments,
          on_progress,
        )
        .await;
      }
      let msg = serde_json::from_str::<Value>(&raw_json)
        .ok()
        .and_then(|v| v.get("error").and_then(|e| e.get("message")).and_then(|m| m.as_str()).map(ToString::to_string))
        .unwrap_or_else(|| raw_json.chars().take(240).collect());
      return Err(format!("HTTP {}: {}", status.as_u16(), msg.trim()));
    }

    let parsed: Value = serde_json::from_str(&raw_json).map_err(|e| format!("解析模型响应失败: {e}"))?;
    let msg_obj = parsed
      .get("choices")
      .and_then(|c| c.get(0))
      .and_then(|c0| c0.get("message"))
      .cloned()
      .ok_or_else(|| "API 响应缺少 choices[0].message".to_string())?;
    let text_content = msg_obj.get("content").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let tool_calls = msg_obj.get("tool_calls").and_then(|v| v.as_array()).cloned().unwrap_or_default();

    if tool_calls.is_empty() {
      return Ok(if text_content.is_empty() { "操作已完成。".to_string() } else { text_content });
    }

    messages.push(msg_obj);
    for tc in tool_calls {
      let call_id = tc.get("id").and_then(|v| v.as_str()).unwrap_or("call_0").to_string();
      let func = tc.get("function").unwrap_or(&Value::Null);
      let tool_name = func.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
      let raw_args = func.get("arguments").and_then(|v| v.as_str()).unwrap_or("{}");
      let args_val: Value = serde_json::from_str(raw_args).unwrap_or_else(|_| json!({}));

      let sig = format!("{tool_name}:{raw_args}");
      if last_sig.as_deref() == Some(sig.as_str()) {
        repeat_cnt += 1;
        if repeat_cnt >= 2 {
          messages.push(json!({ "role": "tool", "tool_call_id": call_id, "content": "ERROR: 检测到重复工具调用，请直接基于已有信息总结回复。" }));
          continue;
        }
      } else {
        last_sig = Some(sig);
        repeat_cnt = 0;
      }

      on_progress(format!("正在执行工具 `{tool_name}`（第 {step}/{MAX_BUTLER_TOOL_STEPS} 步）…"));

      let result_str = if let Some(binding) = resolve_http_mcp_binding(&http_mcp_bindings, &tool_name) {
        match http_mcp_rpc(
          &client,
          &binding.server,
          binding.session_id.as_deref(),
          step as u64 + 10,
          "tools/call",
          json!({ "name": binding.remote_name, "arguments": args_val }),
        )
        .await
        {
          Ok((_, val)) => serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
          Err(err) => format!("ERROR: {err}"),
        }
      } else if include_brain_workspace_tools && crate::brain_workspace::is_brain_workspace_tool(&tool_name) {
        match crate::brain_workspace::execute_brain_workspace_tool(&app_data_dir, &tool_name, &args_val) {
          Ok(val) => serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
          Err(err) => format!("ERROR: {err}"),
        }
      } else if is_builtin_control_tool(&tool_name) {
        match execute_builtin_control_tool(app, mgr, &tool_name, &args_val).await {
          Ok(val) => serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
          Err(err) => format!("ERROR: {err}"),
        }
      } else {
        format!(
          "ERROR: 未注册的工具 `{tool_name}`。请仅从以下已注册工具中选用：{}",
          available_tool_names.join(", ")
        )
      };

      messages.push(json!({
        "role": "tool",
        "tool_call_id": call_id,
        "content": result_str.chars().take(12000).collect::<String>(),
      }));
    }
  }

  Ok("已达到最大工具执行步数，请查看上述执行结果。".to_string())
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::storage::ExternalAgentKind;

  #[test]
  fn builtin_butler_tools_schema_count_and_model_gate() {
    let schemas = builtin_control_tool_schemas();
    #[cfg(desktop)]
    assert_eq!(schemas.len(), 17);
    #[cfg(not(desktop))]
    assert_eq!(schemas.len(), 12);
    assert!(schemas.iter().any(|t| t["function"]["name"] == "diehao_set_account_proxy"));
    assert!(schemas.iter().any(|t| t["function"]["name"] == "diehao_update_group_workflow"));

    let mut agent = ExternalAgentRecord {
      id: "butler".to_string(),
      kind: ExternalAgentKind::OpenaiApi,
      name: "管家".to_string(),
      base_url: "https://example.com/v1".to_string(),
      api_key: String::new(),
      model: "butler:deepseek-v4.1-flash".to_string(),
      command: String::new(),
      args: vec![],
      workdir: None,
      created_at_ms: 0,
      provider_preset: String::new(),
      supports_vision: false,
      enable_computer_use: false,
      avatar_url: None,
      system_prompt: None,
      host_device_id: None,
      host_device_name: None,
    };
    assert!(should_enable_builtin_butler_tools(&agent));
    agent.model = "dsh-default".to_string();
    assert!(!should_enable_builtin_butler_tools(&agent));
  }
}
