use super::*;

impl SessionManager {
  #[allow(dead_code)]
  pub(super) fn collect_provider_cookie_urls(spec: &ProviderSpec) -> Vec<Url> {
    let mut urls = Vec::new();
    let mut seen = HashSet::new();
    if let Ok(u) = Url::parse(&spec.info.entry_url) {
      if seen.insert(u.as_str().to_string()) {
        urls.push(u);
      }
    }
    for origin in &spec.info.callback_origins {
      let trimmed = origin.trim().trim_end_matches('/');
      if trimmed.is_empty() {
        continue;
      }
      if let Ok(u) = Url::parse(&format!("{trimmed}/")) {
        if seen.insert(u.as_str().to_string()) {
          urls.push(u);
        }
      }
    }
    for host in spec.cookie_hosts() {
      let clean = host.trim().trim_start_matches('.').to_ascii_lowercase();
      if clean.is_empty() {
        continue;
      }
      if let Ok(u) = Url::parse(&format!("https://{clean}/")) {
        if seen.insert(u.as_str().to_string()) {
          urls.push(u);
        }
      }
    }
    if spec.info.id.is_muse() {
      const MUSE_META_SUBDOMAIN_URLS: &[&str] = &[
        "https://www.muse.ai/",
        "https://app.muse.ai/",
        "https://auth.meta.com/",
        "https://accountscenter.meta.com/",
        "https://www.meta.com/",
        "https://www.meta.ai/",
        "https://www.facebook.com/",
        "https://m.facebook.com/",
        "https://www.instagram.com/",
      ];
      for raw in MUSE_META_SUBDOMAIN_URLS {
        if let Ok(u) = Url::parse(raw) {
          if seen.insert(u.as_str().to_string()) {
            urls.push(u);
          }
        }
      }
    }
    urls
  }

  pub(super) async fn build_sync_bundle_payload(
    &self,
    app: &AppHandle,
    include_proxy: bool,
    account_keys: Option<&[String]>,
    include_history: bool,
    include_full_config: bool,
    allow_cold_webview_cookies: bool,
  ) -> Result<(crate::sync_bundle::SyncBundlePayload, usize), String> {
    #[cfg(not(windows))]
    let _ = allow_cold_webview_cookies;
    let effective_include_proxy = include_proxy || include_full_config;
    let (
      accounts,
      group_chats,
      external_agents,
      cue_direct_chats,
      custom_providers,
      prompt_templates,
      notes,
      proxy_pools,
      provider_order,
      app_config,
    ) = {
      let locked = self.inner.lock().await;
      if !locked.conflicts.is_empty() {
        return Err("存在 UUID 归属冲突，请先处理冲突后再导出".to_string());
      }
      let all_accounts = locked
        .store
        .accounts
        .iter()
        .filter(|a| {
          !locked
            .store
            .pending_cleanup
            .iter()
            .any(|p| p.provider_id == a.provider_id && p.uuid == a.uuid)
        })
        .cloned()
        .collect::<Vec<_>>();
      let total_count = all_accounts.len();
      let selected_set = account_keys.map(|keys| {
        keys
          .iter()
          .map(|k| k.trim().to_ascii_lowercase())
          .collect::<HashSet<String>>()
      });
      let accounts = all_accounts
        .into_iter()
        .filter(|a| {
          if let Some(ref set) = selected_set {
            let key = format!(
              "{}:{}",
              a.provider_id.as_str().to_ascii_lowercase(),
              a.uuid.to_ascii_lowercase()
            );
            set.contains(&key)
          } else {
            true
          }
        })
        .map(|mut cloned| {
          if !effective_include_proxy {
            cloned.proxy_url = None;
            cloned.proxy_via_relay = false;
            cloned.proxy_pool_id = None;
            cloned.proxy_pool_node_id = None;
            cloned.proxy_session_nonce = None;
          }
          cloned
        })
        .collect::<Vec<_>>();
      if selected_set.is_some() && total_count > 0 && accounts.is_empty() {
        return Err("请至少选择一个要同步的账号".to_string());
      }
      let proxy_pools = if !effective_include_proxy {
        Vec::new()
      } else if accounts.len() < total_count {
        let referenced_pool_ids = accounts
          .iter()
          .filter_map(|a| a.proxy_pool_id.as_deref())
          .map(str::trim)
          .filter(|id| !id.is_empty())
          .collect::<HashSet<&str>>();
        locked
          .store
          .proxy_pools
          .iter()
          .filter(|pool| referenced_pool_ids.contains(pool.id.as_str()))
          .cloned()
          .collect::<Vec<_>>()
      } else {
        locked.store.proxy_pools.clone()
      };
      let mut group_chats = if accounts.len() < total_count {
        let kept_keys = accounts
          .iter()
          .map(|a| (a.provider_id.clone(), a.uuid.to_ascii_lowercase()))
          .collect::<HashSet<(ProviderId, String)>>();
        locked
          .store
          .group_chats
          .iter()
          .cloned()
          .filter_map(|mut grp| {
            let member_kept = |m: &AccountKey| -> bool {
              let base = base_account_key(m);
              base.provider_id.is_external()
                || kept_keys.contains(&(base.provider_id, base.uuid.to_ascii_lowercase()))
            };
            grp.members.retain(&member_kept);
            grp.member_roles.retain(|r| member_kept(&r.member));
            grp.thread_bindings.retain(|tb| member_kept(&tb.member));
            if grp.commander.as_ref().is_some_and(|c| !grp.members.contains(c)) {
              grp.commander = grp.members.first().cloned();
            }
            if grp.members.iter().any(|m| !m.provider_id.is_external()) {
              Some(grp)
            } else {
              None
            }
          })
          .collect::<Vec<_>>()
      } else {
        locked.store.group_chats.clone()
      };
      let mut cue_direct_chats = if accounts.len() < total_count {
        let kept_keys = accounts
          .iter()
          .map(|a| (a.provider_id.clone(), a.uuid.to_ascii_lowercase()))
          .collect::<HashSet<(ProviderId, String)>>();
        locked
          .store
          .cue_direct_chats
          .iter()
          .cloned()
          .filter(|c| {
            let pid = c.provider_id.clone().unwrap_or_else(ProviderId::cue);
            pid.is_external() || kept_keys.contains(&(pid, c.account_uuid.to_ascii_lowercase()))
          })
          .collect::<Vec<_>>()
      } else {
        locked.store.cue_direct_chats.clone()
      };
      if include_history {
        locked.storage.include_history(&mut group_chats, &mut cue_direct_chats)?;
      }
      let app_config = if include_full_config {
        let s = &locked.store.settings;
        Some(crate::sync_bundle::SyncAppConfigBundle {
          computer_use: Some(s.computer_use.clone()),
          mcp_servers: s.mcp_servers.clone(),
          local_mcp: Some(s.local_mcp.clone()),
          local_gateway: Some(s.local_gateway.clone()),
          im_channels: s.im_channels.clone(),
          browser_bridge: Some(s.browser_bridge.clone()),
          relay_proxy: Some(s.relay_proxy.clone()),
          preferences: Some(crate::sync_bundle::SyncAppPreferences {
            minimize_to_tray: Some(s.minimize_to_tray),
            prevent_sleep: Some(s.prevent_sleep),
            global_shortcut: Some(s.global_shortcut.clone()),
            ui_zoom_percent: Some(s.ui_zoom_percent),
            auto_approve: Some(s.auto_approve),
            isolate_same_proxy_keep_alive: Some(s.isolate_same_proxy_keep_alive),
            max_warm_desktop_views: Some(s.max_warm_desktop_views),
            idle_reclaim_mins: Some(s.idle_reclaim_mins),
            silent_sync_interval_mins: Some(s.silent_sync_interval_mins),
            enable_protocol_transport: Some(s.enable_protocol_transport),
            reply_notification_enabled: Some(s.reply_notification_enabled),
            reply_sound_enabled: Some(s.reply_sound_enabled),
            reply_sound_preset: Some(s.reply_sound_preset.clone()),
            reply_sound_volume: Some(s.reply_sound_volume),
            notify_only_when_background: Some(s.notify_only_when_background),
            ai_note_access_enabled: Some(s.ai_note_access_enabled),
            translation_engine: Some(s.translation_engine.clone()),
            translation_target_lang: Some(s.translation_target_lang.clone()),
            translation_secondary_lang: Some(s.translation_secondary_lang.clone()),
            translation_muse_uuids: s.translation_muse_uuids.clone(),
          }),
        })
      } else {
        None
      };
      (
        accounts,
        group_chats,
        locked.store.external_agents.clone(),
        cue_direct_chats,
        locked.store.custom_providers.clone(),
        locked.store.prompt_templates.clone(),
        locked.store.notes.clone(),
        proxy_pools,
        locked.store.settings.provider_order.clone(),
        app_config,
      )
    };

    let mut account_cookies: std::collections::BTreeMap<String, Vec<platform::ImportedCookieSpec>> =
      std::collections::BTreeMap::new();
    let mut dot_oauth_credentials: std::collections::BTreeMap<
      String,
      crate::protocol_dot::DotOAuthCredentials,
    > = std::collections::BTreeMap::new();
    let mut cookie_account_count = 0usize;
    let profiles_root = {
      let locked = self.inner.lock().await;
      locked.app_data_dir.join("profiles")
    };

    for acc in &accounts {
      let Some(spec) = resolve_provider(&acc.provider_id) else {
        continue;
      };
      if !spec.info.enabled {
        continue;
      }
      if !acc.provider_id.is_custom() && acc.auth_state == AuthState::LoggedOut {
        continue;
      }
      let key_str = format!("{}:{}", acc.provider_id.as_str(), acc.uuid);
      let mut cookie_specs: Vec<platform::ImportedCookieSpec> = Vec::new();

      #[cfg(target_os = "macos")]
      {
        let _ = app;
        if let Ok(parsed_uuid) = Uuid::parse_str(&acc.uuid) {
          if let Ok(list) = platform::read_macos_cookie_specs_for_hosts(
            app,
            parsed_uuid,
            spec.cookie_hosts(),
          )
          .await
          {
            cookie_specs = list;
          }
        }
      }

      #[cfg(windows)]
      {
        let key = AccountKey {
          provider_id: acc.provider_id.clone(),
          uuid: acc.uuid.clone(),
        };
        if let Ok(list) = self
          .read_windows_cookie_specs_for_hosts_with_spawn(
            app,
            &key,
            spec.cookie_hosts(),
            allow_cold_webview_cookies,
          )
          .await
        {
          cookie_specs = list;
        }
      }

      #[cfg(mobile)]
      {
        let urls = Self::collect_provider_cookie_urls(&spec)
          .into_iter()
          .map(|u| u.to_string())
          .collect::<Vec<_>>();
        if let Ok(list) = platform::mobile::export_profile_cookies(
          app,
          &acc.uuid,
          spec.cookie_hosts(),
          urls,
        )
        .await
        {
          cookie_specs = list
            .into_iter()
            .map(|c| platform::ImportedCookieSpec {
              name: c.name,
              value: c.value,
              domain: c.domain,
              path: c.path,
              secure: c.secure,
              http_only: c.http_only,
              same_site: c.same_site,
              max_age_secs: c.max_age_secs,
            })
            .collect();
        }
      }

      #[cfg(not(any(target_os = "macos", windows, mobile)))]
      {
        let _ = (app, &spec);
      }

      let mut has_account_auth = false;
      if !cookie_specs.is_empty() {
        {
          let mut cache = self
            .sync_cookie_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
          cache.insert(key_str.clone(), cookie_specs.clone());
        }
        account_cookies.insert(key_str.clone(), cookie_specs);
        has_account_auth = true;
      }
      if acc.provider_id.is_dot() {
        let dot_profile_dir = profiles_root.join(&acc.uuid);
        if let Some(creds) = crate::protocol_dot::load_oauth_credentials(&dot_profile_dir) {
          dot_oauth_credentials.insert(key_str, creds);
          has_account_auth = true;
        }
      }
      if has_account_auth {
        cookie_account_count += 1;
      }
    }

    let payload = crate::sync_bundle::SyncBundlePayload {
      schema_version: 1,
      exported_at_ms: now_ms(),
      source_platform: platform::current_platform_name().to_string(),
      accounts,
      account_cookies,
      dot_oauth_credentials,
      group_chats,
      external_agents,
      cue_direct_chats,
      custom_providers,
      prompt_templates,
      notes,
      proxy_pools,
      provider_order,
      app_config,
    };
    Ok((payload, cookie_account_count))
  }

  fn merge_chat_messages(local: &mut Vec<GroupChatMessage>, incoming: Vec<GroupChatMessage>) {
    let mut positions: HashMap<_, _> = local.iter().enumerate()
      .map(|(index, message)| (message.id.clone(), index)).collect();
    let previous = local.len();
    for message in incoming {
      if let Some(&index) = positions.get(&message.id) {
        Self::merge_message_media_sync_blobs(&mut local[index], &message);
      } else {
        positions.insert(message.id.clone(), local.len());
        local.push(message);
      }
    }
    if local.len() != previous {
      local.sort_by_key(|message| message.created_at_ms);
    }
  }

  fn merge_chat_topic(chat: &mut CueDirectChatRecord, topic: DirectChatTopic) {
    if chat.active_topic_id.as_ref() == Some(&topic.id) {
      Self::merge_chat_messages(&mut chat.messages, topic.messages);
    } else if let Some(local) = chat.archived_topics.iter_mut().find(|item| item.id == topic.id) {
      Self::merge_chat_messages(&mut local.messages, topic.messages);
    } else {
      chat.archived_topics.push(topic);
    }
  }

  pub(super) async fn apply_sync_bundle(
    self: &Arc<Self>,
    app: &AppHandle,
    payload: crate::sync_bundle::SyncBundlePayload,
    include_proxy: bool,
    include_full_config: bool,
  ) -> Result<ImportSyncBundleResponse, String> {
    let include_proxy = include_proxy || include_full_config;
    let mut added_accounts = 0usize;
    let mut updated_accounts = 0usize;
    let mut merged_groups = 0usize;
    let mut merged_external_agents = 0usize;
    let mut merged_proxy_pools = 0usize;
    let mut merged_mcp_servers = 0usize;
    let mut restored_app_config = false;
    let mut proxy_changed_keys: Vec<AccountKey> = Vec::new();
    let mut pending_cookie_writes: Vec<(
      AccountKey,
      ProviderSpec,
      PathBuf,
      Vec<platform::ImportedCookieSpec>,
    )> = Vec::new();
    let mut pending_dot_writes: Vec<(
      AccountKey,
      PathBuf,
      crate::protocol_dot::DotOAuthCredentials,
    )> = Vec::new();
    let mut accepted_cookie_ts: HashMap<(ProviderId, String), u64> = HashMap::new();

    {
      let mut locked = self.inner.lock().await;
      if !locked.conflicts.is_empty() {
        return Err("存在 UUID 归属冲突，请先处理冲突后再导入".to_string());
      }
      let previous = locked.store.clone();

      if !payload.custom_providers.is_empty() {
        for cp in payload.custom_providers {
          let Some(pid) = ProviderId::parse(&cp.id).filter(|p| p.is_custom()) else {
            continue;
          };
          let Ok(parsed) = Url::parse(cp.entry_url.trim()) else {
            continue;
          };
          if parsed.scheme() != "https" || cp.name.trim().is_empty() {
            continue;
          }
          if !locked
            .store
            .custom_providers
            .iter()
            .any(|existing| existing.id == pid.as_str())
            && locked.store.custom_providers.len() < 30
          {
            locked.store.custom_providers.push(cp);
          }
        }
        crate::providers::sync_custom_providers(&locked.store.custom_providers);
      }

      for tpl in payload.prompt_templates {
        if tpl.id.trim().is_empty()
          || tpl.shortcut.trim().is_empty()
          || tpl.title.trim().is_empty()
          || tpl.content.trim().is_empty()
        {
          continue;
        }
        let exists = locked.store.prompt_templates.iter().any(|existing| {
          existing.id == tpl.id || existing.shortcut.eq_ignore_ascii_case(&tpl.shortcut)
        });
        if !exists {
          locked.store.prompt_templates.push(tpl);
        }
      }

      for incoming_note in payload.notes {
        if incoming_note.id.trim().is_empty()
          || (incoming_note.title.trim().is_empty() && incoming_note.content.trim().is_empty())
        {
          continue;
        }
        if let Some(existing) = locked.store.notes.iter_mut().find(|n| n.id == incoming_note.id) {
          if incoming_note.updated_at_ms > existing.updated_at_ms {
            *existing = incoming_note;
          }
        } else {
          locked.store.notes.push(incoming_note);
        }
      }
      locked.store.notes.sort_by(|a, b| {
        b.pinned
          .cmp(&a.pinned)
          .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
      });
      if locked.store.notes.len() > 500 {
        locked.store.notes.truncate(500);
      }

      if include_proxy && platform::SUPPORTS_ACCOUNT_PROXY {
        for mut pool in payload.proxy_pools {
          let pool_id = pool.id.trim().to_string();
          let pool_name = pool.name.trim().to_string();
          if pool_id.is_empty() || pool_name.is_empty() {
            continue;
          }
          pool.id = pool_id;
          pool.name = pool_name;

          let mut seen_proxies = HashSet::new();
          let mut clean_proxies = Vec::new();
          for raw_proxy in pool.proxies {
            if let Some(formatted) = platform::parse_account_proxy(&raw_proxy)
              .ok()
              .flatten()
              .map(|u| platform::format_account_proxy(&u))
            {
              if seen_proxies.insert(formatted.clone()) {
                clean_proxies.push(formatted);
              }
            }
          }
          pool.proxies = clean_proxies;
          pool.timezone = pool
            .timezone
            .as_deref()
            .and_then(|t| platform::parse_account_timezone(t).ok().flatten());
          pool.subscription_url = pool
            .subscription_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && crate::protocol_client::is_safe_public_url(s, false))
            .map(ToString::to_string);
          pool.node_filter = pool
            .node_filter
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
          pool
            .subscription_nodes
            .retain(|n| !n.id.trim().is_empty());

          let has_active_sub = pool.subscription_nodes.iter().any(|n| n.enabled);
          if pool.proxies.is_empty() && !has_active_sub && pool.subscription_url.is_none() {
            continue;
          }

          if let Some(existing) = locked.store.proxy_pools.iter_mut().find(|p| p.id == pool.id) {
            if pool.updated_at_ms > existing.updated_at_ms {
              *existing = pool;
              merged_proxy_pools += 1;
            } else if pool.updated_at_ms == 0 && existing.updated_at_ms == 0 {
              let mut changed = false;
              if existing.subscription_url.is_none() && pool.subscription_url.is_some() {
                existing.subscription_url = pool.subscription_url;
                if existing.node_filter.is_none() {
                  existing.node_filter = pool.node_filter;
                }
                changed = true;
              }
              for proxy in pool.proxies {
                if !existing.proxies.iter().any(|p| p == &proxy) {
                  existing.proxies.push(proxy);
                  changed = true;
                }
              }
              for node in pool.subscription_nodes {
                if !existing.subscription_nodes.iter().any(|n| n.id == node.id) {
                  existing.subscription_nodes.push(node);
                  changed = true;
                }
              }
              if changed {
                merged_proxy_pools += 1;
              }
            }
          } else {
            locked.store.proxy_pools.push(pool);
            merged_proxy_pools += 1;
          }
        }
      }

      let validate_pool_binding = |pools: &[ProxyPool],
                                   raw_pool_id: Option<&str>,
                                   raw_node_id: Option<&str>|
       -> (Option<String>, Option<String>) {
        let Some(pid) = raw_pool_id.map(str::trim).filter(|s| !s.is_empty()) else {
          return (None, None);
        };
        let Some(pool) = pools.iter().find(|p| p.id == pid) else {
          return (None, None);
        };
        let node_id = raw_node_id
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .filter(|nid| {
            if let Some(raw_manual) = nid.strip_prefix("manual:") {
              pool.proxies.iter().any(|p| p == raw_manual)
            } else {
              pool
                .subscription_nodes
                .iter()
                .any(|n| n.enabled && n.id == *nid)
            }
          })
          .map(ToString::to_string);
        (Some(pid.to_string()), node_id)
      };

      let mut incoming_account_order: HashMap<(ProviderId, String), usize> = HashMap::new();
      let mut incoming_provider_counts: HashMap<ProviderId, usize> = HashMap::new();
      for (idx, incoming) in payload.accounts.iter().enumerate() {
        if let Some(norm_uuid) = normalize_uuid(&incoming.uuid) {
          let key = (incoming.provider_id.clone(), norm_uuid);
          if let std::collections::hash_map::Entry::Vacant(e) = incoming_account_order.entry(key) {
            e.insert(idx);
            *incoming_provider_counts
              .entry(incoming.provider_id.clone())
              .or_insert(0) += 1;
          }
        }
      }

      for mut incoming in payload.accounts {
        let Some(norm_uuid) = normalize_uuid(&incoming.uuid) else {
          continue;
        };
        if resolve_provider(&incoming.provider_id).is_none() {
          continue;
        }
        incoming.uuid = norm_uuid.clone();
        if locked.store.accounts.iter().any(|existing| {
          existing.uuid == norm_uuid && existing.provider_id != incoming.provider_id
        }) {
          continue;
        }
        let proxy_valid = if include_proxy && platform::SUPPORTS_ACCOUNT_PROXY {
          incoming
            .proxy_url
            .as_deref()
            .and_then(|p| platform::parse_account_proxy(p).ok().flatten())
            .map(|u| platform::format_account_proxy(&u))
        } else {
          None
        };
        let (pool_id_valid, pool_node_id_valid) =
          if include_proxy && platform::SUPPORTS_ACCOUNT_PROXY {
            validate_pool_binding(
              &locked.store.proxy_pools,
              incoming.proxy_pool_id.as_deref(),
              incoming.proxy_pool_node_id.as_deref(),
            )
          } else {
            (None, None)
          };
        let tz_valid = incoming
          .timezone
          .as_deref()
          .and_then(|t| platform::parse_account_timezone(t).ok().flatten());

        let acc_key = AccountKey {
          provider_id: incoming.provider_id.clone(),
          uuid: incoming.uuid.clone(),
        };
        #[cfg(desktop)]
        let active_login_guard_ms: Option<u64> = if locked
          .active_slot
          .as_ref()
          .is_some_and(|s| s.account_key == acc_key)
        {
          locked.warm_pool.get(&acc_key).and_then(|e| {
            if e.captured_identity_hint.is_some()
              || now_ms().saturating_sub(e.last_used_ms) < 120_000
            {
              Some(e.last_used_ms)
            } else {
              None
            }
          })
        } else {
          None
        };
        #[cfg(not(desktop))]
        let active_login_guard_ms: Option<u64> = None;

        if let Some(existing) = locked.store.accounts.iter_mut().find(|a| {
          a.provider_id == incoming.provider_id && a.uuid == incoming.uuid
        }) {
          let incoming_key_str = format!("{}:{}", incoming.provider_id.as_str(), incoming.uuid);
          let has_incoming_meta_cookie = incoming.provider_id.is_muse()
            && payload.account_cookies.get(&incoming_key_str).is_some_and(|list| {
              list.iter().any(|c| {
                let d = c.domain.trim().trim_start_matches('.').to_ascii_lowercase();
                d == "meta.com"
                  || d.ends_with(".meta.com")
                  || d == "meta.ai"
                  || d.ends_with(".meta.ai")
              })
            });
          let incoming_authenticated =
            incoming.auth_state == AuthState::Authenticated || incoming.provider_id.is_custom();
          let blocked_by_active_login = existing.auth_state != AuthState::Authenticated
            && active_login_guard_ms.is_some_and(|login_ts| {
              incoming.auth_updated_at_ms == 0 || incoming.auth_updated_at_ms < login_ts
            });
          let accept_cookie = if blocked_by_active_login {
            false
          } else if existing.auth_state == AuthState::Authenticated {
            incoming_authenticated
              && (incoming.auth_updated_at_ms > existing.auth_updated_at_ms
                || (incoming.auth_updated_at_ms == 0 && existing.auth_updated_at_ms == 0)
                || (has_incoming_meta_cookie
                  && incoming.auth_updated_at_ms == existing.auth_updated_at_ms))
          } else if existing.auth_state == AuthState::LoggedOut {
            incoming_authenticated
              && (incoming.auth_updated_at_ms > existing.auth_updated_at_ms
                || (incoming.auth_updated_at_ms == 0 && existing.auth_updated_at_ms == 0))
          } else {
            incoming_authenticated
              && (incoming.auth_updated_at_ms >= existing.auth_updated_at_ms
                || existing.auth_updated_at_ms == 0)
          };
          if accept_cookie {
            accepted_cookie_ts.insert(
              (incoming.provider_id.clone(), incoming.uuid.clone()),
              incoming.auth_updated_at_ms,
            );
          }
          if !incoming.alias.trim().is_empty()
            && (accept_cookie
              || existing.auto_alias
              || !incoming.auto_alias
              || incoming.auth_updated_at_ms >= existing.auth_updated_at_ms)
          {
            existing.alias = incoming.alias.clone();
            existing.auto_alias = incoming.auto_alias;
          }
          if incoming.created_at_ms > 0
            && (existing.created_at_ms == 0 || incoming.created_at_ms < existing.created_at_ms)
          {
            existing.created_at_ms = incoming.created_at_ms;
          }
          if include_proxy && platform::SUPPORTS_ACCOUNT_PROXY {
            let prev_proxy_state = (
              existing.proxy_url.clone(),
              existing.proxy_via_relay,
              existing.proxy_pool_id.clone(),
              existing.proxy_pool_node_id.clone(),
            );
            if pool_id_valid.is_some() {
              existing.proxy_pool_id = pool_id_valid;
              existing.proxy_pool_node_id = pool_node_id_valid;
              existing.proxy_url = None;
              existing.proxy_via_relay = false;
            } else if proxy_valid.is_some() {
              existing.proxy_url = proxy_valid;
              existing.proxy_via_relay = incoming.proxy_via_relay;
              existing.proxy_pool_id = None;
              existing.proxy_pool_node_id = None;
            }
            if existing.proxy_session_nonce.is_none() && incoming.proxy_session_nonce.is_some() {
              existing.proxy_session_nonce = incoming.proxy_session_nonce;
            }
            let next_proxy_state = (
              existing.proxy_url.clone(),
              existing.proxy_via_relay,
              existing.proxy_pool_id.clone(),
              existing.proxy_pool_node_id.clone(),
            );
            if next_proxy_state != prev_proxy_state {
              proxy_changed_keys.push(AccountKey {
                provider_id: existing.provider_id.clone(),
                uuid: existing.uuid.clone(),
              });
            }
          }
          if tz_valid.is_some() {
            existing.timezone = tz_valid;
          }
          if incoming.avatar_url.is_some()
            && (existing.avatar_url.is_none()
              || accept_cookie
              || incoming.auth_updated_at_ms >= existing.auth_updated_at_ms)
          {
            existing.avatar_url = incoming.avatar_url;
          }
          if incoming.lightweight_chat
            && !existing.provider_id.is_dot()
            && !existing.provider_id.is_gemini()
            && !existing.provider_id.is_xiaodou()
          {
            existing.lightweight_chat = true;
          }
          if !incoming.cue_agents.is_empty() {
            for inc_agent in incoming.cue_agents {
              if !existing.cue_agents.iter().any(|a| a.agent_uid == inc_agent.agent_uid) {
                existing.cue_agents.push(inc_agent);
              }
            }
          }
          if existing.active_cue_agent_uid.is_none() && incoming.active_cue_agent_uid.is_some() {
            existing.active_cue_agent_uid = incoming.active_cue_agent_uid;
          }
          updated_accounts += 1;
        } else {
          let mut rec = incoming;
          accepted_cookie_ts.insert(
            (rec.provider_id.clone(), rec.uuid.clone()),
            rec.auth_updated_at_ms,
          );
          if include_proxy && platform::SUPPORTS_ACCOUNT_PROXY {
            if pool_id_valid.is_some() {
              rec.proxy_pool_id = pool_id_valid;
              rec.proxy_pool_node_id = pool_node_id_valid;
              rec.proxy_url = None;
              rec.proxy_via_relay = false;
              proxy_changed_keys.push(AccountKey {
                provider_id: rec.provider_id.clone(),
                uuid: rec.uuid.clone(),
              });
            } else {
              rec.proxy_url = proxy_valid;
              rec.proxy_via_relay = rec.proxy_via_relay && rec.proxy_url.is_some();
              rec.proxy_pool_id = None;
              rec.proxy_pool_node_id = None;
              if rec.proxy_url.is_some() {
                proxy_changed_keys.push(AccountKey {
                  provider_id: rec.provider_id.clone(),
                  uuid: rec.uuid.clone(),
                });
              }
            }
          } else {
            rec.proxy_url = None;
            rec.proxy_via_relay = false;
            rec.proxy_pool_id = None;
            rec.proxy_pool_node_id = None;
            rec.proxy_session_nonce = None;
          }
          rec.timezone = tz_valid;
          rec.auth_state = if rec.provider_id.is_custom() {
            AuthState::Authenticated
          } else {
            AuthState::Unknown
          };
          rec.cookie_expires_at_ms = None;
          rec.cookie_session_only = false;
          if rec.alias.trim().is_empty() {
            rec.alias = format!("账号 {}", locked.store.accounts.len() + 1);
            rec.auto_alias = true;
          }
          locked.store.accounts.push(rec);
          added_accounts += 1;
        }
      }

      for (pid, incoming_count) in incoming_provider_counts {
        if incoming_count < 2 {
          continue;
        }
        let slot_indices: Vec<usize> = locked
          .store
          .accounts
          .iter()
          .enumerate()
          .filter_map(|(idx, acc)| (acc.provider_id == pid).then_some(idx))
          .collect();
        if slot_indices.len() > 1 {
          let mut prov_accounts: Vec<_> = slot_indices
            .iter()
            .map(|&idx| locked.store.accounts[idx].clone())
            .collect();
          prov_accounts.sort_by_key(|acc| {
            incoming_account_order
              .get(&(acc.provider_id.clone(), acc.uuid.clone()))
              .copied()
              .unwrap_or(usize::MAX)
          });
          for (slot_idx, acc) in slot_indices.into_iter().zip(prov_accounts.into_iter()) {
            locked.store.accounts[slot_idx] = acc;
          }
        }
      }

      if !payload.provider_order.is_empty() {
        let valid_ids: HashSet<String> = all_provider_infos()
          .into_iter()
          .map(|p| p.id.as_str().to_string())
          .collect();
        let mut seen_order = HashSet::new();
        let mut next_order = Vec::new();
        for raw_id in payload.provider_order {
          let id = raw_id.trim().to_ascii_lowercase();
          if !id.is_empty() && valid_ids.contains(&id) && seen_order.insert(id.clone()) {
            next_order.push(id);
          }
        }
        for existing_id in &locked.store.settings.provider_order {
          let id = existing_id.trim().to_ascii_lowercase();
          if !id.is_empty() && valid_ids.contains(&id) && seen_order.insert(id.clone()) {
            next_order.push(id);
          }
        }
        if !next_order.is_empty() {
          locked.store.settings.provider_order = next_order;
        }
      }

      let local_dev_id = locked.store.settings.webdav.ensure_device_id();
      for ext in payload.external_agents {
        if ext.id.trim().is_empty() || ext.name.trim().is_empty() {
          continue;
        }
        let remote_hosted = ext
          .host_device_id
          .as_deref()
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .is_some_and(|hid| hid != local_dev_id);

        if ext.kind == ExternalAgentKind::LocalCli && !remote_hosted && !include_full_config {
          // 默认不同步本机 CLI 命令；仅在开启「全量备份 / 恢复」总开关时恢复
          continue;
        }

        let validated = if remote_hosted {
          let Some(norm_id) = normalize_uuid(&ext.id) else {
            continue;
          };
          let clean_name: String = ext.name.trim().chars().take(40).collect();
          if clean_name.is_empty() {
            continue;
          }
          ExternalAgentRecord {
            id: norm_id,
            kind: ext.kind,
            name: clean_name,
            base_url: if ext.kind == ExternalAgentKind::LocalCli {
              String::new()
            } else {
              ext.base_url.trim().to_string()
            },
            api_key: String::new(),
            model: ext.model.trim().chars().take(120).collect(),
            command: String::new(),
            args: Vec::new(),
            workdir: None,
            created_at_ms: ext.created_at_ms,
            provider_preset: ext.provider_preset.trim().chars().take(40).collect(),
            supports_vision: ext.supports_vision,
            enable_computer_use: ext.enable_computer_use,
            host_device_id: ext.host_device_id.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
            host_device_name: ext
              .host_device_name
              .map(|s| s.trim().to_string())
              .filter(|s| !s.is_empty()),
            avatar_url: crate::storage::normalize_external_agent_avatar_url(ext.avatar_url.as_deref())
              .ok()
              .flatten(),
            system_prompt: crate::storage::normalize_external_agent_system_prompt(
              ext.system_prompt.as_deref(),
            ),
          }
        } else {
          let Ok(mut norm) = group_transport::normalize_external_agent_input(
            Some(ext.id.as_str()),
            ext.kind,
            &ext.name,
            &ext.base_url,
            &ext.api_key,
            &ext.model,
            &ext.command,
            ext.args,
            ext.workdir.as_deref(),
            &ext.provider_preset,
            ext.supports_vision,
            ext.enable_computer_use,
            ext.avatar_url.as_deref(),
            ext.system_prompt.as_deref(),
            Some(ext.created_at_ms),
          ) else {
            continue;
          };
          if ext.kind == ExternalAgentKind::OpenaiApi
            && !crate::protocol_client::is_safe_public_url(&norm.base_url, true)
          {
            continue;
          }
          if norm.requires_host_binding() {
            norm.host_device_id = ext
              .host_device_id
              .map(|s| s.trim().to_string())
              .filter(|s| !s.is_empty());
            norm.host_device_name = ext
              .host_device_name
              .map(|s| s.trim().to_string())
              .filter(|s| !s.is_empty());
          }
          norm
        };

        if let Some(existing) = locked
          .store
          .external_agents
          .iter_mut()
          .find(|e| e.id == validated.id)
        {
          if existing
            .host_device_id
            .as_deref()
            .is_none_or(|hid| hid != local_dev_id)
            && (validated.host_device_id.is_some() || existing.host_device_id.is_some())
          {
            let mut changed_ext = false;
            if existing.host_device_id != validated.host_device_id {
              existing.host_device_id = validated.host_device_id;
              existing.host_device_name = validated.host_device_name;
              changed_ext = true;
            }
            if existing.name != validated.name {
              existing.name = validated.name;
              changed_ext = true;
            }
            if existing.model != validated.model && !validated.model.is_empty() {
              existing.model = validated.model;
              changed_ext = true;
            }
            if existing.enable_computer_use != validated.enable_computer_use {
              existing.enable_computer_use = validated.enable_computer_use;
              changed_ext = true;
            }
            if existing.avatar_url != validated.avatar_url {
              existing.avatar_url = validated.avatar_url.clone();
              changed_ext = true;
            }
            if existing.system_prompt != validated.system_prompt {
              existing.system_prompt = validated.system_prompt.clone();
              changed_ext = true;
            }
            if changed_ext {
              merged_external_agents += 1;
            }
          } else {
            let mut filled = false;
            if existing.avatar_url.is_none() && validated.avatar_url.is_some() {
              existing.avatar_url = validated.avatar_url;
              filled = true;
            }
            if existing.system_prompt.is_none() && validated.system_prompt.is_some() {
              existing.system_prompt = validated.system_prompt;
              filled = true;
            }
            if filled {
              merged_external_agents += 1;
            }
          }
        } else {
          locked.store.external_agents.push(validated);
          merged_external_agents += 1;
        }
      }

      let mut incoming_group_order: HashMap<String, usize> = HashMap::new();
      for (idx, grp) in payload.group_chats.iter().enumerate() {
        let gid = grp.id.trim();
        if !gid.is_empty() {
          incoming_group_order.entry(gid.to_string()).or_insert(idx);
        }
      }

      for mut grp in payload.group_chats {
        if grp.id.trim().is_empty() || grp.name.trim().is_empty() {
          continue;
        }
        let accs_snapshot = locked.store.accounts.clone();
        let exts_snapshot = locked.store.external_agents.clone();
        let member_valid = |m: &AccountKey| -> bool {
          let base = base_account_key(m);
          if base.provider_id.is_external() {
            exts_snapshot.iter().any(|e| e.account_key() == base)
          } else {
            accs_snapshot
              .iter()
              .any(|a| a.provider_id == base.provider_id && a.uuid == base.uuid)
          }
        };
        grp.members.retain(&member_valid);
        grp.member_roles.retain(|r| member_valid(&r.member));
        grp.thread_bindings.retain(|tb| member_valid(&tb.member));
        if grp.commander.as_ref().is_some_and(|c| !grp.members.contains(c)) {
          grp.commander = grp.members.first().cloned();
        }
        if let Some(existing) = locked.store.group_chats.iter_mut().find(|g| g.id == grp.id) {
          for m in grp.members {
            if !existing.members.contains(&m) {
              existing.members.push(m);
            }
          }
          for role in grp.member_roles {
            if existing.members.contains(&role.member)
              && !existing.member_roles.iter().any(|r| r.member == role.member)
            {
              existing.member_roles.push(role);
            }
          }
          if existing.workflow_mode == GroupWorkflowMode::Parallel
            && grp.workflow_mode != GroupWorkflowMode::Parallel
          {
            existing.workflow_mode = grp.workflow_mode;
            existing.max_relay_hops = grp.max_relay_hops;
          }
          existing.cross_member_context = grp.cross_member_context;
          if existing.commander.is_none() && grp.commander.is_some() {
            existing.commander = grp.commander.filter(|c| existing.members.contains(c));
          }
          if existing.shared_context.trim().is_empty() && !grp.shared_context.trim().is_empty() {
            existing.shared_context = grp.shared_context;
          }
          for sk in grp.shared_skills {
            if !existing.shared_skills.iter().any(|s| s.id == sk.id) {
              existing.shared_skills.push(sk);
            }
          }
          existing.allow_relay_return = grp.allow_relay_return;
          existing.max_revisits_per_member = grp.max_revisits_per_member;
          for card in grp.task_cards {
            if let Some(cur) = existing.task_cards.iter_mut().find(|c| c.id == card.id) {
              if card.updated_at_ms >= cur.updated_at_ms {
                *cur = card;
              }
            } else {
              existing.task_cards.push(card);
            }
          }
          for tpl in grp.relay_templates {
            if let Some(cur) = existing.relay_templates.iter_mut().find(|t| t.id == tpl.id) {
              if tpl.updated_at_ms >= cur.updated_at_ms {
                *cur = tpl;
              }
            } else {
              existing.relay_templates.push(tpl);
            }
          }
          let merged_report_date = match (
            existing.automation.last_daily_report_date.take(),
            grp.automation.last_daily_report_date.clone(),
          ) {
            (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
            (Some(a), None) => Some(a),
            (None, b) => b,
          };
          existing.automation = grp.automation;
          existing.automation.last_daily_report_date = merged_report_date;
          Self::merge_chat_messages(&mut existing.messages, grp.messages);
        } else if !grp.members.is_empty() {
          locked.store.group_chats.push(grp);
          merged_groups += 1;
        }
      }

      if !incoming_group_order.is_empty() && locked.store.group_chats.len() > 1 {
        locked.store.group_chats.sort_by_key(|g| {
          incoming_group_order
            .get(g.id.as_str())
            .copied()
            .unwrap_or(usize::MAX)
        });
      }

      for mut dc in payload.cue_direct_chats {
        let Some(norm_uuid) = normalize_uuid(&dc.account_uuid) else {
          continue;
        };
        let target_pid = dc.provider_id.clone().unwrap_or_else(ProviderId::cue);
        let owner_exists = if target_pid.is_external() {
          locked.store.external_agents.iter().any(|e| {
            e.account_key()
              == AccountKey {
                provider_id: target_pid.clone(),
                uuid: norm_uuid.clone(),
              }
          })
        } else {
          locked
            .store
            .accounts
            .iter()
            .any(|a| a.provider_id == target_pid && a.uuid == norm_uuid)
        };
        if !owner_exists {
          continue;
        }
        dc.account_uuid = norm_uuid.clone();
        dc.provider_id = if target_pid.is_cue() {
          None
        } else {
          Some(target_pid.clone())
        };
        for m in &mut dc.messages {
          if matches!(
            m.status,
            GroupReplyStatus::Queued | GroupReplyStatus::Sending | GroupReplyStatus::Streaming
          ) {
            m.stage_label = None;
            if m.content.trim().is_empty() {
              m.status = GroupReplyStatus::Error;
              m.error.get_or_insert_with(|| "同步时上轮回复未完成".to_string());
            } else {
              m.status = GroupReplyStatus::Done;
            }
          }
        }
        if let Some(existing) = locked.store.cue_direct_chats.iter_mut().find(|c| {
          c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &target_pid
            && c.account_uuid == norm_uuid
        }) {
          if existing.messages.is_empty() && existing.active_topic_id.is_none() {
            existing.active_topic_id = dc.active_topic_id.clone().filter(|id| {
              !existing.archived_topics.iter().any(|topic| &topic.id == id)
            });
            if existing.active_topic_id.is_some() {
              existing.active_topic_title = dc.active_topic_title.clone();
            }
          }
          let separate_topic = dc.active_topic_id.as_ref().is_some_and(|id| {
            existing.archived_topics.iter().any(|topic| &topic.id == id)
              || (existing.active_topic_id.is_some() && existing.active_topic_id.as_ref() != Some(id)
                && !existing.messages.iter().any(|local| dc.messages.iter().any(|msg| msg.id == local.id)))
          });
          if separate_topic {
            Self::archive_current_direct_topic(&mut dc);
          } else {
            if existing.thread_url.is_none() {
              existing.thread_url = dc.thread_url;
            }
            Self::merge_chat_messages(&mut existing.messages, dc.messages);
          }
          for topic in dc.archived_topics {
            Self::merge_chat_topic(existing, topic);
          }
          if existing.archived_topics.len() > 30 {
            existing.archived_topics.truncate(30);
          }
        } else {
          locked.store.cue_direct_chats.push(dc);
        }
      }

      if include_full_config {
        if let Some(app_cfg) = payload.app_config {
          if let Some(mut cu) = app_cfg.computer_use {
            cu.local_brain_agent_id = cu
              .local_brain_agent_id
              .map(|s| s.trim().to_string())
              .filter(|s| !s.is_empty());
            cu.local_brain_agent_keys =
              crate::storage::normalize_local_brain_agent_keys(&cu.local_brain_agent_keys);
            cu.max_steps = cu.max_steps.clamp(0, 100);
            locked.store.settings.computer_use = cu;
            restored_app_config = true;
          }
          for srv in app_cfg.mcp_servers {
            let clean_id = srv.id.trim().to_string();
            let clean_name = srv.name.trim().to_string();
            if clean_id.is_empty() || clean_name.is_empty() {
              continue;
            }
            if let Some(existing) = locked
              .store
              .settings
              .mcp_servers
              .iter_mut()
              .find(|m| m.id == clean_id || m.name.eq_ignore_ascii_case(&clean_name))
            {
              *existing = srv;
            } else if locked.store.settings.mcp_servers.len() < 60 {
              locked.store.settings.mcp_servers.push(srv);
            }
            merged_mcp_servers += 1;
            restored_app_config = true;
          }
          if let Some(mut lmcp) = app_cfg.local_mcp {
            if lmcp.port < 1024 {
              lmcp.port = crate::storage::default_local_mcp_port();
            }
            locked.store.settings.local_mcp = lmcp;
            restored_app_config = true;
          }
          if let Some(mut gw) = app_cfg.local_gateway {
            if gw.port < 1024 {
              gw.port = crate::storage::default_local_gateway_port();
            }
            locked.store.settings.local_gateway = gw;
            restored_app_config = true;
          }
          for ch in app_cfg.im_channels {
            if ch.id.trim().is_empty() {
              continue;
            }
            if let Some(existing) = locked
              .store
              .settings
              .im_channels
              .iter_mut()
              .find(|c| c.id == ch.id)
            {
              *existing = ch;
            } else if locked.store.settings.im_channels.len() < 30 {
              locked.store.settings.im_channels.push(ch);
            }
            restored_app_config = true;
          }
          if let Some(mut bb) = app_cfg.browser_bridge {
            if bb.port < 1024 {
              bb.port = 19731;
            }
            bb.max_agent_steps = bb.max_agent_steps.clamp(1, 30);
            locked.store.settings.browser_bridge = bb;
            restored_app_config = true;
          }
          if let Some(rp) = app_cfg.relay_proxy {
            locked.store.settings.relay_proxy = rp;
            restored_app_config = true;
          }
          if let Some(prefs) = app_cfg.preferences {
            let s = &mut locked.store.settings;
            if let Some(v) = prefs.minimize_to_tray {
              s.minimize_to_tray = v;
            }
            if let Some(v) = prefs.prevent_sleep {
              s.prevent_sleep = v;
            }
            if let Some(v) = prefs.global_shortcut {
              s.global_shortcut = v;
            }
            if let Some(v) = prefs.ui_zoom_percent {
              s.ui_zoom_percent = v.clamp(70, 150);
            }
            if let Some(v) = prefs.auto_approve {
              s.auto_approve = v;
            }
            if let Some(v) = prefs.isolate_same_proxy_keep_alive {
              s.isolate_same_proxy_keep_alive = v;
            }
            if let Some(v) = prefs.max_warm_desktop_views {
              s.max_warm_desktop_views = v.clamp(1, 12);
            }
            if let Some(v) = prefs.idle_reclaim_mins {
              s.idle_reclaim_mins = v.clamp(1, 240);
            }
            if let Some(v) = prefs.silent_sync_interval_mins {
              s.silent_sync_interval_mins = v.clamp(1, 1440);
            }
            if let Some(v) = prefs.enable_protocol_transport {
              s.enable_protocol_transport = v;
            }
            if let Some(v) = prefs.reply_notification_enabled {
              s.reply_notification_enabled = v;
            }
            if let Some(v) = prefs.reply_sound_enabled {
              s.reply_sound_enabled = v;
            }
            if let Some(v) = prefs.reply_sound_preset {
              s.reply_sound_preset = v;
            }
            if let Some(v) = prefs.reply_sound_volume {
              s.reply_sound_volume = v.clamp(0, 100);
            }
            if let Some(v) = prefs.notify_only_when_background {
              s.notify_only_when_background = v;
            }
            if let Some(v) = prefs.ai_note_access_enabled {
              s.ai_note_access_enabled = v;
            }
            if let Some(v) = prefs.translation_engine.filter(|e| matches!(e.as_str(), "free" | "muse_side_chat" | "brain")) {
              s.translation_engine = v;
            }
            if let Some(v) = prefs.translation_target_lang.filter(|l| !l.trim().is_empty()) {
              s.translation_target_lang = v.trim().chars().take(24).collect();
            }
            if let Some(v) = prefs.translation_secondary_lang.filter(|l| !l.trim().is_empty()) {
              s.translation_secondary_lang = v.trim().chars().take(24).collect();
            }
            if !prefs.translation_muse_uuids.is_empty() {
              s.translation_muse_uuids = prefs
                .translation_muse_uuids
                .into_iter()
                .map(|x| x.trim().to_ascii_lowercase())
                .filter(|x| !x.is_empty())
                .collect();
            }
            restored_app_config = true;
          }
        }
      }

      let app_data_dir = locked.app_data_dir.clone();
      for acc in &locked.store.accounts {
        if !accepted_cookie_ts.contains_key(&(acc.provider_id.clone(), acc.uuid.clone())) {
          continue;
        }
        let key_str = format!("{}:{}", acc.provider_id.as_str(), acc.uuid);
        if acc.provider_id.is_dot() {
          if let Some(creds) = payload.dot_oauth_credentials.get(&key_str) {
            pending_dot_writes.push((
              AccountKey {
                provider_id: acc.provider_id.clone(),
                uuid: acc.uuid.clone(),
              },
              app_data_dir.join("profiles").join(&acc.uuid),
              creds.clone(),
            ));
          }
        }
        let Some(specs) = payload.account_cookies.get(&key_str) else {
          continue;
        };
        if specs.is_empty() {
          continue;
        }
        let Some(spec) = resolve_provider(&acc.provider_id) else {
          continue;
        };
        if !spec.info.enabled {
          continue;
        }
        let mut merged_specs = specs.clone();
        if acc.provider_id.is_cue() {
          let extracted_tok = specs
            .iter()
            .find(|c| {
              c.name.trim().eq_ignore_ascii_case("cue_session_id") && !c.value.trim().is_empty()
            })
            .or_else(|| {
              specs.iter().find(|c| {
                c.name.trim().eq_ignore_ascii_case("session_id") && !c.value.trim().is_empty()
              })
            })
            .map(|c| c.value.trim().to_string());
          if let Some(tok) = extracted_tok {
            for extra in crate::protocol_cue::build_cue_cookie_specs(&tok) {
              let already_has = merged_specs.iter().any(|existing| {
                existing.name == extra.name
                  && existing.domain.eq_ignore_ascii_case(&extra.domain)
                  && existing.path == extra.path
              });
              if !already_has {
                merged_specs.push(extra);
              }
            }
          }
        }
        let key = AccountKey {
          provider_id: acc.provider_id.clone(),
          uuid: acc.uuid.clone(),
        };
        pending_cookie_writes.push((
          key,
          spec,
          app_data_dir.join("profiles").join(&acc.uuid),
          merged_specs,
        ));
      }

      for key in &proxy_changed_keys {
        if let Some(acc) = locked
          .store
          .accounts
          .iter()
          .find(|a| a.provider_id == key.provider_id && a.uuid == key.uuid)
        {
          let eff = Self::resolve_account_effective_proxy(&locked.store, acc)
            .ok()
            .flatten();
          crate::protocol_client::evict_protocol_http_client(eff.as_ref());
        }
        #[cfg(desktop)]
        {
          locked.prewarm_failed.remove(key);
          if let Some(entry) = locked.warm_pool.remove(key) {
            Self::close_warm_entry(app, entry);
          }
        }
      }

      if let Err(error) = locked.persist() {
        locked.store = previous;
        crate::providers::sync_custom_providers(&locked.store.custom_providers);
        return Err(error);
      }
    }

    let has_any_proxy_pool = {
      let locked = self.inner.lock().await;
      !locked.store.proxy_pools.is_empty()
    };
    let proxy_sync_error =
      if merged_proxy_pools > 0 || !proxy_changed_keys.is_empty() || (include_proxy && has_any_proxy_pool) {
        self.sync_singbox_runtime(app).await.err()
      } else {
        None
      };

    let mut skipped_cookie_accounts = 0usize;
    let mut first_cookie_err: Option<String> = None;
    let mut refreshed_keys: Vec<AccountKey> = Vec::new();

    let mut cookie_ok_keys: HashSet<AccountKey> = HashSet::new();

    for (key, spec, profile_dir, specs) in pending_cookie_writes {
      let incoming_ts = accepted_cookie_ts
        .get(&(key.provider_id.clone(), key.uuid.clone()))
        .copied()
        .unwrap_or(0);
      let skip_due_to_newer_local_auth = {
        let locked = self.inner.lock().await;
        locked.store.accounts.iter().any(|a| {
          a.provider_id == key.provider_id
            && a.uuid == key.uuid
            && a.auth_state == AuthState::Authenticated
            && a.auth_updated_at_ms > 0
            && a.auth_updated_at_ms >= incoming_ts
        })
      };
      if skip_due_to_newer_local_auth {
        continue;
      }
      let Ok(url) = Url::parse(&spec.info.entry_url) else {
        skipped_cookie_accounts += 1;
        continue;
      };
      let proxy_raw = {
        let locked = self.inner.lock().await;
        locked
          .store
          .accounts
          .iter()
          .find(|a| a.provider_id == key.provider_id && a.uuid == key.uuid)
          .and_then(|acc| Self::resolve_account_effective_proxy(&locked.store, acc).ok().flatten())
          .and_then(|u| crate::proxy_bridge::resolve_local_http_proxy(&u).ok().or(Some(u)))
          .map(|u| u.to_string())
          .unwrap_or_default()
      };
      let mut clear_hosts = spec.cookie_hosts();
      if key.provider_id.is_muse() {
        let has_meta_cookie = specs.iter().any(|c| {
          let d = c.domain.trim().trim_start_matches('.').to_ascii_lowercase();
          d == "meta.com"
            || d.ends_with(".meta.com")
            || d == "meta.ai"
            || d.ends_with(".meta.ai")
        });
        if !has_meta_cookie {
          const PROTECTED_META_HOSTS: &[&str] = &[
            "meta.com",
            "meta.ai",
            "facebook.com",
            "fb.com",
            "instagram.com",
            "oculus.com",
          ];
          clear_hosts.retain(|h| {
            let norm = h.trim().trim_start_matches('.').to_ascii_lowercase();
            !PROTECTED_META_HOSTS
              .iter()
              .any(|p| norm == *p || norm.ends_with(&format!(".{p}")))
          });
        }
      }
      match self
        .write_imported_cookies_to_store(app, &key, &url, &proxy_raw, &profile_dir, &specs, &clear_hosts)
        .await
      {
        Ok(_) => {
          if let Ok(mut cache) = self.windows_protocol_cookie_cache.lock() {
            cache.remove(&key);
          }
          if !specs.is_empty() {
            let mut sc = self
              .sync_cookie_cache
              .lock()
              .unwrap_or_else(|e| e.into_inner());
            sc.insert(format!("{}:{}", key.provider_id.as_str(), key.uuid), specs.clone());
          }
          cookie_ok_keys.insert(key.clone());
          if !refreshed_keys.contains(&key) {
            refreshed_keys.push(key);
          }
        }
        Err(err) => {
          eprintln!(
            "[sync-cookie-import] failed {:?} {}: {}",
            key.provider_id, key.uuid, err
          );
          if first_cookie_err.is_none() {
            first_cookie_err = Some(err);
          }
          skipped_cookie_accounts += 1;
        }
      }
    }

    for (key, profile_dir, creds) in pending_dot_writes {
      match crate::protocol_dot::save_oauth_credentials(&profile_dir, &creds) {
        Ok(_) => {
          cookie_ok_keys.insert(key.clone());
          if !refreshed_keys.contains(&key) {
            refreshed_keys.push(key);
          }
        }
        Err(err) => {
          eprintln!("[sync-dot-oauth-import] failed {}: {}", key.uuid, err);
          if first_cookie_err.is_none() {
            first_cookie_err = Some(err);
          }
          if !cookie_ok_keys.contains(&key) {
            skipped_cookie_accounts += 1;
          }
        }
      }
    }
    let imported_cookie_accounts = cookie_ok_keys.len();

    let snap = {
      let mut locked = self.inner.lock().await;
      let sync_mark_ts = now_ms();
      locked
        .recent_synced_cookie_keys
        .retain(|_, ts| sync_mark_ts.saturating_sub(*ts) <= 60_000);
      for key in &refreshed_keys {
        locked.account_page_errors.remove(key);
        locked
          .recent_synced_cookie_keys
          .insert(key.clone(), sync_mark_ts);
        #[cfg(desktop)]
        {
          locked.prewarm_failed.remove(key);
          locked.cookie_checked_at.remove(key);
        }
        if let Some(target) = locked
          .store
          .accounts
          .iter_mut()
          .find(|a| a.provider_id == key.provider_id && a.uuid == key.uuid)
        {
          target.auth_state = if target.provider_id.is_custom() {
            AuthState::Authenticated
          } else {
            AuthState::Unknown
          };
          if let Some(&ts) = accepted_cookie_ts.get(&(key.provider_id.clone(), key.uuid.clone())) {
            if ts > target.auth_updated_at_ms {
              target.auth_updated_at_ms = ts;
            }
          }
          target.cookie_expires_at_ms = None;
          target.cookie_session_only = false;
        }
      }
      if restored_app_config {
        self.auto_approve.store(locked.store.settings.auto_approve, Ordering::SeqCst);
        self.ui_zoom_percent.store(locked.store.settings.ui_zoom_percent, Ordering::SeqCst);
        #[cfg(desktop)]
        crate::platform::set_prevent_sleep(locked.store.settings.prevent_sleep);
      }
      locked.persist_metadata()?;
      let mut notice = format!(
        "同步完成：新增 {} 个账号，更新 {} 个账号，写入 {} 个账号登录态",
        added_accounts, updated_accounts, imported_cookie_accounts
      );
      if restored_app_config {
        notice.push_str("，已恢复全量配置（大脑 / MCP / 网关 / 偏好）");
      }
      if merged_proxy_pools > 0 {
        notice.push_str(&format!("，合并 {} 个代理池", merged_proxy_pools));
      }
      if let Some(error) = proxy_sync_error {
        notice.push_str(&format!("，代理池启动失败（{error}）"));
      }
      if skipped_cookie_accounts > 0 {
        let reason = first_cookie_err.unwrap_or_else(|| "未知错误".to_string());
        notice.push_str(&format!(
          "，{} 个账号登录态写入失败（{}）",
          skipped_cookie_accounts, reason
        ));
      }
      locked.notice = Some(notice);
      Self::snapshot_from_locked(&locked)
    };

    self.emit_snapshot(app, &snap);

    #[cfg(desktop)]
    if restored_app_config {
      let (bridge_cfg, local_mcp_cfg, im_cfgs, gateway_enabled) = {
        let locked = self.inner.lock().await;
        (
          locked.store.settings.browser_bridge.clone(),
          locked.store.settings.local_mcp.clone(),
          locked.store.settings.im_channels.clone(),
          locked.store.settings.local_gateway.enabled,
        )
      };
      self
        .browser_bridge
        .sync_with_config(Arc::clone(self), app.clone(), bridge_cfg)
        .await;
      self
        .local_mcp
        .sync_with_config(app.clone(), Arc::clone(self), local_mcp_cfg)
        .await;
      self
        .im_channels
        .sync_channels(Arc::clone(self), app.clone(), im_cfgs);
      crate::extensions::sync_restored_local_gateway(
        app.clone(),
        Arc::clone(self),
        gateway_enabled,
      )
      .await;
    }

    for key in &refreshed_keys {
      if key.provider_id.is_cue() {
        let _ = self.refresh_cue_account_status(app, &key.uuid).await;
      } else if key.provider_id.is_xiaodou()
        || key.provider_id.is_dot()
        || key.provider_id.is_gemini()
        || key.provider_id.is_hark()
        || key.provider_id.is_muse()
      {
        let _ = self
          .refresh_lightweight_account_status(app, key.clone(), false)
          .await;
      }
    }

    #[cfg(desktop)]
    for key in &refreshed_keys {
      let should_reload = {
        let locked = self.inner.lock().await;
        locked
          .active_slot
          .as_ref()
          .is_some_and(|s| &s.account_key == key)
          || locked.warm_pool.contains_key(key)
      };
      if should_reload {
        let _ = self
          .reload_account(app, key.provider_id.as_str(), &key.uuid)
          .await;
      }
    }

    let final_snap = self.get_snapshot().await;

    Ok(ImportSyncBundleResponse {
      snapshot: final_snap,
      summary: crate::sync_bundle::SyncImportSummary {
        added_accounts,
        updated_accounts,
        imported_cookie_accounts,
        skipped_cookie_accounts,
        merged_groups,
        merged_external_agents,
        merged_proxy_pools,
        merged_mcp_servers,
        restored_app_config,
      },
    })
  }

  pub async fn export_sync_bundle(
    &self,
    app: &AppHandle,
    passphrase: String,
    include_proxy: bool,
    account_keys: Option<Vec<String>>,
    include_full_config: bool,
  ) -> Result<crate::sync_bundle::ExportSyncBundleResponse, String> {
    let (payload, cookie_account_count) = self
      .build_sync_bundle_payload(
        app,
        include_proxy,
        account_keys.as_deref(),
        true,
        include_full_config,
        true,
      )
      .await?;
    let account_count = payload.accounts.len();
    let bundle_json = Self::encrypt_sync_bundle_async(payload, passphrase.clone()).await?;
    if bundle_json.len() > crate::sync_bundle::MAX_SYNC_BODY_BYTES {
      return Err("加密备份超过 128 MB 导入上限，请分批选择账号导出".to_string());
    }
    let filename = format!("account-manager-sync-{}.maam", now_ms() / 1000);

    #[cfg(desktop)]
    let (saved_path, download_id) = {
      let base_dir = self
        .configured_download_directory()
        .or_else(|| app.path().download_dir().ok().filter(|p| p.is_dir()))
        .unwrap_or_else(|| app.path().app_data_dir().unwrap_or_else(|_| PathBuf::from(".")));
      if let Ok(dest) = Self::write_download_file(&base_dir, &filename, |output| {
        std::io::Write::write_all(output, bundle_json.as_bytes())
      }) {
        let id = self.download_counter.fetch_add(1, Ordering::SeqCst);
        self
          .recent_downloads
          .lock()
          .unwrap()
          .insert(id, dest.clone());
        (Some(dest.to_string_lossy().to_string()), Some(id))
      } else {
        (None, None)
      }
    };
    #[cfg(mobile)]
    let (saved_path, download_id) = (
      Some(
        Self::save_mobile_export(app, &filename, bundle_json.as_bytes(), "application/octet-stream")
          .await?,
      ),
      None,
    );

    Ok(crate::sync_bundle::ExportSyncBundleResponse {
      filename,
      saved_path,
      download_id,
      bundle_json,
      account_count,
      cookie_account_count,
    })
  }

  pub async fn import_sync_bundle(
    self: &Arc<Self>,
    app: &AppHandle,
    bundle_json: String,
    passphrase: String,
    include_proxy: bool,
    include_full_config: bool,
  ) -> Result<ImportSyncBundleResponse, String> {
    let payload = Self::decrypt_sync_bundle_async(bundle_json, passphrase).await?;
    self
      .apply_sync_bundle(app, payload, include_proxy, include_full_config)
      .await
  }

  pub async fn start_lan_sync_share(
    &self,
    app: &AppHandle,
    passphrase: Option<String>,
    include_proxy: bool,
    account_keys: Option<Vec<String>>,
    include_full_config: bool,
  ) -> Result<crate::sync_bundle::LanSyncShareInfo, String> {
    #[cfg(target_os = "android")]
    if !crate::platform::mobile::ensure_local_network_permission(app).await? {
      return Err("未授予本地网络权限，请在系统设置中允许叠号访问本地网络后重试".to_string());
    }
    let _ = self.stop_lan_sync_share(app).await;

    let pass = match passphrase.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
      Some(p) => crate::sync_bundle::validate_sync_passphrase(p)?,
      None => crate::sync_bundle::generate_lan_pin(),
    };

    let (payload, cookie_account_count) = self
      .build_sync_bundle_payload(
        app,
        include_proxy,
        account_keys.as_deref(),
        false,
        include_full_config,
        true,
      )
      .await?;
    let account_count = payload.accounts.len();
    let encrypted = Self::encrypt_sync_bundle_async(payload, pass.clone()).await?;
    let started = crate::sync_bundle::spawn_lan_sync_server(encrypted, pass.clone(), 3, 180).await?;

    {
      let mut locked = self.inner.lock().await;
      if let Some(prev) = locked.lan_sync_cancel.take() {
        let _ = prev.send(());
      }
      locked.lan_sync_cancel = Some(started.cancel_tx);
    }

    Ok(crate::sync_bundle::LanSyncShareInfo {
      mode: "lan".to_string(),
      relay_url: None,
      address: started.address,
      passphrase: pass,
      sync_uri: started.sync_uri,
      qr_svg: started.qr_svg,
      expires_at_ms: started.expires_at_ms,
      max_downloads: started.max_downloads,
      account_count,
      cookie_account_count,
    })
  }

  pub async fn start_relay_sync_share(
    &self,
    app: &AppHandle,
    relay_url: Option<String>,
    include_proxy: bool,
    account_keys: Option<Vec<String>>,
    include_full_config: bool,
  ) -> Result<crate::sync_bundle::LanSyncShareInfo, String> {
    let _ = self.stop_lan_sync_share(app).await;

    let base_url =
      crate::sync_bundle::normalize_relay_base_url(relay_url.as_deref().unwrap_or(""))?;
    let (payload, cookie_account_count) = self
      .build_sync_bundle_payload(
        app,
        include_proxy,
        account_keys.as_deref(),
        false,
        include_full_config,
        true,
      )
      .await?;
    let account_count = payload.accounts.len();
    let prepared = crate::sync_bundle::prepare_relay_drop(&payload, &base_url, 3, 180)?;
    crate::sync_bundle::upload_relay_drop(app, &base_url, prepared.upload_json).await?;

    {
      let mut locked = self.inner.lock().await;
      locked.active_relay_drop = Some(crate::sync_bundle::ActiveRelayDrop {
        relay_url: base_url.clone(),
        channel_id: prepared.channel_id.clone(),
        delete_token: prepared.delete_token,
      });
    }

    let host = url::Url::parse(&base_url)
      .ok()
      .and_then(|u| u.host_str().map(str::to_string))
      .unwrap_or_else(|| base_url.clone());

    Ok(crate::sync_bundle::LanSyncShareInfo {
      mode: "relay".to_string(),
      relay_url: Some(base_url),
      address: format!("{host} / {}", prepared.channel_id.chars().take(8).collect::<String>()),
      passphrase: "每次随机 256-bit 密钥（仅含于二维码）".to_string(),
      sync_uri: prepared.sync_uri,
      qr_svg: prepared.qr_svg,
      expires_at_ms: prepared.expires_at_ms,
      max_downloads: prepared.max_downloads,
      account_count,
      cookie_account_count,
    })
  }

  pub async fn stop_lan_sync_share(&self, app: &AppHandle) -> Result<(), String> {
    let relay_drop = {
      let mut locked = self.inner.lock().await;
      if let Some(cancel) = locked.lan_sync_cancel.take() {
        let _ = cancel.send(());
      }
      locked.active_relay_drop.take()
    };
    if let Some(drop) = relay_drop {
      let _ = crate::sync_bundle::delete_relay_drop(app, &drop).await;
    }
    Ok(())
  }

  pub async fn pull_lan_sync_share(
    self: &Arc<Self>,
    app: &AppHandle,
    address: String,
    passphrase: String,
    include_proxy: bool,
    include_full_config: bool,
  ) -> Result<ImportSyncBundleResponse, String> {
    if crate::sync_bundle::is_relay_sync_uri(&address) {
      let target = crate::sync_bundle::parse_relay_target(&address, &passphrase)?;
      let resp = crate::sync_bundle::fetch_relay_drop(app, &target).await?;
      let payload = crate::sync_bundle::decrypt_relay_drop(&resp, &target.key)?;
      return self
        .apply_sync_bundle(app, payload, include_proxy, include_full_config)
        .await;
    }
    let (ip, port, pass) = crate::sync_bundle::parse_lan_target(&address, &passphrase)?;
    #[cfg(target_os = "android")]
    if !crate::platform::mobile::ensure_local_network_permission(app).await? {
      return Err("未授予本地网络权限，请在系统设置中允许叠号访问本地网络后重试".to_string());
    }
    let encrypted = crate::sync_bundle::fetch_lan_sync_bundle(ip, port, &pass).await?;
    let payload = Self::decrypt_sync_bundle_async(encrypted, pass).await?;
    self
      .apply_sync_bundle(app, payload, include_proxy, include_full_config)
      .await
  }

  pub async fn scan_sync_qr_code(&self, app: &AppHandle) -> Result<ScanQrResult, String> {
    #[cfg(mobile)]
    {
      let res = platform::mobile::scan_qr_code(app).await?;
      Ok(ScanQrResult {
        content: res.content,
        cancelled: res.cancelled,
      })
    }
    #[cfg(not(mobile))]
    {
      let _ = app;
      Err("桌面端请使用加密备份文件或输入局域网同步地址".to_string())
    }
  }

  #[allow(clippy::too_many_arguments)]
  pub(super) async fn persist_cloud_sync_config(
    &self,
    app: &AppHandle,
    req_cfg: &crate::sync_bundle::CloudSyncRequestConfig,
    resolved_gist_id: Option<&str>,
    sync_passphrase: Option<&str>,
    exported_at_ms: Option<u64>,
    status_note: Option<&str>,
  ) -> Result<(), String> {
    let clean_file = crate::sync_bundle::normalize_cloud_filename(req_cfg.filename.as_deref());
    let clean_slot = crate::sync_bundle::normalize_cloud_slot_id(&req_cfg.slot_id)
      .unwrap_or_else(|_| "default".to_string());
    let snap = {
      let mut locked = self.inner.lock().await;
      let previous = locked.store.settings.webdav.clone();
      let mut next = previous.clone();
      next.provider = req_cfg.provider;
      next.url = req_cfg.url.trim().to_string();
      next.username = req_cfg.username.trim().to_string();
      next.password = req_cfg.password.clone();
      next.filename = clean_file;
      next.auth_header_name = req_cfg.auth_header_name.trim().to_string();
      next.auth_token = req_cfg.auth_token.trim().to_string();
      next.gist_id = resolved_gist_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| req_cfg.gist_id.trim())
        .to_string();
      next.slot_id = clean_slot;
      if let Some(pass) = sync_passphrase {
        if !pass.trim().is_empty() {
          next.sync_passphrase = pass.to_string();
        }
      }
      if let Some(ts) = exported_at_ms {
        next.last_sync_at_ms = now_ms();
        if ts > next.last_remote_exported_at_ms {
          next.last_remote_exported_at_ms = ts;
        }
      }
      if let Some(st) = status_note {
        next.last_sync_status = st.to_string();
      }
      locked.store.settings.webdav = next;
      if let Err(err) = locked.persist_metadata() {
        locked.store.settings.webdav = previous;
        return Err(err);
      }
      Self::snapshot_from_locked(&locked)
    };
    self.emit_snapshot(app, &snap);
    Ok(())
  }

  pub async fn test_cloud_sync(
    &self,
    app: &AppHandle,
    cfg: crate::sync_bundle::CloudSyncRequestConfig,
  ) -> Result<crate::sync_bundle::CloudSyncTestResult, String> {
    let res = crate::sync_bundle::test_cloud_sync_connection(app, &cfg).await?;
    let _ = self
      .persist_cloud_sync_config(
        app,
        &cfg,
        res.resolved_gist_id.as_deref(),
        None,
        None,
        Some("云端连接测试通过"),
      )
      .await;
    Ok(res)
  }

  pub async fn push_cloud_sync(
    &self,
    app: &AppHandle,
    cfg: crate::sync_bundle::CloudSyncRequestConfig,
    passphrase: String,
    include_proxy: bool,
    account_keys: Option<Vec<String>>,
    include_full_config: bool,
  ) -> Result<crate::sync_bundle::CloudSyncPushResult, String> {
    crate::sync_bundle::validate_cloud_sync_request_config(&cfg, false)?;
    let _ = crate::sync_bundle::validate_sync_passphrase(&passphrase)?;
    let _guard = self.webdav_sync_lock.lock().await;
    if cfg.provider == CloudSyncProvider::SelfHosted {
      self
        .ensure_self_hosted_media_blobs_uploaded(app, &cfg.url, &cfg.auth_token, &passphrase)
        .await;
    }
    let ver = self.store_mutation_version.load(Ordering::SeqCst);
    let (payload, cookie_account_count) = self
      .build_sync_bundle_payload(
        app,
        include_proxy,
        account_keys.as_deref(),
        false,
        include_full_config,
        true,
      )
      .await?;
    let exported_at = payload.exported_at_ms;
    let account_count = payload.accounts.len();
    let encrypted = Self::encrypt_sync_bundle_async(payload, passphrase.clone()).await?;
    let size_bytes = encrypted.len();
    let (remote_url, resolved_gist_id) =
      crate::sync_bundle::upload_cloud_sync_bundle(app, &cfg, encrypted).await?;
    crate::observability::record_feature("sync.push");
    self
      .last_pushed_mutation_version
      .store(ver, Ordering::SeqCst);
    self.reset_cloud_auto_push_backoff();
    let _ = self
      .persist_cloud_sync_config(
        app,
        &cfg,
        resolved_gist_id.as_deref(),
        Some(&passphrase),
        Some(exported_at),
        Some("已手动加密上传至云端"),
      )
      .await;
    Ok(crate::sync_bundle::CloudSyncPushResult {
      remote_url,
      resolved_gist_id,
      account_count,
      cookie_account_count,
      size_bytes,
    })
  }

  pub async fn pull_cloud_sync(
    self: &Arc<Self>,
    app: &AppHandle,
    cfg: crate::sync_bundle::CloudSyncRequestConfig,
    passphrase: String,
    include_proxy: bool,
    include_full_config: bool,
  ) -> Result<ImportSyncBundleResponse, String> {
    crate::sync_bundle::validate_cloud_sync_request_config(&cfg, true)?;
    let _ = crate::sync_bundle::validate_sync_passphrase(&passphrase)?;
    let _guard = self.webdav_sync_lock.lock().await;
    let encrypted = crate::sync_bundle::download_cloud_sync_bundle(app, &cfg).await?;
    let payload = Self::decrypt_sync_bundle_async(encrypted, passphrase.clone()).await?;
    crate::observability::record_feature("sync.pull");
    let exported_at = payload.exported_at_ms;
    let _ = self
      .persist_cloud_sync_config(
        app,
        &cfg,
        None,
        Some(&passphrase),
        Some(exported_at),
        Some("已从云端拉取并合并"),
      )
      .await;
    self
      .apply_sync_bundle(app, payload, include_proxy, include_full_config)
      .await
  }

  #[allow(clippy::too_many_arguments)]
  pub async fn update_cloud_sync_config(
    self: &Arc<Self>,
    app: &AppHandle,
    mut cfg: crate::sync_bundle::CloudSyncRequestConfig,
    sync_passphrase: &str,
    auto_sync_enabled: bool,
    auto_pull_on_startup: bool,
    auto_push_on_auth: bool,
    auto_pull_on_resume: bool,
    auto_push_interval_mins: u16,
    auto_include_proxy: bool,
    auto_include_full_config: Option<bool>,
  ) -> Result<ManagerSnapshot, String> {
    let official_acct = {
      let locked = self.inner.lock().await;
      let acct = &locked.store.cloud_account;
      let is_official = crate::self_hosted_sync::official_server_url()
        .is_some_and(|u| crate::self_hosted_sync::same_server_origin(&u, &acct.server_url));
      (acct.is_logged_in() && is_official).then(|| acct.clone())
    };
    if let Some(ref acct) = official_acct {
      if cfg.provider == CloudSyncProvider::SelfHosted
        && (cfg.auth_token.trim().is_empty()
          || cfg.url.trim().is_empty()
          || crate::self_hosted_sync::same_server_origin(&cfg.url, &acct.server_url))
      {
        cfg.url = acct.server_url.clone();
        cfg.username = acct.username.clone();
        cfg.auth_token = acct.access_token.clone();
      }
    }
    if auto_sync_enabled {
      crate::sync_bundle::validate_cloud_sync_request_config(&cfg, false)?;
      let _ = crate::sync_bundle::validate_sync_passphrase(sync_passphrase)?;
    }
    let clean_file = crate::sync_bundle::normalize_cloud_filename(cfg.filename.as_deref());
    let clean_slot = crate::sync_bundle::normalize_cloud_slot_id(&cfg.slot_id)
      .unwrap_or_else(|_| "default".to_string());
    let interval = auto_push_interval_mins.clamp(1, 1440);
    let (snap, next_cfg) = {
      let mut locked = self.inner.lock().await;
      let previous = locked.store.settings.webdav.clone();
      let mut next = previous.clone();
      next.provider = cfg.provider;
      next.url = cfg.url.trim().to_string();
      next.username = cfg.username.trim().to_string();
      next.password = cfg.password;
      next.filename = clean_file;
      next.auth_header_name = cfg.auth_header_name.trim().to_string();
      next.auth_token = cfg.auth_token.trim().to_string();
      next.gist_id = cfg.gist_id.trim().to_string();
      next.slot_id = clean_slot;
      if let Some(ref acct) = official_acct {
        if next.provider == CloudSyncProvider::SelfHosted
          && crate::self_hosted_sync::same_server_origin(&next.url, &acct.server_url)
          && !acct.device_id.trim().is_empty()
        {
          next.sync_device_id = acct.device_id.clone();
        }
      }
      next.sync_passphrase = sync_passphrase.to_string();
      next.auto_sync_enabled = auto_sync_enabled;
      next.auto_pull_on_startup = auto_pull_on_startup;
      next.auto_push_on_auth = auto_push_on_auth;
      next.auto_pull_on_resume = auto_pull_on_resume;
      next.auto_push_interval_mins = interval;
      next.auto_include_proxy = auto_include_proxy;
      if let Some(full) = auto_include_full_config {
        next.auto_include_full_config = full;
      }
      next.sync_realtime_enabled = cfg.sync_realtime_enabled;
      if (previous.provider == CloudSyncProvider::SelfHosted
        && next.provider != CloudSyncProvider::SelfHosted)
        || (next.provider == CloudSyncProvider::SelfHosted
          && (previous.url.trim() != next.url || previous.username.trim() != next.username))
      {
        next.sync_events_cursor = 0;
        locked.remote_hosts.clear();
      }
      next.last_sync_status = if auto_sync_enabled {
        format!("已开启自动同步（每 {interval} 分钟 / 登录变更即时触发）")
      } else {
        "自动同步已关闭".to_string()
      };
      locked.store.settings.webdav = next.clone();
      if let Err(err) = locked.persist_metadata() {
        locked.store.settings.webdav = previous;
        return Err(err);
      }
      (Self::snapshot_from_locked(&locked), next)
    };
    self.reset_cloud_auto_push_backoff();
    self
      .self_hosted_rt
      .sync_with_config(Arc::clone(self), app.clone(), next_cfg);
    let _ = snap;
    let updated_snap = self.get_snapshot().await;
    self.emit_snapshot(app, &updated_snap);
    Ok(updated_snap)
  }

  #[allow(clippy::too_many_arguments)]
  pub async fn export_cloud_sync_config_qr(
    &self,
    cfg: crate::sync_bundle::CloudSyncRequestConfig,
    sync_passphrase: String,
    auto_sync_enabled: bool,
    auto_pull_on_startup: bool,
    auto_push_on_auth: bool,
    auto_pull_on_resume: bool,
    auto_push_interval_mins: u16,
    auto_include_proxy: bool,
  ) -> Result<crate::sync_bundle::CloudSyncConfigQrResult, String> {
    let payload = crate::sync_bundle::CloudSyncSharePayload {
      v: 1,
      provider: cfg.provider,
      url: cfg.url.trim().to_string(),
      username: cfg.username.trim().to_string(),
      password: cfg.password,
      filename: crate::sync_bundle::normalize_cloud_filename(cfg.filename.as_deref()),
      auth_header_name: cfg.auth_header_name.trim().to_string(),
      auth_token: cfg.auth_token.trim().to_string(),
      gist_id: cfg.gist_id.trim().to_string(),
      slot_id: crate::sync_bundle::normalize_cloud_slot_id(&cfg.slot_id)?,
      sync_passphrase,
      auto_sync_enabled,
      auto_pull_on_startup,
      auto_push_on_auth,
      auto_pull_on_resume,
      auto_push_interval_mins: auto_push_interval_mins.clamp(1, 1440),
      auto_include_proxy,
      sync_realtime_enabled: cfg.sync_realtime_enabled,
    };
    crate::sync_bundle::encode_cloud_sync_config_uri(&payload)
  }

  pub async fn import_cloud_sync_config_uri(
    self: &Arc<Self>,
    app: &AppHandle,
    raw_uri: String,
    pull_now: bool,
  ) -> Result<ManagerSnapshot, String> {
    let payload = crate::sync_bundle::decode_cloud_sync_config_uri(&raw_uri)?;
    let req_cfg = crate::sync_bundle::CloudSyncRequestConfig {
      provider: payload.provider,
      url: payload.url,
      username: payload.username,
      password: payload.password,
      filename: Some(payload.filename),
      auth_header_name: payload.auth_header_name,
      auth_token: payload.auth_token,
      gist_id: payload.gist_id,
      slot_id: payload.slot_id,
      sync_realtime_enabled: payload.sync_realtime_enabled,
    };
    let snap = self
      .update_cloud_sync_config(
        app,
        req_cfg.clone(),
        &payload.sync_passphrase,
        payload.auto_sync_enabled,
        payload.auto_pull_on_startup,
        payload.auto_push_on_auth,
        payload.auto_pull_on_resume,
        payload.auto_push_interval_mins,
        payload.auto_include_proxy,
        None,
      )
      .await?;

    if pull_now
      && crate::sync_bundle::validate_cloud_sync_request_config(&req_cfg, true).is_ok()
    {
      let auto_full = {
        let locked = self.inner.lock().await;
        locked.store.settings.webdav.auto_include_full_config
      };
      match self
        .pull_cloud_sync(
          app,
          req_cfg,
          payload.sync_passphrase,
          payload.auto_include_proxy,
          auto_full,
        )
        .await
      {
        Ok(res) => return Ok(res.snapshot),
        Err(err) if err.contains("404") || err.contains("尚无") => return Ok(snap),
        Err(err) => return Err(err),
      }
    }
    Ok(snap)
  }

  pub async fn test_webdav_sync(
    &self,
    app: &AppHandle,
    url: String,
    username: String,
    password: String,
    filename: Option<String>,
  ) -> Result<crate::sync_bundle::WebDavTestResult, String> {
    let res = crate::sync_bundle::test_webdav_connection(
      app,
      &url,
      &username,
      &password,
      filename.as_deref(),
    )
    .await?;
    let cfg = crate::sync_bundle::CloudSyncRequestConfig {
      provider: CloudSyncProvider::Webdav,
      url,
      username,
      password,
      filename,
      auth_header_name: String::new(),
      auth_token: String::new(),
      gist_id: String::new(),
      slot_id: "default".to_string(),
      sync_realtime_enabled: false,
    };
    let _ = self
      .persist_cloud_sync_config(app, &cfg, None, None, None, Some("WebDAV 连接测试通过"))
      .await;
    Ok(res)
  }

  #[allow(clippy::too_many_arguments)]
  pub async fn push_webdav_sync(
    &self,
    app: &AppHandle,
    url: String,
    username: String,
    password: String,
    filename: Option<String>,
    passphrase: String,
    include_proxy: bool,
    account_keys: Option<Vec<String>>,
    include_full_config: bool,
  ) -> Result<crate::sync_bundle::WebDavPushResult, String> {
    let cfg = crate::sync_bundle::CloudSyncRequestConfig {
      provider: CloudSyncProvider::Webdav,
      url,
      username,
      password,
      filename,
      auth_header_name: String::new(),
      auth_token: String::new(),
      gist_id: String::new(),
      slot_id: "default".to_string(),
      sync_realtime_enabled: false,
    };
    let res = self
      .push_cloud_sync(app, cfg, passphrase, include_proxy, account_keys, include_full_config)
      .await?;
    Ok(crate::sync_bundle::WebDavPushResult {
      remote_url: res.remote_url,
      account_count: res.account_count,
      cookie_account_count: res.cookie_account_count,
      size_bytes: res.size_bytes,
    })
  }

  #[allow(clippy::too_many_arguments)]
  pub async fn pull_webdav_sync(
    self: &Arc<Self>,
    app: &AppHandle,
    url: String,
    username: String,
    password: String,
    filename: Option<String>,
    passphrase: String,
    include_proxy: bool,
    include_full_config: bool,
  ) -> Result<ImportSyncBundleResponse, String> {
    let cfg = crate::sync_bundle::CloudSyncRequestConfig {
      provider: CloudSyncProvider::Webdav,
      url,
      username,
      password,
      filename,
      auth_header_name: String::new(),
      auth_token: String::new(),
      gist_id: String::new(),
      slot_id: "default".to_string(),
      sync_realtime_enabled: false,
    };
    self
      .pull_cloud_sync(app, cfg, passphrase, include_proxy, include_full_config)
      .await
  }

  #[allow(clippy::too_many_arguments)]
  pub async fn update_webdav_auto_sync(
    self: &Arc<Self>,
    app: &AppHandle,
    url: &str,
    username: &str,
    password: &str,
    filename: Option<&str>,
    sync_passphrase: &str,
    auto_sync_enabled: bool,
    auto_pull_on_startup: bool,
    auto_push_interval_mins: u16,
    auto_include_proxy: bool,
    auto_include_full_config: Option<bool>,
  ) -> Result<ManagerSnapshot, String> {
    let (push_on_auth, pull_on_resume) = {
      let locked = self.inner.lock().await;
      (
        locked.store.settings.webdav.auto_push_on_auth,
        locked.store.settings.webdav.auto_pull_on_resume,
      )
    };
    let cfg = crate::sync_bundle::CloudSyncRequestConfig {
      provider: CloudSyncProvider::Webdav,
      url: url.to_string(),
      username: username.to_string(),
      password: password.to_string(),
      filename: filename.map(ToString::to_string),
      auth_header_name: String::new(),
      auth_token: String::new(),
      gist_id: String::new(),
      slot_id: "default".to_string(),
      sync_realtime_enabled: false,
    };
    self
      .update_cloud_sync_config(
        app,
        cfg,
        sync_passphrase,
        auto_sync_enabled,
        auto_pull_on_startup,
        push_on_auth,
        pull_on_resume,
        auto_push_interval_mins,
        auto_include_proxy,
        auto_include_full_config,
      )
      .await
  }

  async fn encrypt_sync_bundle_async(
    payload: crate::sync_bundle::SyncBundlePayload,
    passphrase: String,
  ) -> Result<String, String> {
    tokio::task::spawn_blocking(move || crate::sync_bundle::encrypt_sync_bundle(&payload, &passphrase))
      .await
      .map_err(|e| format!("加密任务中断: {e}"))?
  }

  async fn decrypt_sync_bundle_async(
    bundle_json: String,
    passphrase: String,
  ) -> Result<crate::sync_bundle::SyncBundlePayload, String> {
    tokio::task::spawn_blocking(move || crate::sync_bundle::decrypt_sync_bundle(&bundle_json, &passphrase))
      .await
      .map_err(|e| format!("解密任务中断: {e}"))?
  }

  pub(super) async fn update_webdav_sync_meta(
    &self,
    app: &AppHandle,
    sync_at_ms: Option<u64>,
    remote_exported_at_ms: Option<u64>,
    status: String,
    resolved_gist_id: Option<&str>,
  ) {
    let snap_opt = {
      let mut locked = self.inner.lock().await;
      let w = &mut locked.store.settings.webdav;
      let gist_changed = resolved_gist_id
        .map(str::trim)
        .is_some_and(|gid| !gid.is_empty() && w.gist_id != gid);
      let remote_ts_changed =
        remote_exported_at_ms.is_some_and(|rts| rts > w.last_remote_exported_at_ms);
      let changed = sync_at_ms.is_some()
        || remote_ts_changed
        || gist_changed
        || w.last_sync_status != status;
      if !changed {
        None
      } else {
        if let Some(ts) = sync_at_ms {
          w.last_sync_at_ms = ts;
        }
        if let Some(rts) = remote_exported_at_ms {
          if rts > w.last_remote_exported_at_ms {
            w.last_remote_exported_at_ms = rts;
          }
        }
        if let Some(gid) = resolved_gist_id.map(str::trim).filter(|s| !s.is_empty()) {
          w.gist_id = gid.to_string();
        }
        w.last_sync_status = status;
        if locked.persist_metadata().is_ok() {
          Some(Self::snapshot_from_locked(&locked))
        } else {
          None
        }
      }
    };
    if let Some(snap) = snap_opt {
      self.emit_snapshot(app, &snap);
    }
  }

  pub(crate) fn schedule_auth_cloud_push(self: &Arc<Self>, app: &AppHandle) {
    let seq = self.auth_sync_push_seq.fetch_add(1, Ordering::SeqCst) + 1;
    let mgr = Arc::clone(self);
    let app_handle = app.clone();
    tauri::async_runtime::spawn(async move {
      tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
      if mgr.auth_sync_push_seq.load(Ordering::SeqCst) != seq {
        return;
      }
      let enabled = {
        let locked = mgr.inner.lock().await;
        locked.conflicts.is_empty()
          && locked.store.settings.webdav.auto_sync_enabled
          && locked.store.settings.webdav.auto_push_on_auth
      };
      if enabled {
        let _ = mgr
          .run_cloud_auto_push(&app_handle, CloudAutoPushTrigger::Immediate)
          .await;
      }
    });
  }

  pub(crate) fn trigger_cloud_pull_on_resume(
    self: &Arc<Self>,
    app: &AppHandle,
    cooldown_ms: u64,
  ) {
    let now = now_ms();
    let prev_ev = self.last_events_resume_pull_ms.load(Ordering::SeqCst);
    let should_pull_events = now.saturating_sub(prev_ev) >= 3_000
      && self
        .last_events_resume_pull_ms
        .compare_exchange(prev_ev, now, Ordering::SeqCst, Ordering::SeqCst)
        .is_ok();
    if should_pull_events {
      let mgr = Arc::clone(self);
      let app_handle = app.clone();
      tauri::async_runtime::spawn(async move {
        let cfg = {
          let locked = mgr.inner.lock().await;
          if !locked.conflicts.is_empty() {
            return;
          }
          locked.store.settings.webdav.clone()
        };
        let is_self_hosted_ready = cfg.provider == CloudSyncProvider::SelfHosted
          && !cfg.url.trim().is_empty()
          && !cfg.auth_token.trim().is_empty()
          && cfg.sync_passphrase.trim().chars().count() >= 4;
        if !is_self_hosted_ready {
          return;
        }
        let _ = mgr.self_hosted_sync_pull_events_internal(&app_handle).await;
        let rt_status = mgr.self_hosted_rt.status();
        if cfg.auto_sync_enabled && cfg.sync_realtime_enabled && !rt_status.connected && !rt_status.connecting {
          mgr.self_hosted_rt.sync_with_config(Arc::clone(&mgr), app_handle, cfg);
        }
      });
    }

    let prev = self.last_resume_pull_ms.load(Ordering::SeqCst);
    if now > prev && now - prev < cooldown_ms {
      return;
    }
    if self
      .last_resume_pull_ms
      .compare_exchange(prev, now, Ordering::SeqCst, Ordering::SeqCst)
      .is_err()
    {
      return;
    }
    let mgr = Arc::clone(self);
    let app_handle = app.clone();
    tauri::async_runtime::spawn(async move {
      let enabled = {
        let locked = mgr.inner.lock().await;
        locked.conflicts.is_empty()
          && locked.store.settings.webdav.auto_sync_enabled
          && locked.store.settings.webdav.auto_pull_on_resume
      };
      if enabled {
        mgr.run_cloud_auto_pull(&app_handle, false).await;
      }
    });
  }

  pub(crate) async fn run_cloud_auto_pull(self: &Arc<Self>, app: &AppHandle, is_startup: bool) -> bool {
    let cfg = {
      let locked = self.inner.lock().await;
      if !locked.conflicts.is_empty() {
        return false;
      }
      locked.store.settings.webdav.clone()
    };
    if !cfg.auto_sync_enabled || cfg.sync_passphrase.trim().len() < 4 {
      return false;
    }
    if is_startup && !cfg.auto_pull_on_startup {
      return false;
    }
    if !is_startup
      && !cfg.auto_pull_on_resume
      && !(cfg.provider == CloudSyncProvider::SelfHosted && cfg.sync_realtime_enabled)
    {
      return false;
    }
    let req_cfg = crate::sync_bundle::CloudSyncRequestConfig::from_webdav_config(&cfg);
    if crate::sync_bundle::validate_cloud_sync_request_config(&req_cfg, true).is_err() {
      return false;
    }
    let prefix = if is_startup { "启动" } else { "恢复" };
    let _guard = self.webdav_sync_lock.lock().await;
    let encrypted = match crate::sync_bundle::download_cloud_sync_bundle(app, &req_cfg).await {
      Ok(data) => data,
      Err(err) => {
        if err.contains("404") || err.contains("尚无") || err.contains("不存在") {
          self
            .update_webdav_sync_meta(
              app,
              None,
              None,
              "云端尚无备份，变更后将自动创建".to_string(),
              None,
            )
            .await;
          return true;
        } else {
          self
            .update_webdav_sync_meta(
              app,
              None,
              None,
              format!("{prefix}自动拉取跳过：{err}"),
              None,
            )
            .await;
          return false;
        }
      }
    };
    let payload = match Self::decrypt_sync_bundle_async(encrypted, cfg.sync_passphrase.clone()).await {
      Ok(p) => p,
      Err(err) => {
        self
          .update_webdav_sync_meta(app, None, None, format!("自动解密失败：{err}"), None)
          .await;
        return false;
      }
    };
    let remote_ts = payload.exported_at_ms;
    if remote_ts <= cfg.last_remote_exported_at_ms {
      self
        .update_webdav_sync_meta(
          app,
          Some(now_ms()),
          None,
          format!("{prefix}检查：本地已是最新"),
          None,
        )
        .await;
      return true;
    }
    match self
      .apply_sync_bundle(
        app,
        payload,
        cfg.auto_include_proxy,
        cfg.auto_include_full_config,
      )
      .await
    {
      Ok(res) => {
        let mut locked = self.inner.lock().await;
        locked.notice = None;
        drop(locked);
        self
          .update_webdav_sync_meta(
            app,
            Some(now_ms()),
            Some(remote_ts),
            format!(
              "{prefix}已自动合并（新增 {} / 更新 {} 账号 / 同步 {} 登录态）",
              res.summary.added_accounts,
              res.summary.updated_accounts,
              res.summary.imported_cookie_accounts
            ),
            None,
          )
          .await;
        true
      }
      Err(err) => {
        self
          .update_webdav_sync_meta(
            app,
            None,
            None,
            format!("{prefix}自动合并失败：{err}"),
            None,
          )
          .await;
        false
      }
    }
  }

  pub(super) async fn run_cloud_auto_push(
    self: &Arc<Self>,
    app: &AppHandle,
    trigger: CloudAutoPushTrigger,
  ) -> CloudAutoPushOutcome {
    let cur_ver = self.store_mutation_version.load(Ordering::SeqCst);
    let pushed_ver = self.last_pushed_mutation_version.load(Ordering::SeqCst);
    if trigger != CloudAutoPushTrigger::Immediate && (cur_ver == 0 || cur_ver == pushed_ver) {
      return CloudAutoPushOutcome::Skipped;
    }
    let cfg = {
      let locked = self.inner.lock().await;
      if !locked.conflicts.is_empty() {
        return CloudAutoPushOutcome::Skipped;
      }
      locked.store.settings.webdav.clone()
    };
    if !cfg.auto_sync_enabled || cfg.sync_passphrase.trim().len() < 4 {
      return CloudAutoPushOutcome::Skipped;
    }
    let req_cfg = crate::sync_bundle::CloudSyncRequestConfig::from_webdav_config(&cfg);
    if crate::sync_bundle::validate_cloud_sync_request_config(&req_cfg, false).is_err() {
      return CloudAutoPushOutcome::Skipped;
    }
    if trigger == CloudAutoPushTrigger::Periodic {
      let interval_ms = u64::from(cfg.auto_push_interval_mins.max(1)) * 60_000;
      let now = now_ms();
      if cfg.last_sync_at_ms > 0 && now.saturating_sub(cfg.last_sync_at_ms) < interval_ms {
        return CloudAutoPushOutcome::Skipped;
      }
    }

    {
      let now = std::time::Instant::now();
      let mut st = self
        .cloud_push_state
        .lock()
        .unwrap_or_else(|e| e.into_inner());
      if st.fatal_passphrase.as_deref() == Some(cfg.sync_passphrase.as_str()) {
        return CloudAutoPushOutcome::Skipped;
      } else if st.fatal_passphrase.is_some() {
        st.fatal_passphrase = None;
        st.consecutive_failures = 0;
        st.next_retry_at = None;
      }
      if st.next_retry_at.is_some_and(|t| now < t) {
        return CloudAutoPushOutcome::Skipped;
      }
      match trigger {
        CloudAutoPushTrigger::Dirty => {
          if st
            .last_push_at
            .is_some_and(|t| now.duration_since(t) < std::time::Duration::from_secs(45))
          {
            return CloudAutoPushOutcome::Skipped;
          }
        }
        CloudAutoPushTrigger::Immediate => {
          if st
            .last_push_at
            .is_some_and(|t| now.duration_since(t) < std::time::Duration::from_secs(5))
          {
            return CloudAutoPushOutcome::Skipped;
          }
        }
        CloudAutoPushTrigger::Periodic => {}
      }
    }

    if trigger == CloudAutoPushTrigger::Dirty {
      tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }

    let _guard = self.webdav_sync_lock.lock().await;
    let record_outcome = |outcome: &CloudAutoPushOutcome| {
      const BACKOFF_STEPS_SECS: [u64; 5] = [30, 60, 120, 300, 600];
      let mut st = self
        .cloud_push_state
        .lock()
        .unwrap_or_else(|e| e.into_inner());
      let now = std::time::Instant::now();
      st.last_push_at = Some(now);
      match outcome {
        CloudAutoPushOutcome::Succeeded => {
          st.consecutive_failures = 0;
          st.next_retry_at = None;
          st.fatal_passphrase = None;
        }
        CloudAutoPushOutcome::RetryableError => {
          let idx = (st.consecutive_failures as usize).min(BACKOFF_STEPS_SECS.len() - 1);
          let delay = std::time::Duration::from_secs(BACKOFF_STEPS_SECS[idx]);
          st.consecutive_failures = st.consecutive_failures.saturating_add(1);
          st.next_retry_at = Some(now + delay);
        }
        CloudAutoPushOutcome::FatalPassphrase(p) => {
          st.fatal_passphrase = Some(p.clone());
          st.next_retry_at = None;
        }
        CloudAutoPushOutcome::Skipped => {}
      }
    };

    let mut remote_ts_seen = cfg.last_remote_exported_at_ms;
    let mut remote_cookies_fallback: std::collections::BTreeMap<
      String,
      Vec<platform::ImportedCookieSpec>,
    > = std::collections::BTreeMap::new();
    // 先检查云端是否有更新版本，若有则先按时间戳增量合并防覆盖，并保留云端已有有效 Cookie 防冷账号丢失登录态
    if crate::sync_bundle::validate_cloud_sync_request_config(&req_cfg, true).is_ok() {
      match crate::sync_bundle::download_cloud_sync_bundle(app, &req_cfg).await {
        Ok(encrypted_remote) => {
          if !encrypted_remote.trim().is_empty() {
            match Self::decrypt_sync_bundle_async(encrypted_remote, cfg.sync_passphrase.clone()).await {
              Ok(remote_payload) => {
                remote_cookies_fallback = remote_payload.account_cookies.clone();
                if remote_payload.exported_at_ms > remote_ts_seen {
                  remote_ts_seen = remote_payload.exported_at_ms;
                  if self
                    .apply_sync_bundle(
                      app,
                      remote_payload,
                      cfg.auto_include_proxy,
                      cfg.auto_include_full_config,
                    )
                    .await
                    .is_ok()
                  {
                    let mut locked = self.inner.lock().await;
                    locked.notice = None;
                  }
                }
              }
              Err(dec_err) => {
                let msg = format!("云端备份解密失败，已暂停自动上传防覆盖：{dec_err}");
                let snap_opt = {
                  let mut locked = self.inner.lock().await;
                  if locked.store.settings.webdav.last_sync_status != msg {
                    locked.store.settings.webdav.last_sync_status = msg;
                    let _ = locked.persist_metadata();
                    Some(Self::snapshot_from_locked(&locked))
                  } else {
                    None
                  }
                };
                if let Some(snap) = snap_opt {
                  self.emit_snapshot(app, &snap);
                }
                let outcome = CloudAutoPushOutcome::FatalPassphrase(cfg.sync_passphrase.clone());
                record_outcome(&outcome);
                return outcome;
              }
            }
          }
        }
        Err(err) => {
          if !(err.contains("404") || err.contains("尚无") || err.contains("不存在")) {
            self
              .update_webdav_sync_meta(
                app,
                None,
                Some(remote_ts_seen),
                format!("自动同步前检查云端失败：{err}"),
                None,
              )
              .await;
            let outcome = CloudAutoPushOutcome::RetryableError;
            record_outcome(&outcome);
            return outcome;
          }
        }
      }
    }

    if cfg.provider == CloudSyncProvider::SelfHosted {
      self
        .ensure_self_hosted_media_blobs_uploaded(
          app,
          &cfg.url,
          &cfg.auth_token,
          &cfg.sync_passphrase,
        )
        .await;
    }
    let target_ver = self.store_mutation_version.load(Ordering::SeqCst);
    let (mut payload, _) = match self
      .build_sync_bundle_payload(
        app,
        cfg.auto_include_proxy,
        None,
        false,
        cfg.auto_include_full_config,
        false,
      )
      .await
    {
      Ok(v) => v,
      Err(err) => {
        self
          .update_webdav_sync_meta(
            app,
            None,
            Some(remote_ts_seen),
            format!("自动同步打包失败：{err}"),
            None,
          )
          .await;
        let outcome = CloudAutoPushOutcome::RetryableError;
        record_outcome(&outcome);
        return outcome;
      }
    };

    #[cfg(windows)]
    let mut cold_fill_budget: usize = 1;
    for acc in &payload.accounts {
      if acc.auth_state == AuthState::LoggedOut {
        continue;
      }
      let key_str = format!("{}:{}", acc.provider_id.as_str(), acc.uuid);
      if payload
        .account_cookies
        .get(&key_str)
        .is_some_and(|list| !list.is_empty())
      {
        continue;
      }
      let cached = {
        let cache = self
          .sync_cookie_cache
          .lock()
          .unwrap_or_else(|e| e.into_inner());
        cache.get(&key_str).filter(|list| !list.is_empty()).cloned()
      };
      if let Some(specs) = cached {
        payload.account_cookies.insert(key_str, specs);
        continue;
      }
      if let Some(specs) = remote_cookies_fallback
        .get(&key_str)
        .filter(|list| !list.is_empty())
        .cloned()
      {
        {
          let mut cache = self
            .sync_cookie_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
          cache.insert(key_str.clone(), specs.clone());
        }
        payload.account_cookies.insert(key_str, specs);
        continue;
      }
      #[cfg(windows)]
      if cold_fill_budget > 0 {
        if let Some(spec) = resolve_provider(&acc.provider_id) {
          if spec.info.enabled {
            cold_fill_budget -= 1;
            let key = AccountKey {
              provider_id: acc.provider_id.clone(),
              uuid: acc.uuid.clone(),
            };
            if let Ok(specs) = self
              .read_windows_cookie_specs_for_hosts_with_spawn(app, &key, spec.cookie_hosts(), true)
              .await
            {
              if !specs.is_empty() {
                {
                  let mut cache = self
                    .sync_cookie_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                  cache.insert(key_str.clone(), specs.clone());
                }
                payload.account_cookies.insert(key_str, specs);
              }
            }
          }
        }
      }
    }

    let new_exported_at = payload.exported_at_ms;
    let encrypted = match Self::encrypt_sync_bundle_async(payload, cfg.sync_passphrase.clone()).await {
      Ok(b) => b,
      Err(err) => {
        self
          .update_webdav_sync_meta(
            app,
            None,
            Some(remote_ts_seen),
            format!("自动加密失败：{err}"),
            None,
          )
          .await;
        let outcome = CloudAutoPushOutcome::RetryableError;
        record_outcome(&outcome);
        return outcome;
      }
    };
    match crate::sync_bundle::upload_cloud_sync_bundle(app, &req_cfg, encrypted).await {
      Ok((_, resolved_gist_id)) => {
        self
          .last_pushed_mutation_version
          .store(target_ver, Ordering::SeqCst);
        let status_label = if trigger == CloudAutoPushTrigger::Immediate {
          "登录态变更已自动同步至云端".to_string()
        } else {
          "自动静默同步完成".to_string()
        };
        self
          .update_webdav_sync_meta(
            app,
            Some(now_ms()),
            Some(new_exported_at.max(remote_ts_seen)),
            status_label,
            resolved_gist_id.as_deref(),
          )
          .await;
        let outcome = CloudAutoPushOutcome::Succeeded;
        record_outcome(&outcome);
        outcome
      }
      Err(err) => {
        self
          .update_webdav_sync_meta(
            app,
            None,
            Some(remote_ts_seen),
            format!("自动上传失败：{err}"),
            None,
          )
          .await;
        let outcome = CloudAutoPushOutcome::RetryableError;
        record_outcome(&outcome);
        outcome
      }
    }
  }

  pub(super) fn group_metadata_event_payload(
    g: &GroupChatRecord,
  ) -> crate::self_hosted_sync::SyncEventPayload {
    let mut slim = g.clone();
    slim.messages.clear();
    crate::self_hosted_sync::SyncEventPayload::GroupUpsert { group: slim }
  }

  pub(super) fn sanitize_sync_message_for_event(msg: &GroupChatMessage) -> GroupChatMessage {
    let mut out = msg.clone();
    for m in &mut out.media {
      if m.url.starts_with("data:") && m.url.len() > 128 * 1024 {
        m.url.clear();
      }
    }
    out
  }

  pub(super) fn merge_message_media_sync_blobs(
    existing: &mut GroupChatMessage,
    incoming: &GroupChatMessage,
  ) -> bool {
    if incoming.media.is_empty() {
      return false;
    }
    if existing.media.is_empty() {
      existing.media = incoming.media.clone();
      return true;
    }
    let mut changed = false;
    for inc in &incoming.media {
      let Some(ref sha) = inc.sync_blob_sha256 else {
        continue;
      };
      if let Some(target) = existing.media.iter_mut().find(|em| {
        em.sync_blob_sha256.is_none()
          && ((em.local_path.is_some() && em.local_path == inc.local_path)
            || (!em.url.is_empty() && em.url == inc.url)
            || (em.name.is_some() && em.name == inc.name && em.kind == inc.kind))
      }) {
        target.sync_blob_sha256 = Some(sha.clone());
        changed = true;
      }
    }
    changed
  }

  pub(super) async fn ensure_self_hosted_media_blobs_uploaded(
    &self,
    app: &AppHandle,
    url: &str,
    token: &str,
    passphrase: &str,
  ) {
    if url.trim().is_empty()
      || token.trim().is_empty()
      || passphrase.trim().chars().count() < 4
    {
      return;
    }
    let (app_data_dir, pending_files) = {
      let locked = self.inner.lock().await;
      let mut names = Vec::<String>::new();
      let mut seen = HashSet::<String>::new();
      let mut collect_msgs = |msgs: &[GroupChatMessage]| {
        for msg in msgs {
          for m in &msg.media {
            if m.sync_blob_sha256.is_some() {
              continue;
            }
            if let Some(ref lp) = m.local_path {
              if let Ok(safe) = Self::validate_media_cache_filename(lp) {
                let s = safe.to_string();
                if seen.insert(s.clone()) {
                  names.push(s);
                }
              }
            }
          }
        }
      };
      for grp in &locked.store.group_chats {
        collect_msgs(&grp.messages);
      }
      for dc in &locked.store.cue_direct_chats {
        collect_msgs(&dc.messages);
        for topic in &dc.archived_topics {
          collect_msgs(&topic.messages);
        }
      }
      (locked.app_data_dir.clone(), names)
    };
    if pending_files.is_empty() {
      return;
    }
    let mut uploaded = HashMap::<String, String>::new();
    let cache_dir = app_data_dir.join("media_cache");
    for fname in pending_files {
      let path = cache_dir.join(&fname);
      let Ok(meta) = std::fs::metadata(&path) else {
        continue;
      };
      if meta.len() == 0 || meta.len() > crate::sync_bundle::MAX_SYNC_BLOB_RAW_BYTES as u64 {
        continue;
      }
      let Ok(bytes) = tokio::fs::read(&path).await else {
        continue;
      };
      if let Ok(sha) = crate::self_hosted_sync::upload_encrypted_blob(
        app,
        url,
        token,
        passphrase,
        &bytes,
      )
      .await
      {
        uploaded.insert(fname, sha);
      }
    }
    if uploaded.is_empty() {
      return;
    }
    let mut locked = self.inner.lock().await;
    let mut changed = false;
    let apply_msgs = |msgs: &mut [GroupChatMessage], changed_flag: &mut bool| {
      for msg in msgs {
        for m in &mut msg.media {
          if m.sync_blob_sha256.is_none() {
            if let Some(ref lp) = m.local_path {
              if let Some(sha) = uploaded.get(lp.trim()) {
                m.sync_blob_sha256 = Some(sha.clone());
                *changed_flag = true;
              }
            }
          }
        }
      }
    };
    for grp in &mut locked.store.group_chats {
      apply_msgs(&mut grp.messages, &mut changed);
    }
    for dc in &mut locked.store.cue_direct_chats {
      apply_msgs(&mut dc.messages, &mut changed);
      for topic in &mut dc.archived_topics {
        apply_msgs(&mut topic.messages, &mut changed);
      }
    }
    if changed {
      locked.persist_or_notify(MessageWrites::All);
    }
  }

  pub(crate) fn spawn_self_hosted_event_push(
    app: &AppHandle,
    cfg: &crate::storage::WebDavConfig,
    rt: &Arc<crate::self_hosted_sync::SelfHostedRealtimeRuntime>,
    kind: &'static str,
    entity_id: String,
    payload: crate::self_hosted_sync::SyncEventPayload,
  ) {
    Self::spawn_self_hosted_event_push_with_media(app, cfg, rt, None, kind, entity_id, payload);
  }

  pub(super) fn spawn_self_hosted_event_push_with_media(
    app: &AppHandle,
    cfg: &crate::storage::WebDavConfig,
    rt: &Arc<crate::self_hosted_sync::SelfHostedRealtimeRuntime>,
    app_data_dir: Option<PathBuf>,
    kind: &'static str,
    entity_id: String,
    mut payload: crate::self_hosted_sync::SyncEventPayload,
  ) {
    if cfg.provider != CloudSyncProvider::SelfHosted
      || !cfg.auto_sync_enabled
      || !cfg.sync_realtime_enabled
      || cfg.url.trim().is_empty()
      || cfg.auth_token.trim().is_empty()
      || cfg.sync_passphrase.trim().chars().count() < 4
    {
      return;
    }
    let app_clone = app.clone();
    let rt_clone = Arc::clone(rt);
    let url = cfg.url.clone();
    let token = cfg.auth_token.clone();
    let passphrase = cfg.sync_passphrase.clone();
    let event_id = Uuid::new_v4().hyphenated().to_string();
    rt.record_pushed_event_id(&event_id);
    tauri::async_runtime::spawn(async move {
      if let Some(ref data_dir) = app_data_dir {
        match &mut payload {
          crate::self_hosted_sync::SyncEventPayload::GroupMessageUpsert { message, .. }
          | crate::self_hosted_sync::SyncEventPayload::DirectMessageUpsert { message, .. } => {
            for m in &mut message.media {
              if m.sync_blob_sha256.is_some() {
                continue;
              }
              let Some(ref lp) = m.local_path else {
                continue;
              };
              if let Ok(safe) = Self::validate_media_cache_filename(lp) {
                let path = data_dir.join("media_cache").join(safe);
                if let Ok(bytes) = tokio::fs::read(&path).await {
                  if !bytes.is_empty()
                    && bytes.len() <= crate::sync_bundle::MAX_SYNC_BLOB_RAW_BYTES
                  {
                    if let Ok(sha) = crate::self_hosted_sync::upload_encrypted_blob(
                      &app_clone,
                      &url,
                      &token,
                      &passphrase,
                      &bytes,
                    )
                    .await
                    {
                      m.sync_blob_sha256 = Some(sha);
                    }
                  }
                }
              }
            }
          }
          _ => {}
        }
      }
      if let Ok(latest_seq) = crate::self_hosted_sync::push_single_event(
        &app_clone,
        &url,
        &token,
        &passphrase,
        &event_id,
        kind,
        &entity_id,
        &payload,
      )
      .await
      {
        rt_clone.advance_seq(latest_seq);
      }
    });
  }

  pub(crate) async fn enqueue_group_upsert_by_id(&self, app: &AppHandle, group_id: &str) {
    let locked = self.inner.lock().await;
    if let Some(g) = locked.store.group_chats.iter().find(|g| g.id == group_id) {
      Self::spawn_self_hosted_event_push(
        app,
        &locked.store.settings.webdav,
        &self.self_hosted_rt,
        "group_upsert",
        group_id.to_string(),
        Self::group_metadata_event_payload(g),
      );
    }
  }

  pub(super) fn resolve_remote_target_for_external(
    locked: &InnerState,
    ext: &ExternalAgentRecord,
  ) -> Option<String> {
    let local_id = locked.store.settings.webdav.sync_device_id.trim();
    let host_id = ext.host_device_id.as_deref()?.trim();
    if host_id.is_empty() || host_id == local_id {
      None
    } else {
      Some(host_id.to_string())
    }
  }

  pub(super) fn resolve_agent_relay_target_for_external(
    locked: &InnerState,
    ext: &ExternalAgentRecord,
  ) -> Option<String> {
    if let Some(target) = Self::resolve_remote_target_for_external(locked, ext) {
      return Some(target);
    }
    #[cfg(not(desktop))]
    {
      let needs_relay = ext.kind == ExternalAgentKind::LocalCli || ext.requires_host_binding();
      if needs_relay {
        let now = now_ms();
        if let Some(host) = locked
          .remote_hosts
          .values()
          .filter(|h| now.saturating_sub(h.last_seen_ms) <= 120_000)
          .find(|h| h.hosted_agent_ids.iter().any(|id| id == &ext.id))
        {
          return Some(host.device_id.clone());
        }
        if let Some(host) = locked
          .remote_hosts
          .values()
          .filter(|h| now.saturating_sub(h.last_seen_ms) <= 120_000)
          .max_by_key(|h| h.last_seen_ms)
        {
          return Some(host.device_id.clone());
        }
      }
    }
    None
  }

  pub(crate) async fn push_agent_relay_presence(&self, app: &AppHandle) {
    #[cfg(desktop)]
    {
      let payload_info = {
        let locked = self.inner.lock().await;
        let cfg = locked.store.settings.webdav.clone();
        let dev_id = cfg.sync_device_id.trim().to_string();
        let sh_ready = cfg.provider == CloudSyncProvider::SelfHosted
          && cfg.auto_sync_enabled
          && cfg.sync_realtime_enabled
          && !cfg.url.trim().is_empty()
          && !cfg.auth_token.trim().is_empty()
          && cfg.sync_passphrase.trim().chars().count() >= 4;
        if dev_id.is_empty() || !sh_ready {
          None
        } else {
          let hosted_agent_ids = locked
            .store
            .external_agents
            .iter()
            .filter(|e| {
              e.host_device_id.as_deref() == Some(dev_id.as_str())
                || (e.host_device_id.is_none() && e.requires_host_binding())
            })
            .map(|e| e.id.clone())
            .collect::<Vec<_>>();
          Some((cfg, dev_id, hosted_agent_ids))
        }
      };
      let Some((cfg, dev_id, hosted_agent_ids)) = payload_info else {
        return;
      };
      Self::spawn_self_hosted_event_push(
        app,
        &cfg,
        &self.self_hosted_rt,
        "agent_relay_presence",
        dev_id.clone(),
        crate::self_hosted_sync::SyncEventPayload::AgentRelayPresence {
          device_id: dev_id,
          device_name: crate::self_hosted_sync::default_device_name(),
          platform: platform::current_platform_name().to_string(),
          hosted_agent_ids,
          updated_at_ms: now_ms(),
        },
      );
    }
    #[cfg(not(desktop))]
    {
      let _ = app;
    }
  }

  pub(crate) async fn push_local_host_presence(&self, app: &AppHandle) {
    #[cfg(desktop)]
    {
      let payload_info = {
        let locked = self.inner.lock().await;
        let cfg = locked.store.settings.webdav.clone();
        let dev_id = cfg.sync_device_id.trim().to_string();
        if dev_id.is_empty() || !crate::extensions::is_remote_control_sync_allowed(&cfg.url) {
          None
        } else {
          let remote_control_enabled = locked.store.settings.computer_use.enabled
            && locked.store.settings.computer_use.allow_remote_control;
          let hosted_agent_ids = locked
            .store
            .external_agents
            .iter()
            .filter(|e| {
              e.host_device_id.as_deref() == Some(dev_id.as_str())
                || (e.host_device_id.is_none() && e.requires_host_binding())
            })
            .map(|e| e.id.clone())
            .collect::<Vec<_>>();
          Some((cfg, dev_id, remote_control_enabled, hosted_agent_ids))
        }
      };
      let Some((cfg, dev_id, remote_control_enabled, hosted_agent_ids)) = payload_info else {
        return;
      };
      if crate::extensions::verify_remote_control_sync_access(app, &cfg.url)
        .await
        .is_err()
      {
        return;
      }
      Self::spawn_self_hosted_event_push(
        app,
        &cfg,
        &self.self_hosted_rt,
        "remote_host_presence",
        dev_id.clone(),
        crate::self_hosted_sync::SyncEventPayload::RemoteHostPresence {
          device_id: dev_id,
          device_name: crate::self_hosted_sync::default_device_name(),
          platform: platform::current_platform_name().to_string(),
          remote_control_enabled,
          hosted_agent_ids,
          updated_at_ms: now_ms(),
        },
      );
    }
    #[cfg(not(desktop))]
    {
      let _ = app;
    }
  }

  pub(crate) async fn current_self_hosted_cursor(&self) -> u64 {
    let locked = self.inner.lock().await;
    locked.store.settings.webdav.sync_events_cursor
  }

  pub(crate) async fn apply_self_hosted_sync_events(
    self: &Arc<Self>,
    app: &AppHandle,
    envelopes: Vec<crate::self_hosted_sync::SelfHostedEventEnvelope>,
  ) -> Result<usize, String> {
    if envelopes.is_empty() {
      return Ok(0);
    }
    let (passphrase, local_device_id, sync_url) = {
      let locked = self.inner.lock().await;
      let w = &locked.store.settings.webdav;
      if w.provider != CloudSyncProvider::SelfHosted || w.sync_passphrase.trim().chars().count() < 4
      {
        return Err("尚未配置自建同步加密口令".to_string());
      }
      (w.sync_passphrase.clone(), w.sync_device_id.clone(), w.url.clone())
    };
    let remote_ctrl_allowed = crate::extensions::is_remote_control_sync_allowed(&sync_url);

    let mut max_seq = 0u64;
    let mut non_local_count = 0usize;
    let mut decoded: Vec<crate::self_hosted_sync::SyncEventPayload> = Vec::new();
    let mut first_decrypt_err: Option<String> = None;

    for env in envelopes {
      max_seq = max_seq.max(env.seq);
      if self.self_hosted_rt.is_pushed_event_id(&env.event_id) {
        continue;
      }
      let same_server_device = !local_device_id.is_empty() && env.device_id == local_device_id;
      if !same_server_device {
        non_local_count += 1;
      }
      match crate::self_hosted_sync::decrypt_event_payload(&env.ciphertext, &passphrase) {
        Ok(payload) => {
          if !env.kind.trim().eq_ignore_ascii_case(payload.expected_kind()) {
            continue;
          }
          if same_server_device {
            let allow_shared_token_payload = matches!(
              &payload,
              crate::self_hosted_sync::SyncEventPayload::AgentRelayPresence { device_id, .. }
                if device_id.trim() != local_device_id
            ) || matches!(
              &payload,
              crate::self_hosted_sync::SyncEventPayload::AgentRelayDirectDispatch { source_device_id, .. }
                | crate::self_hosted_sync::SyncEventPayload::AgentRelayGroupDispatch { source_device_id, .. }
                | crate::self_hosted_sync::SyncEventPayload::AgentRelayCancel { source_device_id, .. }
                if source_device_id.trim() != local_device_id
            ) || matches!(
              &payload,
              crate::self_hosted_sync::SyncEventPayload::GroupUpsert { .. }
                | crate::self_hosted_sync::SyncEventPayload::GroupMessageUpsert { .. }
                | crate::self_hosted_sync::SyncEventPayload::DirectMessageUpsert { .. }
                | crate::self_hosted_sync::SyncEventPayload::NoteUpsert { .. }
            );
            if !allow_shared_token_payload {
              continue;
            }
          }
          decoded.push(payload);
        }
        Err(err) => {
          if !same_server_device && first_decrypt_err.is_none() {
            first_decrypt_err = Some(err);
          }
        }
      }
    }

    if non_local_count > 0 && decoded.is_empty() {
      if let Some(err) = first_decrypt_err {
        return Err(err);
      }
    }

    let has_remote_event = decoded.iter().any(|ev| {
      matches!(
        ev,
        crate::self_hosted_sync::SyncEventPayload::RemoteHostPresence { .. }
          | crate::self_hosted_sync::SyncEventPayload::RemoteTaskDispatch { .. }
          | crate::self_hosted_sync::SyncEventPayload::RemoteApprovalDecision { .. }
          | crate::self_hosted_sync::SyncEventPayload::RemoteTaskCancel { .. }
          | crate::self_hosted_sync::SyncEventPayload::RemoteToolCall { .. }
          | crate::self_hosted_sync::SyncEventPayload::RemoteToolResult { .. }
      )
    });
    let remote_ctrl_verified = remote_ctrl_allowed
      && (!has_remote_event
        || crate::extensions::verify_remote_control_sync_access(app, &sync_url)
          .await
          .is_ok());

    struct PendingRemoteDirectDispatch {
      key: AccountKey,
      ext: ExternalAgentRecord,
      content: String,
      attachments: Vec<crate::protocol_client::DirectUploadAttachment>,
      context_prompt: Option<String>,
      user_msg_id: String,
      assistant_msg_id: String,
    }

    #[cfg_attr(not(desktop), allow(dead_code))]
    struct PendingAgentRelayGroupDispatch {
      group_id: String,
      member_key: AccountKey,
      ext: ExternalAgentRecord,
      msg_id: String,
      system_section: String,
      user_section: String,
      full_prompt: String,
      attachments: Vec<crate::protocol_client::DirectUploadAttachment>,
    }

    let applied_count = decoded.len();
    let mut pending_dispatches: Vec<PendingRemoteDirectDispatch> = Vec::new();
    let mut pending_group_relays: Vec<PendingAgentRelayGroupDispatch> = Vec::new();
    let mut pending_group_relay_results: Vec<(String, Result<String, String>)> = Vec::new();
    let mut pending_approvals: Vec<(String, String)> = Vec::new();
    let mut pending_cancels: Vec<(AccountKey, String)> = Vec::new();
    let mut pending_remote_tool_calls: Vec<crate::extensions::InboundRemoteToolCall> = Vec::new();
    let mut pending_remote_result_ids: Vec<(String, RemoteToolExecResult)> = Vec::new();
    let mut immediate_tool_rejects: Vec<(String, String, String)> = Vec::new();
    let snap_opt = {
      let mut locked = self.inner.lock().await;
      let mut changed = false;

      for event in decoded {
        match event {
          crate::self_hosted_sync::SyncEventPayload::GroupUpsert { mut group } => {
            if group.id.trim().is_empty() || group.name.trim().is_empty() {
              continue;
            }
            if let Some(existing) = locked
              .store
              .group_chats
              .iter_mut()
              .find(|g| g.id == group.id)
            {
              existing.name = group.name;
              existing.members = group.members;
              existing.member_roles = group.member_roles;
              existing.workflow_mode = group.workflow_mode;
              existing.max_relay_hops = group.max_relay_hops;
              existing.commander = group.commander;
              existing.cross_member_context = group.cross_member_context;
              existing.shared_context = group.shared_context;
              existing.shared_skills = group.shared_skills;
              existing.allow_relay_return = group.allow_relay_return;
              existing.max_revisits_per_member = group.max_revisits_per_member;
              for card in group.task_cards {
                if let Some(cur) = existing.task_cards.iter_mut().find(|c| c.id == card.id) {
                  if card.updated_at_ms >= cur.updated_at_ms {
                    *cur = card;
                  }
                } else {
                  existing.task_cards.push(card);
                }
              }
              existing.relay_templates = group.relay_templates;
              let merged_report_date = match (
                existing.automation.last_daily_report_date.take(),
                group.automation.last_daily_report_date.clone(),
              ) {
                (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
                (Some(a), None) => Some(a),
                (None, b) => b,
              };
              existing.automation = group.automation;
              existing.automation.last_daily_report_date = merged_report_date;
              Self::merge_chat_messages(&mut existing.messages, group.messages);
              changed = true;
            } else {
              group.messages.sort_by_key(|m| m.created_at_ms);
              locked.store.group_chats.push(group);
              changed = true;
            }
          }
          crate::self_hosted_sync::SyncEventPayload::GroupMessageUpsert { group_id, mut message } => {
            let awaiting_relay = self
              .remote_group_relay_waiters
              .lock()
              .map(|m| m.contains_key(&message.id))
              .unwrap_or(false);
            let is_recent_msg = now_ms().saturating_sub(message.created_at_ms) <= 300_000;
            if matches!(
              message.status,
              GroupReplyStatus::Queued | GroupReplyStatus::Sending | GroupReplyStatus::Streaming
            ) && !(awaiting_relay && is_recent_msg)
            {
              message.stage_label = None;
              if message.content.trim().is_empty() {
                message.status = GroupReplyStatus::Error;
                message
                  .error
                  .get_or_insert_with(|| "同步时上轮回复未完成".to_string());
              } else {
                message.status = GroupReplyStatus::Done;
              }
            }
            if awaiting_relay {
              match message.status {
                GroupReplyStatus::Done => {
                  pending_group_relay_results.push((message.id.clone(), Ok(message.content.clone())));
                }
                GroupReplyStatus::Error => {
                  let err_txt = message
                    .error
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "电脑端执行失败".to_string());
                  pending_group_relay_results.push((message.id.clone(), Err(err_txt)));
                }
                _ => {}
              }
            }
            if let Some(existing_grp) = locked
              .store
              .group_chats
              .iter_mut()
              .find(|g| g.id == group_id)
            {
              if let Some(existing_msg) = existing_grp
                .messages
                .iter_mut()
                .find(|m| m.id == message.id)
              {
                let media_merged = Self::merge_message_media_sync_blobs(existing_msg, &message);
                let existing_terminal = matches!(
                  existing_msg.status,
                  GroupReplyStatus::Done | GroupReplyStatus::Error | GroupReplyStatus::NeedsAuth
                );
                let incoming_terminal = matches!(
                  message.status,
                  GroupReplyStatus::Done | GroupReplyStatus::Error | GroupReplyStatus::NeedsAuth
                );
                let should_update = if existing_terminal && !incoming_terminal {
                  false
                } else {
                  (incoming_terminal && !existing_terminal)
                    || (awaiting_relay
                      && message.status == GroupReplyStatus::Streaming
                      && (existing_msg.status != GroupReplyStatus::Streaming
                        || message.content.len() >= existing_msg.content.len()))
                    || message.content.len() > existing_msg.content.len()
                    || (existing_msg.media.is_empty() && !message.media.is_empty())
                };
                if should_update {
                  let preserved_task = existing_msg.task.clone();
                  let preserved_hop_depth = existing_msg.hop_depth;
                  let preserved_reply_to_id = existing_msg.reply_to_id.clone();
                  let preserved_targets = existing_msg.targets.clone();
                  let preserved_stage_label = existing_msg.stage_label.clone();
                  let preserved_media = existing_msg.media.clone();
                  let preserved_created_at = existing_msg.created_at_ms;
                  *existing_msg = message;
                  if existing_msg.task.is_none() && preserved_task.is_some() {
                    existing_msg.task = preserved_task;
                  }
                  if existing_msg.hop_depth == 0 && preserved_hop_depth > 0 {
                    existing_msg.hop_depth = preserved_hop_depth;
                  }
                  if existing_msg.reply_to_id.is_none() && preserved_reply_to_id.is_some() {
                    existing_msg.reply_to_id = preserved_reply_to_id;
                  }
                  if existing_msg.targets.is_empty() && !preserved_targets.is_empty() {
                    existing_msg.targets = preserved_targets;
                  }
                  if existing_msg.stage_label.is_none() {
                    if let Some(prev_stage) =
                      preserved_stage_label.filter(|s| s != "电脑端输出中…")
                    {
                      existing_msg.stage_label = Some(prev_stage);
                    } else if incoming_terminal
                      && existing_msg.hop_depth > 0
                      && existing_msg
                        .task
                        .as_ref()
                        .is_some_and(|t| t.kind == GroupTaskKind::CommanderWorker)
                    {
                      existing_msg.stage_label =
                        Some(format!("指挥派单 · R{}", existing_msg.hop_depth));
                    }
                  }
                  if existing_msg.media.is_empty() && !preserved_media.is_empty() {
                    existing_msg.media = preserved_media;
                  }
                  if awaiting_relay && preserved_created_at > 0 {
                    existing_msg.created_at_ms = preserved_created_at;
                  }
                  changed = true;
                } else if media_merged {
                  changed = true;
                }
              } else {
                existing_grp.messages.push(message);
                existing_grp.messages.sort_by_key(|m| m.created_at_ms);
                changed = true;
              }
            }
          }
          crate::self_hosted_sync::SyncEventPayload::GroupDelete { group_id, .. } => {
            let before = locked.store.group_chats.len();
            locked.store.group_chats.retain(|g| g.id != group_id);
            if locked.store.group_chats.len() != before {
              if locked.active_group_id.as_deref() == Some(group_id.as_str()) {
                locked.active_group_id =
                  locked.store.group_chats.first().map(|g| g.id.clone());
              }
              changed = true;
            }
          }
          crate::self_hosted_sync::SyncEventPayload::DirectMessageUpsert {
            provider_id,
            account_uuid,
            thread_url,
            mut message,
          } => {
            let Some(norm_uuid) = normalize_uuid(&account_uuid) else {
              continue;
            };
            let incoming_terminal_flag = matches!(
              message.status,
              GroupReplyStatus::Done | GroupReplyStatus::Error | GroupReplyStatus::NeedsAuth
            );
            if incoming_terminal_flag {
              if let Ok(mut set) = self.inflight_remote_direct_ids.lock() {
                set.remove(&message.id);
              }
            }
            let is_remote_hosted = provider_id.is_external()
              && locked.store.external_agents.iter().any(|e| {
                e.account_key().provider_id == provider_id
                  && e.id == norm_uuid
                  && Self::resolve_agent_relay_target_for_external(&locked, e).is_some()
              });
            let is_recent_msg = now_ms().saturating_sub(message.created_at_ms) <= 180_000;
            if matches!(
              message.status,
              GroupReplyStatus::Queued | GroupReplyStatus::Sending | GroupReplyStatus::Streaming
            ) && !(is_remote_hosted && is_recent_msg)
            {
              message.stage_label = None;
              if message.content.trim().is_empty() {
                message.status = GroupReplyStatus::Error;
                message
                  .error
                  .get_or_insert_with(|| "同步时上轮回复未完成".to_string());
              } else {
                message.status = GroupReplyStatus::Done;
              }
            }
            let pos = locked
              .store
              .cue_direct_chats
              .iter()
              .position(|c| {
                c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &provider_id
                  && c.account_uuid == norm_uuid
              })
              .unwrap_or_else(|| {
                locked.store.cue_direct_chats.push(CueDirectChatRecord {
                  provider_id: if provider_id.is_cue() {
                    None
                  } else {
                    Some(provider_id.clone())
                  },
                  account_uuid: norm_uuid.clone(),
                  thread_url: thread_url.clone(),
                  last_remote_event_id: None,
                  active_topic_id: None,
                  active_topic_title: None,
                  archived_topics: Vec::new(),
                  messages: Vec::new(),
                });
                locked.store.cue_direct_chats.len() - 1
              });
            let chat = &mut locked.store.cue_direct_chats[pos];
            if chat.thread_url.is_none() && thread_url.is_some() {
              chat.thread_url = thread_url;
              changed = true;
            }
            if let Some(existing_msg) = chat.messages.iter_mut().find(|m| m.id == message.id) {
              let media_merged = Self::merge_message_media_sync_blobs(existing_msg, &message);
              let existing_terminal = matches!(
                existing_msg.status,
                GroupReplyStatus::Done | GroupReplyStatus::Error | GroupReplyStatus::NeedsAuth
              );
              let incoming_terminal = matches!(
                message.status,
                GroupReplyStatus::Done | GroupReplyStatus::Error | GroupReplyStatus::NeedsAuth
              );
              let should_update = if existing_terminal && !incoming_terminal {
                false
              } else if existing_msg.status == GroupReplyStatus::WaitingApproval
                && matches!(message.status, GroupReplyStatus::Sending | GroupReplyStatus::Streaming)
              {
                false
              } else if message.status == GroupReplyStatus::WaitingApproval
                && existing_msg.status == GroupReplyStatus::WaitingApproval
              {
                existing_msg.pending_approval.as_ref().map(|a| &a.approval_id)
                  != message.pending_approval.as_ref().map(|a| &a.approval_id)
              } else {
                (incoming_terminal && !existing_terminal)
                  || (message.status == GroupReplyStatus::WaitingApproval
                    && existing_msg.status != GroupReplyStatus::WaitingApproval)
                  || (message.status == GroupReplyStatus::Streaming
                    && (existing_msg.status != GroupReplyStatus::Streaming
                      || message.stage_label != existing_msg.stage_label
                      || message.content.len() >= existing_msg.content.len()))
                  || message.content.len() > existing_msg.content.len()
                  || (existing_msg.media.is_empty() && !message.media.is_empty())
              };
              if should_update {
                *existing_msg = message;
                changed = true;
              } else if media_merged {
                changed = true;
              }
            } else {
              chat.messages.push(message);
              chat.messages.sort_by_key(|m| m.created_at_ms);
              changed = true;
            }
          }
          crate::self_hosted_sync::SyncEventPayload::NoteUpsert { note } => {
            if note.id.trim().is_empty() {
              continue;
            }
            if let Some(existing) = locked.store.notes.iter_mut().find(|n| n.id == note.id) {
              if note.updated_at_ms >= existing.updated_at_ms {
                *existing = note;
                changed = true;
              }
            } else {
              locked.store.notes.push(note);
              changed = true;
            }
            locked.store.notes.sort_by(|a, b| {
              b.pinned
                .cmp(&a.pinned)
                .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
            });
            if locked.store.notes.len() > 500 {
              locked.store.notes.truncate(500);
            }
          }
          crate::self_hosted_sync::SyncEventPayload::NoteDelete { note_id, .. } => {
            let before = locked.store.notes.len();
            locked.store.notes.retain(|n| n.id != note_id);
            if locked.store.notes.len() != before {
              changed = true;
            }
          }
          crate::self_hosted_sync::SyncEventPayload::RemoteHostPresence {
            device_id,
            device_name,
            platform,
            remote_control_enabled,
            hosted_agent_ids,
            updated_at_ms,
          } => {
            if !remote_ctrl_verified {
              continue;
            }
            let clean_id = device_id.trim().to_string();
            if clean_id.is_empty() || clean_id == local_device_id {
              continue;
            }
            let effective_seen = updated_at_ms.min(now_ms());
            let mut updated_presence = false;
            match locked.remote_hosts.get_mut(&clean_id) {
              Some(existing) => {
                if existing.remote_control_enabled != remote_control_enabled
                  || existing.device_name != device_name
                  || existing.hosted_agent_ids != hosted_agent_ids
                {
                  updated_presence = true;
                }
                existing.device_name = device_name;
                existing.platform = platform;
                existing.remote_control_enabled = remote_control_enabled;
                existing.hosted_agent_ids = hosted_agent_ids;
                existing.last_seen_ms = effective_seen;
              }
              None => {
                locked.remote_hosts.insert(
                  clean_id.clone(),
                  crate::storage::RemoteHostPresence {
                    device_id: clean_id,
                    device_name,
                    platform,
                    remote_control_enabled,
                    hosted_agent_ids,
                    last_seen_ms: effective_seen,
                  },
                );
                updated_presence = true;
              }
            }
            if updated_presence {
              changed = true;
            }
          }
          crate::self_hosted_sync::SyncEventPayload::RemoteTaskDispatch {
            target_device_id,
            source_device_id: _,
            provider_id,
            account_uuid,
            user_msg_id,
            assistant_msg_id,
            content,
            attachments,
            created_at_ms,
          } => {
            if !remote_ctrl_verified {
              continue;
            }
            if target_device_id.trim() != local_device_id || local_device_id.is_empty() {
              continue;
            }
            if now_ms().saturating_sub(created_at_ms) > 120_000 {
              continue;
            }
            let Some(norm_uuid) = normalize_uuid(&account_uuid) else {
              continue;
            };
            let key = AccountKey {
              provider_id: provider_id.clone(),
              uuid: norm_uuid.clone(),
            };
            let already_exists = locked.store.cue_direct_chats.iter().any(|c| {
              c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &key.provider_id
                && c.account_uuid == norm_uuid
                && c.messages.iter().any(|m| m.id == assistant_msg_id)
            });
            if already_exists {
              continue;
            }

            let matched_ext = locked
              .store
              .external_agents
              .iter()
              .find(|e| {
                e.account_key() == key
                  && e
                    .host_device_id
                    .as_deref()
                    .is_none_or(|hid| hid == local_device_id)
              })
              .cloned();
            let remote_allowed = cfg!(desktop)
              && locked.store.settings.computer_use.enabled
              && locked.store.settings.computer_use.allow_remote_control;

            if !remote_allowed || matched_ext.is_none() {
              let err_text = if !remote_allowed {
                "目标电脑未开启「允许远程控制」或电脑控制开关".to_string()
              } else {
                "目标电脑未找到对应的本地 Agent 配置".to_string()
              };
              let err_msg = GroupChatMessage {
                id: assistant_msg_id.clone(),
                role: "assistant".to_string(),
                sender: Some(key.clone()),
                sender_name: matched_ext
                  .as_ref()
                  .map(|e| e.name.clone())
                  .unwrap_or_else(|| "远程电脑".to_string()),
                content: String::new(),
                created_at_ms: now_ms(),
                status: GroupReplyStatus::Error,
                targets: Vec::new(),
                error: Some(err_text),
                stage_label: None,
                hop_depth: 0,
                auto_routed_channel: None,
                media: Vec::new(),
                pending_approval: None,
                remote_id: None,
                note_actions: Vec::new(),
                reply_to_id: None,
                task: None,
              };
              Self::spawn_self_hosted_event_push(
                app,
                &locked.store.settings.webdav,
                &self.self_hosted_rt,
                "direct_message_upsert",
                format!("{}:{}:{}", key.provider_id.as_str(), norm_uuid, assistant_msg_id),
                crate::self_hosted_sync::SyncEventPayload::DirectMessageUpsert {
                  provider_id: key.provider_id,
                  account_uuid: norm_uuid,
                  thread_url: None,
                  message: err_msg,
                },
              );
              continue;
            }

            let ext = matched_ext.unwrap();
            let user_media = if attachments.is_empty() {
              Vec::new()
            } else {
              Self::cache_user_upload_attachments(&locked.app_data_dir, &attachments)
                .unwrap_or_default()
            };
            #[cfg(desktop)]
            let cached_attach_note = if !user_media.is_empty() {
              Self::format_cached_attachment_paths(
                &locked.app_data_dir,
                &user_media,
                locked.store.settings.computer_use.enabled,
              )
            } else {
              None
            };
            let pos = locked
              .store
              .cue_direct_chats
              .iter()
              .position(|c| {
                c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &key.provider_id
                  && c.account_uuid == norm_uuid
              })
              .unwrap_or_else(|| {
                locked.store.cue_direct_chats.push(CueDirectChatRecord {
                  provider_id: if key.provider_id.is_cue() {
                    None
                  } else {
                    Some(key.provider_id.clone())
                  },
                  account_uuid: norm_uuid.clone(),
                  thread_url: None,
                  last_remote_event_id: None,
                  active_topic_id: None,
                  active_topic_title: None,
                  archived_topics: Vec::new(),
                  messages: Vec::new(),
                });
                locked.store.cue_direct_chats.len() - 1
              });
            let clean_content = content.trim().chars().take(20000).collect::<String>();
            let base_p = if clean_content.is_empty() && !attachments.is_empty() {
              "请查看并处理我上传的附件。"
            } else {
              clean_content.as_str()
            };
            let mut ctx_prompt =
              Self::build_muse_direct_prompt(&locked.store.cue_direct_chats[pos].messages, base_p);
            if locked.store.settings.ai_note_access_enabled {
              let note_prefix = note_agent::build_note_index_prompt(&locked.store.notes);
              let base_user = ctx_prompt.take().unwrap_or_else(|| base_p.to_string());
              ctx_prompt = Some(format!("{note_prefix}\n\n{base_user}"));
            }
            #[cfg(desktop)]
            if let Some(ref attach_note) = cached_attach_note {
              let base_user = ctx_prompt.take().unwrap_or_else(|| base_p.to_string());
              ctx_prompt = Some(format!("{base_user}\n\n{attach_note}"));
            }

            let now_ts = now_ms();
            let user_msg = GroupChatMessage {
              id: user_msg_id.clone(),
              role: "user".to_string(),
              sender: None,
              sender_name: "我（远程）".to_string(),
              content: clean_content.clone(),
              created_at_ms: created_at_ms.min(now_ts),
              status: GroupReplyStatus::Done,
              targets: vec![key.clone()],
              error: None,
              stage_label: None,
              hop_depth: 0,
              auto_routed_channel: None,
              media: user_media,
              pending_approval: None,
              remote_id: None,
              note_actions: Vec::new(),
              reply_to_id: None,
              task: None,
            };
            let assistant_msg = GroupChatMessage {
              id: assistant_msg_id.clone(),
              role: "assistant".to_string(),
              sender: Some(key.clone()),
              sender_name: ext.name.clone(),
              content: String::new(),
              created_at_ms: now_ts,
              status: GroupReplyStatus::Sending,
              targets: Vec::new(),
              error: None,
              stage_label: Some("收到远程指令，正在处理…".to_string()),
              hop_depth: 0,
              auto_routed_channel: None,
              media: Vec::new(),
              pending_approval: None,
              remote_id: None,
              note_actions: Vec::new(),
              reply_to_id: None,
              task: None,
            };
            let msgs = &mut locked.store.cue_direct_chats[pos].messages;
            msgs.push(user_msg);
            msgs.push(assistant_msg);
            changed = true;
            pending_dispatches.push(PendingRemoteDirectDispatch {
              key,
              ext,
              content: clean_content,
              attachments,
              context_prompt: ctx_prompt,
              user_msg_id,
              assistant_msg_id,
            });
          }
          crate::self_hosted_sync::SyncEventPayload::RemoteApprovalDecision {
            target_device_id,
            provider_id: _,
            account_uuid: _,
            msg_id: _,
            approval_id,
            decision,
          } => {
            if !remote_ctrl_verified {
              continue;
            }
            if target_device_id.trim() != local_device_id
              || local_device_id.is_empty()
              || !locked.store.settings.computer_use.enabled
              || !locked.store.settings.computer_use.allow_remote_control
            {
              continue;
            }
            for c in &mut locked.store.cue_direct_chats {
              for m in &mut c.messages {
                if m
                  .pending_approval
                  .as_ref()
                  .is_some_and(|ap| ap.approval_id == approval_id)
                {
                  m.pending_approval = None;
                  m.status = GroupReplyStatus::Streaming;
                  m.stage_label = Some(if decision.to_ascii_lowercase().contains("deny") {
                    "远程已拒绝，继续处理…".to_string()
                  } else {
                    "远程已授权，继续执行…".to_string()
                  });
                  changed = true;
                }
              }
            }
            pending_approvals.push((approval_id, decision));
          }
          crate::self_hosted_sync::SyncEventPayload::RemoteTaskCancel {
            target_device_id,
            provider_id,
            account_uuid,
            msg_id,
          } => {
            if !remote_ctrl_verified {
              continue;
            }
            if target_device_id.trim() != local_device_id
              || local_device_id.is_empty()
              || !locked.store.settings.computer_use.enabled
              || !locked.store.settings.computer_use.allow_remote_control
            {
              continue;
            }
            if let Some(norm_uuid) = normalize_uuid(&account_uuid) {
              pending_cancels.push((
                AccountKey {
                  provider_id,
                  uuid: norm_uuid,
                },
                msg_id,
              ));
            }
          }
          crate::self_hosted_sync::SyncEventPayload::RemoteToolCall {
            call_id,
            target_device_id,
            source_device_id,
            tool,
            args,
            caller_name: _,
            approved_by_user,
          } => {
            if !remote_ctrl_verified {
              continue;
            }
            if target_device_id.trim() != local_device_id || local_device_id.is_empty() {
              continue;
            }
            if !cfg!(desktop)
              || !locked.store.settings.computer_use.enabled
              || !locked.store.settings.computer_use.allow_remote_control
            {
              immediate_tool_rejects.push((
                call_id,
                source_device_id,
                "目标电脑未开启「允许远程控制」".to_string(),
              ));
              continue;
            }
            pending_remote_tool_calls.push(crate::extensions::InboundRemoteToolCall {
              call_id,
              source_device_id,
              tool,
              args,
              approved_by_user,
            });
          }
          crate::self_hosted_sync::SyncEventPayload::RemoteToolResult {
            call_id,
            target_device_id,
            source_device_id: _,
            ok,
            text,
            screenshot_jpeg_b64,
            outbound_file_name,
            outbound_file_blob_sha256,
            outbound_file_mime,
            outbound_file_size_bytes,
          } => {
            if !remote_ctrl_verified {
              continue;
            }
            if target_device_id.trim() != local_device_id || local_device_id.is_empty() {
              continue;
            }
            pending_remote_result_ids.push((
              call_id,
              RemoteToolExecResult {
                ok,
                text,
                screenshot_jpeg_b64,
                outbound_file_name,
                outbound_file_blob_sha256,
                outbound_file_mime,
                outbound_file_size_bytes,
              },
            ));
          }
          crate::self_hosted_sync::SyncEventPayload::AgentRelayPresence {
            device_id,
            device_name,
            platform,
            hosted_agent_ids,
            updated_at_ms,
          } => {
            let clean_id = device_id.trim().to_string();
            if clean_id.is_empty() || clean_id == local_device_id {
              continue;
            }
            let effective_seen = updated_at_ms.min(now_ms());
            let mut updated_presence = false;
            match locked.remote_hosts.get_mut(&clean_id) {
              Some(existing) => {
                if !existing.remote_control_enabled
                  || existing.device_name != device_name
                  || existing.hosted_agent_ids != hosted_agent_ids
                  || effective_seen.saturating_sub(existing.last_seen_ms) >= 60_000
                {
                  updated_presence = true;
                }
                existing.device_name = device_name;
                existing.platform = platform;
                existing.remote_control_enabled = true;
                existing.hosted_agent_ids = hosted_agent_ids;
                existing.last_seen_ms = existing.last_seen_ms.max(effective_seen);
              }
              None => {
                locked.remote_hosts.insert(
                  clean_id.clone(),
                  crate::storage::RemoteHostPresence {
                    device_id: clean_id,
                    device_name,
                    platform,
                    remote_control_enabled: true,
                    hosted_agent_ids,
                    last_seen_ms: effective_seen,
                  },
                );
                updated_presence = true;
              }
            }
            if updated_presence {
              changed = true;
            }
          }
          crate::self_hosted_sync::SyncEventPayload::AgentRelayDirectDispatch {
            target_device_id,
            source_device_id,
            provider_id,
            account_uuid,
            user_msg_id,
            assistant_msg_id,
            content,
            attachments,
            created_at_ms,
          } => {
            if !cfg!(desktop)
              || local_device_id.is_empty()
              || target_device_id.trim() != local_device_id
              || source_device_id.trim() == local_device_id
            {
              continue;
            }
            if now_ms().saturating_sub(created_at_ms) > 180_000 {
              continue;
            }
            let Some(norm_uuid) = normalize_uuid(&account_uuid) else {
              continue;
            };
            let key = AccountKey {
              provider_id: provider_id.clone(),
              uuid: norm_uuid.clone(),
            };
            let already_exists = locked.store.cue_direct_chats.iter().any(|c| {
              c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &key.provider_id
                && c.account_uuid == norm_uuid
                && c.messages.iter().any(|m| m.id == assistant_msg_id)
            });
            if already_exists {
              continue;
            }
            let matched_ext = locked
              .store
              .external_agents
              .iter()
              .find(|e| {
                e.account_key() == key
                  && e
                    .host_device_id
                    .as_deref()
                    .is_none_or(|hid| hid == local_device_id)
              })
              .cloned();
            let Some(ext) = matched_ext else {
              let err_msg = GroupChatMessage {
                id: assistant_msg_id.clone(),
                role: "assistant".to_string(),
                sender: Some(key.clone()),
                sender_name: "电脑端同步".to_string(),
                content: String::new(),
                created_at_ms: now_ms(),
                status: GroupReplyStatus::Error,
                targets: Vec::new(),
                error: Some("目标电脑未找到对应的本地 CLI / AI 成员配置".to_string()),
                stage_label: None,
                hop_depth: 0,
                auto_routed_channel: None,
                media: Vec::new(),
                pending_approval: None,
                remote_id: None,
                note_actions: Vec::new(),
                reply_to_id: None,
                task: None,
              };
              Self::spawn_self_hosted_event_push(
                app,
                &locked.store.settings.webdav,
                &self.self_hosted_rt,
                "direct_message_upsert",
                format!("{}:{}:{}", key.provider_id.as_str(), norm_uuid, assistant_msg_id),
                crate::self_hosted_sync::SyncEventPayload::DirectMessageUpsert {
                  provider_id: key.provider_id,
                  account_uuid: norm_uuid,
                  thread_url: None,
                  message: err_msg,
                },
              );
              continue;
            };

            let user_media = if attachments.is_empty() {
              Vec::new()
            } else {
              Self::cache_user_upload_attachments(&locked.app_data_dir, &attachments)
                .unwrap_or_default()
            };
            #[cfg(desktop)]
            let cached_attach_note = if !user_media.is_empty() {
              Self::format_cached_attachment_paths(
                &locked.app_data_dir,
                &user_media,
                locked.store.settings.computer_use.enabled,
              )
            } else {
              None
            };
            let pos = locked
              .store
              .cue_direct_chats
              .iter()
              .position(|c| {
                c.provider_id.as_ref().unwrap_or(&ProviderId::cue()) == &key.provider_id
                  && c.account_uuid == norm_uuid
              })
              .unwrap_or_else(|| {
                locked.store.cue_direct_chats.push(CueDirectChatRecord {
                  provider_id: if key.provider_id.is_cue() {
                    None
                  } else {
                    Some(key.provider_id.clone())
                  },
                  account_uuid: norm_uuid.clone(),
                  thread_url: None,
                  last_remote_event_id: None,
                  active_topic_id: None,
                  active_topic_title: None,
                  archived_topics: Vec::new(),
                  messages: Vec::new(),
                });
                locked.store.cue_direct_chats.len() - 1
              });
            let clean_content = content.trim().chars().take(20000).collect::<String>();
            let base_p = if clean_content.is_empty() && !attachments.is_empty() {
              "请查看并处理我上传的附件。"
            } else {
              clean_content.as_str()
            };
            let mut ctx_prompt =
              Self::build_muse_direct_prompt(&locked.store.cue_direct_chats[pos].messages, base_p);
            if locked.store.settings.ai_note_access_enabled {
              let note_prefix = note_agent::build_note_index_prompt(&locked.store.notes);
              let base_user = ctx_prompt.take().unwrap_or_else(|| base_p.to_string());
              ctx_prompt = Some(format!("{note_prefix}\n\n{base_user}"));
            }
            #[cfg(desktop)]
            if let Some(ref attach_note) = cached_attach_note {
              let base_user = ctx_prompt.take().unwrap_or_else(|| base_p.to_string());
              ctx_prompt = Some(format!("{base_user}\n\n{attach_note}"));
            }
            let now_ts = now_ms();
            let user_msg = GroupChatMessage {
              id: user_msg_id.clone(),
              role: "user".to_string(),
              sender: None,
              sender_name: "我（移动端）".to_string(),
              content: clean_content.clone(),
              created_at_ms: created_at_ms.min(now_ts),
              status: GroupReplyStatus::Done,
              targets: vec![key.clone()],
              error: None,
              stage_label: None,
              hop_depth: 0,
              auto_routed_channel: None,
              media: user_media,
              pending_approval: None,
              remote_id: None,
              note_actions: Vec::new(),
              reply_to_id: None,
              task: None,
            };
            let assistant_msg = GroupChatMessage {
              id: assistant_msg_id.clone(),
              role: "assistant".to_string(),
              sender: Some(key.clone()),
              sender_name: ext.name.clone(),
              content: String::new(),
              created_at_ms: now_ts,
              status: GroupReplyStatus::Sending,
              targets: Vec::new(),
              error: None,
              stage_label: Some("收到移动端同步请求，正在执行…".to_string()),
              hop_depth: 0,
              auto_routed_channel: None,
              media: Vec::new(),
              pending_approval: None,
              remote_id: None,
              note_actions: Vec::new(),
              reply_to_id: None,
              task: None,
            };
            let msgs = &mut locked.store.cue_direct_chats[pos].messages;
            msgs.push(user_msg);
            msgs.push(assistant_msg);
            changed = true;
            pending_dispatches.push(PendingRemoteDirectDispatch {
              key,
              ext,
              content: clean_content,
              attachments,
              context_prompt: ctx_prompt,
              user_msg_id,
              assistant_msg_id,
            });
          }
          crate::self_hosted_sync::SyncEventPayload::AgentRelayGroupDispatch {
            target_device_id,
            source_device_id,
            group_id,
            member_key,
            msg_id,
            user_msg_id: _,
            system_section,
            user_section,
            full_prompt,
            attachments,
            created_at_ms,
          } => {
            if !cfg!(desktop)
              || local_device_id.is_empty()
              || target_device_id.trim() != local_device_id
              || source_device_id.trim() == local_device_id
            {
              continue;
            }
            if now_ms().saturating_sub(created_at_ms) > 180_000 {
              continue;
            }
            let matched_ext = locked
              .store
              .external_agents
              .iter()
              .find(|e| {
                e.account_key() == member_key
                  && e
                    .host_device_id
                    .as_deref()
                    .is_none_or(|hid| hid == local_device_id)
              })
              .cloned();
            let Some(ext) = matched_ext else {
              let err_msg = GroupChatMessage {
                id: msg_id.clone(),
                role: "assistant".to_string(),
                sender: Some(member_key.clone()),
                sender_name: "电脑端同步".to_string(),
                content: String::new(),
                created_at_ms: now_ms(),
                status: GroupReplyStatus::Error,
                targets: Vec::new(),
                error: Some("目标电脑未找到对应的本地 CLI / AI 成员配置".to_string()),
                stage_label: None,
                hop_depth: 0,
                auto_routed_channel: None,
                media: Vec::new(),
                pending_approval: None,
                remote_id: None,
                note_actions: Vec::new(),
                reply_to_id: None,
                task: None,
              };
              Self::spawn_self_hosted_event_push(
                app,
                &locked.store.settings.webdav,
                &self.self_hosted_rt,
                "group_message_upsert",
                format!("{}:{}", group_id, msg_id),
                crate::self_hosted_sync::SyncEventPayload::GroupMessageUpsert {
                  group_id,
                  message: err_msg,
                },
              );
              continue;
            };
            pending_group_relays.push(PendingAgentRelayGroupDispatch {
              group_id,
              member_key,
              ext,
              msg_id,
              system_section,
              user_section,
              full_prompt,
              attachments,
            });
          }
          crate::self_hosted_sync::SyncEventPayload::AgentRelayCancel {
            target_device_id,
            source_device_id,
            provider_id,
            account_uuid,
            msg_id,
          } => {
            if !cfg!(desktop)
              || local_device_id.is_empty()
              || target_device_id.trim() != local_device_id
              || source_device_id.trim() == local_device_id
            {
              continue;
            }
            if let Some(norm_uuid) = normalize_uuid(&account_uuid) {
              pending_cancels.push((
                AccountKey {
                  provider_id,
                  uuid: norm_uuid,
                },
                msg_id,
              ));
            }
          }
        }
      }

      let prev_cursor = locked.store.settings.webdav.sync_events_cursor;
      let cursor_advanced = max_seq > prev_cursor;
      if cursor_advanced {
        locked.store.settings.webdav.sync_events_cursor = max_seq;
      }
      if changed || cursor_advanced {
        let saved = if changed { locked.persist() } else { locked.persist_metadata() };
        if let Err(error) = saved {
          locked.store.settings.webdav.sync_events_cursor = prev_cursor;
          return Err(error);
        }
      }
      if max_seq > 0 {
        self.self_hosted_rt.advance_seq(max_seq);
      }
      locked.self_hosted_sync_status = self.self_hosted_rt.status();
      if changed {
        Some(Self::snapshot_from_locked(&locked))
      } else {
        None
      }
    };

    if let Some(snap) = snap_opt {
      self.emit_snapshot(app, &snap);
    }
    for (msg_id, relay_res) in pending_group_relay_results {
      if let Ok(mut map) = self.remote_group_relay_waiters.lock() {
        if let Some(tx) = map.remove(&msg_id) {
          let _ = tx.send(relay_res);
        }
      }
    }
    #[cfg(desktop)]
    for relay in pending_group_relays {
      let mgr_gr = Arc::clone(self);
      let app_gr = app.clone();
      tauri::async_runtime::spawn(async move {
        let (webdav_cfg, app_data_dir) = {
          let locked = mgr_gr.inner.lock().await;
          (
            locked.store.settings.webdav.clone(),
            locked.app_data_dir.clone(),
          )
        };
        let (prog_tx, mut prog_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let app_stream = app_gr.clone();
        let cfg_stream = webdav_cfg.clone();
        let rt_stream = Arc::clone(&mgr_gr.self_hosted_rt);
        let gid_stream = relay.group_id.clone();
        let mid_stream = relay.msg_id.clone();
        let key_stream = relay.member_key.clone();
        let name_stream = relay.ext.name.clone();
        let stream_handle = tauri::async_runtime::spawn(async move {
          let mut last_push = 0u64;
          while let Some(partial) = prog_rx.recv().await {
            let now = now_ms();
            if now.saturating_sub(last_push) < 2000 {
              continue;
            }
            last_push = now;
            let msg = GroupChatMessage {
              id: mid_stream.clone(),
              role: "assistant".to_string(),
              sender: Some(key_stream.clone()),
              sender_name: name_stream.clone(),
              content: partial,
              created_at_ms: now,
              status: GroupReplyStatus::Streaming,
              targets: Vec::new(),
              error: None,
              stage_label: Some("电脑端输出中…".to_string()),
              hop_depth: 0,
              auto_routed_channel: None,
              media: Vec::new(),
              pending_approval: None,
              remote_id: None,
              note_actions: Vec::new(),
              reply_to_id: None,
              task: None,
            };
            Self::spawn_self_hosted_event_push(
              &app_stream,
              &cfg_stream,
              &rt_stream,
              "group_message_upsert",
              format!("{}:{}", gid_stream, mid_stream),
              crate::self_hosted_sync::SyncEventPayload::GroupMessageUpsert {
                group_id: gid_stream.clone(),
                message: msg,
              },
            );
          }
        });

        let exec_res = match relay.ext.kind {
          ExternalAgentKind::LocalCli => {
            let mut cli_prompt = relay.full_prompt.clone();
            if !relay.attachments.is_empty() {
              if let Ok(cached_media) =
                Self::cache_user_upload_attachments(&app_data_dir, &relay.attachments)
              {
                if let Some(note) =
                  Self::format_cached_attachment_paths(&app_data_dir, &cached_media, false)
                {
                  cli_prompt = format!("{cli_prompt}\n\n{note}");
                }
              }
            }
            group_transport::execute_local_cli_turn(&relay.ext, &cli_prompt, |partial| {
              let _ = prog_tx.send(partial);
            })
            .await
          }
          ExternalAgentKind::OpenaiApi => {
            group_transport::execute_openai_api_turn_with_attachments(
              &relay.ext,
              &relay.system_section,
              &relay.user_section,
              &relay.attachments,
              |partial| {
                let _ = prog_tx.send(partial);
              },
            )
            .await
          }
        };
        drop(prog_tx);
        let _ = stream_handle.await;

        let final_msg = match exec_res {
          Ok(final_text) => {
            let dummy_pid = ProviderId::parse("api").unwrap_or_else(ProviderId::muse);
            let (clean_text, ext_media) = mgr_gr
              .process_reply_text_and_media(final_text, Vec::new(), &dummy_pid, None, "")
              .await;
            GroupChatMessage {
              id: relay.msg_id.clone(),
              role: "assistant".to_string(),
              sender: Some(relay.member_key.clone()),
              sender_name: relay.ext.name.clone(),
              content: clean_text,
              created_at_ms: now_ms(),
              status: GroupReplyStatus::Done,
              targets: Vec::new(),
              error: None,
              stage_label: None,
              hop_depth: 0,
              auto_routed_channel: None,
              media: ext_media,
              pending_approval: None,
              remote_id: None,
              note_actions: Vec::new(),
              reply_to_id: None,
              task: None,
            }
          }
          Err(err_text) => GroupChatMessage {
            id: relay.msg_id.clone(),
            role: "assistant".to_string(),
            sender: Some(relay.member_key.clone()),
            sender_name: relay.ext.name.clone(),
            content: String::new(),
            created_at_ms: now_ms(),
            status: GroupReplyStatus::Error,
            targets: Vec::new(),
            error: Some(err_text),
            stage_label: None,
            hop_depth: 0,
            auto_routed_channel: None,
            media: Vec::new(),
            pending_approval: None,
            remote_id: None,
            note_actions: Vec::new(),
            reply_to_id: None,
            task: None,
          },
        };
        let local_snap = {
          let mut locked = mgr_gr.inner.lock().await;
          let mut updated_local = false;
          if let Some(grp) = locked
            .store
            .group_chats
            .iter_mut()
            .find(|g| g.id == relay.group_id)
          {
            if let Some(existing) = grp.messages.iter_mut().find(|m| m.id == final_msg.id) {
              existing.content = final_msg.content.clone();
              existing.status = final_msg.status;
              existing.error = final_msg.error.clone();
              if !final_msg.media.is_empty() {
                existing.media = final_msg.media.clone();
              }
              updated_local = true;
            } else {
              grp.messages.push(final_msg.clone());
              grp.messages.sort_by_key(|m| m.created_at_ms);
              updated_local = true;
            }
            if updated_local {
              let _ = locked.persist_message(&final_msg.id);
            }
          }
          if updated_local {
            Some(Self::snapshot_from_locked(&locked))
          } else {
            None
          }
        };
        if let Some(snap) = local_snap {
          mgr_gr.emit_snapshot(&app_gr, &snap);
        }
        let sync_msg = Self::sanitize_sync_message_for_event(&final_msg);
        Self::spawn_self_hosted_event_push_with_media(
          &app_gr,
          &webdav_cfg,
          &mgr_gr.self_hosted_rt,
          Some(app_data_dir),
          "group_message_upsert",
          format!("{}:{}", relay.group_id, relay.msg_id),
          crate::self_hosted_sync::SyncEventPayload::GroupMessageUpsert {
            group_id: relay.group_id,
            message: sync_msg,
          },
        );
      });
    }
    #[cfg(not(desktop))]
    let _ = pending_group_relays;
    for (ap_id, decision) in pending_approvals {
      crate::desktop_tools::resolve_pending_desktop_approval(&ap_id, &decision);
    }
    for (key, msg_id) in pending_cancels {
      let mut matched_inflight = false;
      if let Ok(mut map) = self.direct_inflight_cancels.lock() {
        if let Some(tx) = map.remove(&(key.provider_id.clone(), key.uuid.clone(), msg_id.clone())) {
          matched_inflight = true;
          let _ = tx.send(());
        }
      }
      if matched_inflight {
        crate::desktop_tools::trigger_emergency_stop();
      }
      let _ = self.finalize_cancelled_direct_reply(app, &key, &msg_id).await;
    }
    for item in pending_dispatches {
      self.dispatch_direct_turn(
        app,
        item.key,
        None,
        None,
        Some(item.ext),
        item.content,
        item.attachments,
        None,
        None,
        item.context_prompt,
        Some(item.user_msg_id),
        item.assistant_msg_id,
        true,
      );
    }
    for (call_id, res) in pending_remote_result_ids {
      if let Ok(mut map) = self.remote_tool_waiters.lock() {
        if let Some(tx) = map.remove(&call_id) {
          let _ = tx.send(res);
        }
      }
    }
    if !immediate_tool_rejects.is_empty() || !pending_remote_tool_calls.is_empty() {
      let (webdav_cfg, cu_settings, local_dev_id) = {
        let locked = self.inner.lock().await;
        (
          locked.store.settings.webdav.clone(),
          locked.store.settings.computer_use.clone(),
          locked.store.settings.webdav.sync_device_id.clone(),
        )
      };
      for (call_id, source_device_id, err_text) in immediate_tool_rejects {
        Self::spawn_self_hosted_event_push(
          app,
          &webdav_cfg,
          &self.self_hosted_rt,
          "remote_tool_result",
          call_id.clone(),
          crate::self_hosted_sync::SyncEventPayload::RemoteToolResult {
            call_id,
            target_device_id: source_device_id,
            source_device_id: local_dev_id.clone(),
            ok: false,
            text: err_text,
            screenshot_jpeg_b64: None,
            outbound_file_name: None,
            outbound_file_blob_sha256: None,
            outbound_file_mime: None,
            outbound_file_size_bytes: None,
          },
        );
      }
      for call in pending_remote_tool_calls {
        crate::extensions::spawn_inbound_remote_tool_call(
          app.clone(),
          webdav_cfg.clone(),
          Arc::clone(&self.self_hosted_rt),
          cu_settings.clone(),
          local_dev_id.clone(),
          call,
        );
      }
    }
    Ok(applied_count)
  }

  pub(crate) async fn self_hosted_sync_pull_events_internal(
    self: &Arc<Self>,
    app: &AppHandle,
  ) -> Result<usize, String> {
    let _sync_guard = self.webdav_sync_lock.lock().await;
    let mut total_applied = 0usize;
    for _ in 0..20 {
      let (url, token, cursor) = {
        let locked = self.inner.lock().await;
        let w = &locked.store.settings.webdav;
        if w.provider != CloudSyncProvider::SelfHosted
          || w.url.trim().is_empty()
          || w.auth_token.trim().is_empty()
          || w.sync_passphrase.trim().chars().count() < 4
        {
          return Ok(total_applied);
        }
        (w.url.clone(), w.auth_token.clone(), w.sync_events_cursor)
      };

      let page =
        crate::self_hosted_sync::pull_events(app, &url, &token, cursor, 200).await?;
      self.self_hosted_rt.advance_seq(page.latest_seq);
      if page.events.is_empty() {
        break;
      }
      let next_cursor = page.events.iter().map(|e| e.seq).max().unwrap_or(cursor);
      let applied = self.apply_self_hosted_sync_events(app, page.events).await?;
      total_applied += applied;
      if !page.has_more || next_cursor <= cursor {
        break;
      }
    }
    Ok(total_applied)
  }

  #[allow(clippy::too_many_arguments)]
  pub async fn self_hosted_sync_auth(
    self: &Arc<Self>,
    app: &AppHandle,
    url: String,
    username: String,
    password: String,
    invite_code: Option<String>,
    sync_passphrase: String,
    is_register: bool,
    sync_realtime_enabled: bool,
  ) -> Result<ManagerSnapshot, String> {
    let _ = crate::sync_bundle::validate_sync_passphrase(&sync_passphrase)?;
    let initial_dev_id = {
      let mut locked = self.inner.lock().await;
      let prev = locked.store.settings.webdav.sync_device_id.clone();
      let dev_id = locked.store.settings.webdav.ensure_device_id();
      if locked.store.settings.webdav.sync_device_id != prev {
        locked.persist_or_notify(MessageWrites::Unchanged);
      }
      dev_id
    };
    let (local_dev_id, _) =
      crate::self_hosted_sync::resolve_stable_device_identity(app, &initial_dev_id).await;
    if local_dev_id != initial_dev_id {
      let mut locked = self.inner.lock().await;
      locked.store.settings.webdav.sync_device_id = local_dev_id.clone();
      locked.persist_or_notify(MessageWrites::Unchanged);
    }
    let (clean_url, auth) = crate::self_hosted_sync::auth_register_or_login(
      app,
      &url,
      &username,
      &password,
      invite_code.as_deref(),
      Some(&local_dev_id),
      is_register,
    )
    .await?;

    let (next_cfg, prev_local_has_data) = {
      let mut locked = self.inner.lock().await;
      let has_data = !locked.store.accounts.is_empty()
        || !locked.store.group_chats.is_empty()
        || !locked.store.cue_direct_chats.is_empty()
        || !locked.store.notes.is_empty()
        || !locked.store.external_agents.is_empty();
      let previous = locked.store.settings.webdav.clone();
      let previous_account = locked.store.cloud_account.clone();
      let mut next = previous.clone();
      let identity_changed = previous.provider != CloudSyncProvider::SelfHosted
        || previous.url.trim() != clean_url
        || previous.username.trim() != auth.username;
      next.provider = CloudSyncProvider::SelfHosted;
      next.url = clean_url.clone();
      next.username = auth.username.clone();
      next.password.clear();
      next.auth_token = auth.access_token.clone();
      next.sync_device_id = auth.device_id.clone();
      next.sync_passphrase = sync_passphrase;
      next.auto_sync_enabled = true;
      next.sync_realtime_enabled = sync_realtime_enabled;
      if identity_changed {
        next.sync_events_cursor = 0;
        next.last_remote_exported_at_ms = 0;
        locked.remote_hosts.clear();
      }
      next.last_sync_at_ms = now_ms();
      next.last_sync_status = if is_register {
        format!("已注册并登录自建账号 {}", auth.username)
      } else {
        format!("已登录自建账号 {}", auth.username)
      };
      locked.store.cloud_account = crate::storage::CloudAccountSession {
        server_url: clean_url,
        user_id: auth.user_id,
        username: auth.username,
        access_token: auth.access_token,
        device_id: auth.device_id,
        plan: if auth.plan.trim().is_empty() {
          "free".to_string()
        } else {
          auth.plan
        },
        plan_expires_at_ms: auth.plan_expires_at_ms,
        max_devices: 0,
        logged_in_at_ms: now_ms(),
      };
      locked.store.settings.webdav = next.clone();
      if let Err(err) = locked.persist_metadata() {
        locked.store.settings.webdav = previous;
        locked.store.cloud_account = previous_account;
        return Err(err);
      }
      (next, has_data)
    };

    self.reset_cloud_auto_push_backoff();
    self.run_cloud_auto_pull(app, false).await;
    let _ = self.self_hosted_sync_pull_events_internal(app).await;
    let remote_still_empty = {
      let locked = self.inner.lock().await;
      locked.store.settings.webdav.last_remote_exported_at_ms == 0
    };
    if prev_local_has_data && remote_still_empty {
      self.mark_store_dirty();
      let _ = self
        .run_cloud_auto_push(app, CloudAutoPushTrigger::Immediate)
        .await;
    }
    self.reset_cloud_auto_push_backoff();
    self
      .self_hosted_rt
      .sync_with_config(Arc::clone(self), app.clone(), next_cfg);
    let snap = self.get_snapshot().await;
    self.emit_snapshot(app, &snap);
    Ok(snap)
  }

  pub async fn self_hosted_sync_list_devices(
    &self,
    app: &AppHandle,
  ) -> Result<Vec<crate::self_hosted_sync::SelfHostedDeviceInfo>, String> {
    let (url, token) = {
      let locked = self.inner.lock().await;
      let w = &locked.store.settings.webdav;
      if w.provider != CloudSyncProvider::SelfHosted || w.auth_token.trim().is_empty() {
        return Err("请先登录自建同步账号".to_string());
      }
      (w.url.clone(), w.auth_token.clone())
    };
    crate::self_hosted_sync::list_devices(app, &url, &token).await
  }

  pub async fn self_hosted_sync_revoke_device(
    self: &Arc<Self>,
    app: &AppHandle,
    device_id: &str,
  ) -> Result<Vec<crate::self_hosted_sync::SelfHostedDeviceInfo>, String> {
    let (url, token, local_device_id) = {
      let locked = self.inner.lock().await;
      let w = &locked.store.settings.webdav;
      if w.provider != CloudSyncProvider::SelfHosted || w.auth_token.trim().is_empty() {
        return Err("请先登录自建同步账号".to_string());
      }
      (
        w.url.clone(),
        w.auth_token.clone(),
        w.sync_device_id.clone(),
      )
    };
    crate::self_hosted_sync::revoke_device(app, &url, &token, device_id).await?;
    if !local_device_id.is_empty() && device_id.trim() == local_device_id {
      let _ = self.self_hosted_sync_logout(app).await;
      return Ok(Vec::new());
    }
    crate::self_hosted_sync::list_devices(app, &url, &token).await
  }

  pub async fn self_hosted_sync_logout(
    &self,
    app: &AppHandle,
  ) -> Result<ManagerSnapshot, String> {
    let (url, token) = {
      let locked = self.inner.lock().await;
      let w = &locked.store.settings.webdav;
      (w.url.clone(), w.auth_token.clone())
    };
    if !url.trim().is_empty() && !token.trim().is_empty() {
      let _ = crate::self_hosted_sync::logout(app, &url, &token).await;
    }
    self.self_hosted_rt.stop();
    let snap = {
      let mut locked = self.inner.lock().await;
      locked.store.settings.webdav.auth_token.clear();
      locked.store.settings.webdav.last_sync_status = "已退出自建同步账号".to_string();
      if !url.trim().is_empty()
        && crate::self_hosted_sync::same_server_origin(&locked.store.cloud_account.server_url, &url)
      {
        locked.store.cloud_account = crate::storage::CloudAccountSession::default();
      }
      locked.remote_hosts.clear();
      locked.persist_metadata()?;
      locked.self_hosted_sync_status = self.self_hosted_rt.status();
      Self::snapshot_from_locked(&locked)
    };
    crate::welfare::invalidate_all_welfare_caches().await;
    self.emit_snapshot(app, &snap);
    Ok(snap)
  }

  pub async fn self_hosted_sync_pull_events_now(
    self: &Arc<Self>,
    app: &AppHandle,
  ) -> Result<ManagerSnapshot, String> {
    self.run_cloud_auto_pull(app, false).await;
    let applied = self.self_hosted_sync_pull_events_internal(app).await?;
    let snap = {
      let mut locked = self.inner.lock().await;
      locked.store.settings.webdav.last_sync_at_ms = now_ms();
      locked.store.settings.webdav.last_sync_status = if applied > 0 {
        format!("已同步 {applied} 条最新消息与变更")
      } else {
        "实时消息已是最新".to_string()
      };
      locked.persist_or_notify(MessageWrites::Unchanged);
      locked.self_hosted_sync_status = self.self_hosted_rt.status();
      Self::snapshot_from_locked(&locked)
    };
    self.emit_snapshot(app, &snap);
    Ok(snap)
  }

  #[cfg_attr(not(has_local_extensions), allow(dead_code))]
  pub async fn self_hosted_auth_token_for_server(&self, server_url: &str) -> Option<String> {
    let locked = self.inner.lock().await;
    let acct = &locked.store.cloud_account;
    if acct.is_logged_in()
      && crate::self_hosted_sync::same_server_origin(&acct.server_url, server_url)
    {
      return Some(acct.access_token.trim().to_string());
    }
    let w = &locked.store.settings.webdav;
    if w.provider != CloudSyncProvider::SelfHosted || w.auth_token.trim().is_empty() {
      return None;
    }
    if crate::self_hosted_sync::same_server_origin(&w.url, server_url) {
      Some(w.auth_token.trim().to_string())
    } else {
      None
    }
  }

  async fn resolve_logged_account_credentials(&self) -> Result<(String, String, String), String> {
    let locked = self.inner.lock().await;
    let acct = &locked.store.cloud_account;
    if acct.is_logged_in() {
      return Ok((
        acct.server_url.clone(),
        acct.access_token.clone(),
        acct.device_id.clone(),
      ));
    }
    let w = &locked.store.settings.webdav;
    if w.provider == CloudSyncProvider::SelfHosted
      && !w.url.trim().is_empty()
      && !w.auth_token.trim().is_empty()
    {
      return Ok((
        w.url.clone(),
        w.auth_token.clone(),
        w.sync_device_id.clone(),
      ));
    }
    Err("请先登录叠号账号".to_string())
  }

  pub async fn account_auth(
    self: &Arc<Self>,
    app: &AppHandle,
    server_url: Option<String>,
    username: String,
    password: String,
    invite_code: Option<String>,
    is_register: bool,
  ) -> Result<ManagerSnapshot, String> {
    let (resolved_url, initial_dev_id) = {
      let mut locked = self.inner.lock().await;
      let prev = locked.store.settings.webdav.sync_device_id.clone();
      let dev_id = locked.store.settings.webdav.ensure_device_id();
      if locked.store.settings.webdav.sync_device_id != prev {
        locked.persist_or_notify(MessageWrites::Unchanged);
      }
      let explicit = server_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
      let url = explicit
        .or_else(crate::self_hosted_sync::official_server_url)
        .or_else(|| {
          let u = locked.store.cloud_account.server_url.trim();
          (!u.is_empty()).then(|| u.to_string())
        })
        .or_else(|| {
          let w = &locked.store.settings.webdav;
          (w.provider == CloudSyncProvider::SelfHosted && !w.url.trim().is_empty())
            .then(|| w.url.trim().to_string())
        })
        .ok_or_else(|| "未配置服务器地址，请填写服务地址".to_string())?;
      (url, dev_id)
    };
    let (local_dev_id, _) =
      crate::self_hosted_sync::resolve_stable_device_identity(app, &initial_dev_id).await;
    if local_dev_id != initial_dev_id {
      let mut locked = self.inner.lock().await;
      locked.store.settings.webdav.sync_device_id = local_dev_id.clone();
      locked.persist_or_notify(MessageWrites::Unchanged);
    }

    let (clean_url, auth) = match crate::self_hosted_sync::auth_register_or_login(
      app,
      &resolved_url,
      &username,
      &password,
      invite_code.as_deref(),
      Some(&local_dev_id),
      is_register,
    )
    .await
    {
      Ok(v) => v,
      Err(err) => {
        crate::observability::log_event(
          "WARN",
          "auth",
          &format!("account_auth(register={is_register}) failed: {err}"),
        );
        return Err(err);
      }
    };
    crate::observability::record_feature(if is_register {
      "account.register"
    } else {
      "account.login"
    });

    let (rt_cfg, should_pull) = {
      let mut locked = self.inner.lock().await;
      let previous_account = locked.store.cloud_account.clone();
      let previous_webdav = locked.store.settings.webdav.clone();
      locked.store.cloud_account = crate::storage::CloudAccountSession {
        server_url: clean_url.clone(),
        user_id: auth.user_id,
        username: auth.username.clone(),
        access_token: auth.access_token.clone(),
        device_id: auth.device_id.clone(),
        plan: if auth.plan.trim().is_empty() {
          "free".to_string()
        } else {
          auth.plan
        },
        plan_expires_at_ms: auth.plan_expires_at_ms,
        max_devices: 0,
        logged_in_at_ms: now_ms(),
      };

      let (can_link_webdav, identity_changed) = {
        let w = &locked.store.settings.webdav;
        let same_origin = w.provider == CloudSyncProvider::SelfHosted
          && crate::self_hosted_sync::same_server_origin(&w.url, &clean_url);
        let has_active_other_sync = !w.url.trim().is_empty()
          && !same_origin
          && (!w.auth_token.trim().is_empty()
            || !w.password.trim().is_empty()
            || w.auto_sync_enabled);
        let can_link = !has_active_other_sync;
        let changed = w.provider != CloudSyncProvider::SelfHosted
          || !same_origin
          || w.username.trim() != auth.username;
        (can_link, changed)
      };
      let mut synced_cfg = None;
      let mut pull = false;
      if can_link_webdav {
        if identity_changed {
          locked.remote_hosts.clear();
        }
        let w = &mut locked.store.settings.webdav;
        w.provider = CloudSyncProvider::SelfHosted;
        w.url = clean_url.clone();
        w.username = auth.username.clone();
        w.password.clear();
        w.auth_token = auth.access_token.clone();
        w.sync_device_id = auth.device_id.clone();
        if identity_changed {
          w.auto_sync_enabled = false;
          w.sync_passphrase.clear();
          w.sync_events_cursor = 0;
          w.last_remote_exported_at_ms = 0;
        }
        w.last_sync_status = if is_register {
          format!("已注册并登录账号 {}", auth.username)
        } else {
          format!("已登录账号 {}", auth.username)
        };
        if w.auto_sync_enabled && w.sync_passphrase.trim().chars().count() >= 4 {
          synced_cfg = Some(w.clone());
          pull = true;
        }
      }

      if let Err(err) = locked.persist_metadata() {
        locked.store.cloud_account = previous_account;
        locked.store.settings.webdav = previous_webdav;
        return Err(err);
      }
      (synced_cfg, pull)
    };
    self.trigger_telemetry_flush();

    if should_pull {
      self.run_cloud_auto_pull(app, false).await;
      let _ = self.self_hosted_sync_pull_events_internal(app).await;
    }
    if let Some(cfg) = rt_cfg {
      self
        .self_hosted_rt
        .sync_with_config(Arc::clone(self), app.clone(), cfg);
    }

    crate::welfare::invalidate_all_welfare_caches().await;
    let snap = self.get_snapshot().await;
    self.emit_snapshot(app, &snap);
    Ok(snap)
  }

  pub async fn account_list_devices(
    &self,
    app: &AppHandle,
  ) -> Result<crate::self_hosted_sync::SelfHostedDevicesResponse, String> {
    let (url, token, dev_id) = self.resolve_logged_account_credentials().await?;
    let resp = match crate::self_hosted_sync::list_devices_with_profile(app, &url, &token).await {
      Ok(r) => r,
      Err(err) => {
        if err.contains("已失效") {
          let mut locked = self.inner.lock().await;
          locked.store.cloud_account = crate::storage::CloudAccountSession::default();
          locked.store.settings.webdav.auth_token.clear();
          let _ = locked.persist_metadata();
          let snap = Self::snapshot_from_locked(&locked);
          drop(locked);
          self.emit_snapshot(app, &snap);
        }
        return Err(err);
      }
    };
    let snap = {
      let mut locked = self.inner.lock().await;
      if !locked.store.cloud_account.is_logged_in() {
        locked.store.cloud_account.server_url = url;
        locked.store.cloud_account.access_token = token;
        locked.store.cloud_account.device_id = dev_id;
        locked.store.cloud_account.logged_in_at_ms = now_ms();
      }
      if !resp.username.trim().is_empty() {
        locked.store.cloud_account.username = resp.username.clone();
      }
      if !resp.plan.trim().is_empty() {
        locked.store.cloud_account.plan = resp.plan.clone();
      }
      locked.store.cloud_account.plan_expires_at_ms = resp.plan_expires_at_ms;
      locked.store.cloud_account.max_devices = resp.max_devices;
      let _ = locked.persist_metadata();
      Self::snapshot_from_locked(&locked)
    };
    self.emit_snapshot(app, &snap);
    Ok(resp)
  }

  pub async fn account_refresh_profile(
    &self,
    app: &AppHandle,
  ) -> Result<ManagerSnapshot, String> {
    let is_logged = {
      let locked = self.inner.lock().await;
      locked.store.cloud_account.is_logged_in()
        || (locked.store.settings.webdav.provider == CloudSyncProvider::SelfHosted
          && !locked.store.settings.webdav.url.trim().is_empty()
          && !locked.store.settings.webdav.auth_token.trim().is_empty())
    };
    if !is_logged {
      return Ok(self.get_snapshot().await);
    }
    let _ = self.account_list_devices(app).await?;
    Ok(self.get_snapshot().await)
  }

  pub async fn account_revoke_device(
    self: &Arc<Self>,
    app: &AppHandle,
    device_id: &str,
  ) -> Result<Vec<crate::self_hosted_sync::SelfHostedDeviceInfo>, String> {
    let (url, token, local_device_id) = self.resolve_logged_account_credentials().await?;
    crate::self_hosted_sync::revoke_device(app, &url, &token, device_id).await?;
    if !local_device_id.is_empty() && device_id.trim() == local_device_id {
      let _ = self.account_logout(app).await;
      return Ok(Vec::new());
    }
    Ok(self.account_list_devices(app).await?.devices)
  }

  pub async fn account_logout(&self, app: &AppHandle) -> Result<ManagerSnapshot, String> {
    let (url, token) = {
      let locked = self.inner.lock().await;
      let acct = &locked.store.cloud_account;
      if acct.is_logged_in() {
        (acct.server_url.clone(), acct.access_token.clone())
      } else {
        let w = &locked.store.settings.webdav;
        (w.url.clone(), w.auth_token.clone())
      }
    };
    if !url.trim().is_empty() && !token.trim().is_empty() {
      let _ = crate::self_hosted_sync::logout(app, &url, &token).await;
    }
    let snap = {
      let mut locked = self.inner.lock().await;
      locked.store.cloud_account = crate::storage::CloudAccountSession::default();
      let link_matches = !url.trim().is_empty()
        && locked.store.settings.webdav.provider == CloudSyncProvider::SelfHosted
        && crate::self_hosted_sync::same_server_origin(&locked.store.settings.webdav.url, &url);
      if link_matches {
        self.self_hosted_rt.stop();
        locked.store.settings.webdav.auth_token.clear();
        locked.store.settings.webdav.last_sync_status = "已退出账号登录".to_string();
        locked.remote_hosts.clear();
      }
      locked.persist_metadata()?;
      locked.self_hosted_sync_status = self.self_hosted_rt.status();
      Self::snapshot_from_locked(&locked)
    };
    crate::welfare::invalidate_all_welfare_caches().await;
    self.emit_snapshot(app, &snap);
    Ok(snap)
  }

  async fn resolve_optional_welfare_server_and_token(&self) -> (Option<String>, Option<String>) {
    let locked = self.inner.lock().await;
    let acct = &locked.store.cloud_account;
    if acct.is_logged_in() {
      return (
        Some(acct.server_url.clone()),
        Some(acct.access_token.clone()),
      );
    }
    let w = &locked.store.settings.webdav;
    if w.provider == CloudSyncProvider::SelfHosted && !w.url.trim().is_empty() {
      let tok = (!w.auth_token.trim().is_empty()).then(|| w.auth_token.clone());
      return (Some(w.url.clone()), tok);
    }
    (None, None)
  }

  pub async fn get_sponsors(&self, force: bool) -> crate::welfare::SponsorsPayload {
    let (fallback_url, token) = self.resolve_optional_welfare_server_and_token().await;
    crate::welfare::fetch_sponsors(fallback_url.as_deref(), token.as_deref(), force).await
  }

  pub async fn get_current_lottery(&self, force: bool) -> crate::welfare::LotteryCurrentPayload {
    let (fallback_url, token) = self.resolve_optional_welfare_server_and_token().await;
    crate::welfare::fetch_current_lottery(fallback_url.as_deref(), token.as_deref(), force).await
  }

  pub async fn get_my_wins(&self) -> crate::welfare::MyWinsPayload {
    let (fallback_url, token) = self.resolve_optional_welfare_server_and_token().await;
    crate::welfare::fetch_my_wins(fallback_url.as_deref(), token.as_deref()).await
  }

  pub async fn claim_lottery_win(
    &self,
    win_id: String,
  ) -> Result<crate::welfare::LotteryWinItem, String> {
    let (url, token, _) = self.resolve_logged_account_credentials().await?;
    crate::welfare::claim_lottery_win(&url, &token, &win_id).await
  }

  pub async fn join_lottery(
    &self,
    round_id: Option<String>,
  ) -> Result<crate::welfare::LotteryJoinResult, String> {
    let (url, token, _) = self.resolve_logged_account_credentials().await?;
    crate::welfare::join_lottery(&url, &token, round_id).await
  }

  pub async fn send_account_email_code(&self, email: String) -> Result<String, String> {
    let (url, token, _) = self.resolve_logged_account_credentials().await?;
    crate::welfare::send_account_email_code(&url, &token, &email).await
  }

  pub async fn bind_account_email(&self, email: String, code: String) -> Result<String, String> {
    let (url, token, _) = self.resolve_logged_account_credentials().await?;
    crate::welfare::bind_account_email(&url, &token, &email, &code).await
  }
}
