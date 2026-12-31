//! Active context accounting and canonical request snapshots.

use super::Session;
use crate::context::skill_receipts::InvokedSkillContent;
use crate::runtime_values::RuntimeString;
use crate::sync_ext::MutexExt;

impl Session {
    pub(crate) fn compaction_output_sink(
        &self,
    ) -> Option<crate::context::compact::full_compact::CompactionOutputSink> {
        let session = std::sync::Arc::downgrade(&self.snapshot.resolve_self()?);
        Some(std::sync::Arc::new(move |message| {
            let session = session.clone();
            Box::pin(async move {
                if let Some(session) = session.upgrade() {
                    let prepared = match session.persistence.rollout() {
                        Some(rollout) => match rollout.prepare_append().await {
                            Ok(prepared) => Some(prepared),
                            Err(error) => {
                                tracing::warn!(%error, "Compaction output persistence failed");
                                return;
                            }
                        },
                        None => None,
                    };
                    session.push_history(message.clone());
                    if let Some(prepared) = prepared {
                        prepared.commit(crate::schemas::rollout::RolloutItem::Message { message });
                    }
                }
            })
        }))
    }

    pub(crate) fn context_window(&self) -> crate::context::window_usage::ContextWindowUsage {
        let rollout = self.persistence.rollout().cloned();
        crate::context::window_usage::ContextWindowUsage::with_update_gate(
            self.turn.context_window_usage.clone(),
            std::sync::Arc::new(move |state| {
                let rollout = rollout.clone();
                Box::pin(async move {
                    if let Some(rollout) = rollout {
                        rollout
                            .append_event(
                                crate::context::window_usage::WINDOW_USAGE_EVENT.into(),
                                Some(crate::store::session_store::AppendEventOptions {
                                    turn_id: None,
                                    payload: Some(crate::context::window_usage::encode(&state)),
                                }),
                            )
                            .await;
                    }
                })
            }),
            self.turn.context_window_update_gate.clone(),
        )
    }

    pub(crate) async fn reset_context_window(&self, active_tokens: u64) {
        self.context_window().reset(active_tokens).await;
    }

    pub(crate) async fn persist_context_usage_checkpoint(&self) {
        if let Some(rollout) = self.persistence.rollout() {
            rollout
                .append_event(
                    crate::context::usage_checkpoint::CONTEXT_USAGE_ROLLOUT_EVENT.into(),
                    Some(crate::store::session_store::AppendEventOptions {
                        turn_id: None,
                        payload: Some(crate::context::usage_checkpoint::encode_checkpoint(
                            self.turn.padded_countdown_spend(),
                        )),
                    }),
                )
                .await;
        }
    }

    pub(crate) fn restore_context_usage_checkpoint(
        &self,
        items: &[crate::schemas::rollout::RolloutItem],
    ) {
        *self.turn.context_window_usage.lock().unwrap() = crate::context::window_usage::restore(
            items,
            crate::context::compact::policy::hard_block_threshold(&self.config) as u64,
        );
        self.turn
            .restore_context_usage(crate::context::usage_checkpoint::checkpoint_from_rollout(
                items,
            ));
    }

    pub(crate) async fn rebuild_compaction_context(
        &self,
        config: &crate::schemas::config::ResolvedConfig,
        mut history: Vec<crate::schemas::message::Message>,
        signal: &crate::types::abort::AbortSignal,
    ) -> Vec<crate::schemas::message::Message> {
        use crate::schemas::{
            content::{ContentBlock, HarnessEnvelope, TextBlock},
            message::{Message, UserMessage},
        };
        let request = self.manual_compaction_request(config, &history).await;
        history = request.messages;
        let task_list_id = self.task_list_id();
        if let Some(providers) = self.reminder_providers.get() {
            for provider in providers
                .iter()
                .filter(|provider| provider.retained_context())
            {
                let context = crate::types::reminder::ReminderContext {
                    messages: history.clone(),
                    cwd: self.cwd_now(),
                    task_list_id: Some(task_list_id.clone()),
                    task_plan: Some(crate::tasks::task_store::TaskPlanBinding::capture(
                        &task_list_id,
                    )),
                    signal: Some(signal.clone()),
                    plan_file_path: self.plan_file_context(None).map(|plan| plan.path),
                    plan_file_exists: None,
                    has_task_tool: self
                        .current_tools()
                        .iter()
                        .any(|tool| tool.name() == "task"),
                };
                if let Some(messages) = provider.retained_messages(&context).await {
                    for message in messages {
                        if !history.iter().any(|existing| {
                            super::message_uuid(existing) == super::message_uuid(&message)
                        }) {
                            history.push(message);
                        }
                    }
                } else if let Some(text) = provider
                    .reminder_with_context_window(&context, config.context_window)
                    .await
                {
                    history.push(Message::User(UserMessage {
                        uuid: (self.deps.uuid)().into(),
                        is_meta: Some(true),
                        question_answer: None,
                        content: vec![ContentBlock::Text(TextBlock {
                            text,
                            citations: None,
                            harness_envelope: Some(HarnessEnvelope::SystemReminder),
                            message_id: None,
                            phase: None,
                        })],
                    }));
                }
            }
        }
        {
            let bundle = self.inference_snapshot();
            let profile = crate::provider::behavior::resolve_provider_behavior_profile(
                Some(bundle.provider.info()),
                &config.model,
            );
            let usable_window = crate::context::compact::policy::usable_context_window(config);
            let running_registry = self
                .snapshot
                .resolve_self()
                .map(|session| session.background_task_registry_in_context(None, None));
            let running = crate::context::retained_fragments::RunningTasksSection::new(
                running_registry.as_ref(),
            );
            let surfaced = {
                let surfaced_tools = self.surfaced_tools.lock_recover().clone();
                let tools = self.current_tools();
                let native_active = bundle
                    .provider
                    .native_deferred_loading_active(&config.model);
                let static_dispatch =
                    crate::engine::query::request::static_deferred_dispatch_active(
                        config,
                        &tools,
                        true,
                        native_active,
                    );
                crate::context::retained_fragments::SurfacedToolsSection::new(
                    &tools,
                    &surfaced_tools,
                    static_dispatch,
                )
            };
            let is_side_task =
                self.meta.role == Some(crate::schemas::rollout::SessionRole::SideTask);
            let skills_snapshot = if is_side_task {
                Vec::new()
            } else {
                self.invoked_skills_snapshot(None)
            };
            let invoked_skills = crate::context::retained_fragments::InvokedSkillsSection::new(
                &skills_snapshot,
                &history,
                usable_window,
            );
            let recent_files = crate::context::retained_fragments::RecentWorkingFilesSection::new(
                (!is_side_task).then_some(
                    self.file_state.as_ref() as &dyn crate::types::file_state::FileStateCache
                ),
                &history,
                usable_window,
            );
            crate::context::retained_fragments::reinject_retained_fragments(
                &mut history,
                &[&running, &surfaced, &invoked_skills, &recent_files],
                &|| (self.deps.uuid)(),
                &profile,
            );
        }
        crate::context::compact::full_compact::place_retained_context(&mut history);
        history
    }

    pub(crate) async fn manual_compaction_request(
        &self,
        config: &crate::schemas::config::ResolvedConfig,
        history: &[crate::schemas::message::Message],
    ) -> crate::types::provider::ModelRequest {
        use crate::sync_ext::RwLockExt;
        use crate::types::provider::{
            ModelRequest, SystemPromptPart, ThinkingConfig, ThinkingContextPolicy,
        };

        self.refresh_workspace_instruction_cache();
        let provider = self.system_prompt_provider.read_recover().clone();
        let mut parts = provider().await;
        let bundle = self.inference_snapshot();
        let pool = self.current_tools();
        let native_active = bundle
            .provider
            .native_deferred_loading_active(&config.model);
        let tools = if crate::engine::query::request::static_deferred_dispatch_active(
            config,
            &pool,
            true,
            native_active,
        ) {
            crate::engine::query::request::static_deferred_visible_tool_specs(
                &pool,
                &config.disabled_tools,
            )
        } else {
            let surfaced = self.surfaced_tools.lock_recover().clone();
            crate::engine::query::visible_tool_specs(
                &pool,
                &surfaced,
                &crate::tools::pool::to_tool_specs(&pool),
            )
        };
        if tools.iter().any(|tool| tool.name == "advisor") {
            let boundary = parts
                .iter()
                .position(|part| {
                    part.cache_scope != Some(crate::types::provider::CacheScope::Global)
                })
                .unwrap_or(parts.len());
            let guidance_metadata = bundle.provider.model_metadata(&config.model);
            let guidance_fragments = crate::prompt_catalog::ModelFragments::for_config(
                config,
                guidance_metadata.model_messages.as_ref(),
            );
            parts.insert(
                boundary,
                crate::context::system_prompt::advisor_guidance_with(
                    &guidance_fragments.advisor_guidance(),
                ),
            );
        }
        if self.system_prompt_is_default {
            for part in &mut parts {
                if part.name == "env" {
                    part.text = crate::context::env_info::environment_block(
                        &self.cwd_now(),
                        config,
                        crate::context::env_info::EnvBlockOptions {
                            plat: None,
                            shell: None,
                            model: Some(config.model.clone()),
                            is_worktree: self.workspace.is_in_worktree(),
                            windows_shell: None,
                        },
                    );
                }
            }
        }

        if let Some(part) = self.plugin_mcp_instruction_snapshot() {
            parts.push(part);
        }
        if let Some(definition) = &self.root_agent_definition {
            for (name, text) in [
                (
                    "agent-role",
                    definition
                        .prompt
                        .as_ref()
                        .or(definition.system_prompt.as_ref()),
                ),
                (
                    "agent-critical",
                    definition.critical_system_reminder.as_ref(),
                ),
            ] {
                if let Some(text) = text {
                    parts.push(SystemPromptPart {
                        name: name.into(),
                        text: text.clone(),
                        cacheable: Some(true),
                        cache_scope: None,
                    });
                }
            }
        }
        if let Some(dir) = self.memory_roots.main() {
            if let Some(host) = &self.agent_memory_host {
                self.sync_agent_memory(
                    host.as_ref(),
                    "main",
                    crate::memory::agent_memory::AgentMemoryScope::Project,
                    dir,
                )
                .await;
            }
            let text = crate::memory::agent_memory::build_agent_memory_prompt_text(
                "main",
                crate::memory::agent_memory::AgentMemoryScope::Project,
                dir,
            )
            .await;
            if !text.is_empty() {
                parts.push(SystemPromptPart {
                    name: "memory".into(),
                    text: text.into(),
                    cacheable: None,
                    cache_scope: None,
                });
            }
        }
        if self.meta.role.as_ref() == Some(&crate::schemas::rollout::SessionRole::SideTask) {
            parts.push(SystemPromptPart {
                name: "side-task".into(),
                text: super::SIDE_TASK_SYSTEM_PROMPT.into(),
                cacheable: None,
                cache_scope: None,
            });
        }
        parts.retain(|part| part.name != "collaboration-mode");
        let collaboration_metadata = bundle.provider.model_metadata(&config.model);
        parts.push(crate::planning::instructions::instruction_part(
            config,
            self.collaboration_mode(),
            collaboration_metadata.model_messages.as_ref(),
        ));
        let (system, messages) =
            crate::context::instruction_policy::project_workspace_instructions(&parts, history);
        let messages = crate::context::runtime_reminders::without_steps(&messages);
        let policy = self.runtime_policy_snapshot();
        let permission = self.permission_context_for_policy(&policy);
        let mut context = super::bare_tool_context(
            self.process_context.clone(),
            self.background_processes.clone(),
            self.cwd_now(),
            crate::types::abort::AbortSignal::new(),
            self.file_state.clone(),
            permission,
            policy.sandbox_backend.clone(),
        );
        policy.apply_to_context(&mut context);
        context.planning_read_only =
            self.collaboration_mode() == crate::planning::CollaborationMode::Plan;
        let profile = crate::provider::behavior::resolve_provider_behavior_profile(
            Some(bundle.provider.info()),
            &config.model,
        );
        let delegation = crate::engine::query::orchestration::DelegationBinding {
            model: Some(&config.model),
            family: profile.family,
            source_kind: config
                .model_source
                .as_ref()
                .and_then(|source| source.source.as_deref()),
            ..Default::default()
        };
        let system = crate::engine::query::finalize_instruction_system(
            system,
            &context,
            self.approval_handler.is_some(),
            config.ultra_mode,
            self.meta.role != Some(crate::schemas::rollout::SessionRole::SideTask),
            &tools,
            None,
            &profile,
            &delegation,
        );
        let tools = crate::provider::behavior::render_tool_specs_for_behavior(&tools, &profile);
        ModelRequest {
            supports_image_detail_original: false,
            model: config.model.clone(),
            image_limits: None,
            max_media_blocks: None,
            system,
            messages,
            tools,
            native_deferred_tools: None,
            deferred_tools: Vec::new(),
            surfaced_deferred_names: Vec::new(),
            wire_caps: self.tool_freeze_state.deferred_announcements_wire_caps(),
            frozen_tools: None,
            frozen_instructions: None,
            tool_inventory_events: Vec::new(),
            tool_choice: None,
            max_output_tokens: config.max_output_tokens.unwrap_or(20_000),
            task_budget: None,
            output_schema: None,
            web_search: None,
            thinking: config.thinking.then_some(ThinkingConfig::Adaptive),
            effort: config.effort.clone(),
            model_verbosity: config.model_verbosity,
            reasoning_summary: config.reasoning_summary,
            skip_cache_write: Some(true),
            cache_ttl: self.effective_session_cache_ttl(config),
            cache_domain: None,
            cache_key: Some(self.id.clone()),
            context_management: config.context_management.clone(),
            context_hints: None,
            // Read (never advance) the cold latch so this request declares the
            // same thinking policy the main thread is caching against.
            thinking_context: (config.thinking && config.manage_thinking_context).then_some(
                if self.turn.thinking_context_cold() {
                    ThinkingContextPolicy::KeepMostRecentTurn
                } else {
                    ThinkingContextPolicy::KeepAll
                },
            ),
        }
    }

    pub(crate) fn record_invoked_skill_content(
        &self,
        agent: Option<RuntimeString>,
        path: &RuntimeString,
        content: &RuntimeString,
    ) {
        let should_persist = {
            let mut cache = self.memory_roots.invoked_skill_content.lock_recover();
            let entries = cache.entry(agent.clone()).or_default();
            let already_latest = entries.last().is_some_and(|entry| entry.path == *path);
            entries.retain(|entry| entry.path != *path);
            entries.push(InvokedSkillContent {
                path: path.clone(),
                content: content.clone(),
            });
            if entries.len() > 32 {
                entries.drain(..entries.len() - 32);
            }
            agent.is_none() && !path.is_empty() && !already_latest
        };
        if should_persist {
            if let Some(rollout) = self.persistence.rollout().cloned() {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let mut payload = crate::runtime_values::RuntimeObject::new();
                    payload.insert(
                        "path",
                        crate::runtime_values::RuntimeJson::String(path.clone()),
                    );
                    handle.spawn(async move {
                        rollout
                            .append_event(
                                INVOKED_SKILL_ROLLOUT_EVENT.into(),
                                Some(crate::store::session_store::AppendEventOptions {
                                    turn_id: None,
                                    payload: Some(crate::runtime_values::RuntimeJson::Object(
                                        payload,
                                    )),
                                }),
                            )
                            .await;
                    });
                }
            }
        }
    }

    /// Restore previously invoked skill paths from the session rollout after a
    /// restart or fork. Re-hydrates file contents from disk when the skill file
    /// still exists (respecting host credential read protection), and keeps the
    /// path with empty content when the file is missing so post-compaction
    /// restoration still emits a lightweight re-read reminder.
    pub(crate) fn restore_invoked_skills_from_rollout(
        &self,
        raw_items: &[crate::schemas::rollout::RolloutItem],
        is_side_task: bool,
    ) {
        if is_side_task {
            return;
        }
        let paths = invoked_skill_paths_from_rollout(raw_items, is_side_task);
        if paths.is_empty() {
            return;
        }
        const MAX_RESTORED_SKILL_FILE_BYTES: u64 = 256 * 1024;
        let restored: Vec<InvokedSkillContent> = paths
            .into_iter()
            .filter(|path| {
                !crate::fs::host_credentials::is_protected_host_credential_path(
                    &crate::runtime_values::RuntimePath::from(path.clone()),
                )
            })
            .map(|path| {
                let content = crate::fs::node_path::project_runtime_path(
                    &crate::runtime_values::RuntimePath::from(path.clone()),
                    "skill path",
                )
                .ok()
                .and_then(|os_path| {
                    let meta = std::fs::metadata(&os_path).ok()?;
                    if !meta.is_file() || meta.len() > MAX_RESTORED_SKILL_FILE_BYTES {
                        return None;
                    }
                    std::fs::read_to_string(&os_path).ok()
                })
                .map(RuntimeString::from)
                .unwrap_or_default();
                InvokedSkillContent { path, content }
            })
            .collect();
        if restored.is_empty() {
            return;
        }
        let mut cache = self.memory_roots.invoked_skill_content.lock_recover();
        let entries = cache.entry(None).or_default();
        for entry in restored {
            entries.retain(|existing| existing.path != entry.path);
            entries.push(entry);
        }
        if entries.len() > 32 {
            entries.drain(..entries.len() - 32);
        }
    }

    pub(crate) fn has_invoked_skill_content(&self, path: &RuntimeString) -> bool {
        let cache = self.memory_roots.invoked_skill_content.lock_recover();
        cache
            .get(&None)
            .is_some_and(|entries| entries.iter().any(|entry| entry.path == *path))
    }

    pub(crate) fn invoked_skills_snapshot(
        &self,
        agent: Option<RuntimeString>,
    ) -> Vec<InvokedSkillContent> {
        let cache = self.memory_roots.invoked_skill_content.lock_recover();
        cache.get(&agent).cloned().unwrap_or_default()
    }
}

pub(crate) const INVOKED_SKILL_ROLLOUT_EVENT: &str = "skill_invoked";

/// Recover deduplicated invoked skill paths (most-recently-invoked last, capped
/// at 32) from retained rollout events after folding any `Rollback` rewinds.
pub(crate) fn invoked_skill_paths_from_rollout(
    raw_items: &[crate::schemas::rollout::RolloutItem],
    is_side_task: bool,
) -> Vec<RuntimeString> {
    let mut out: Vec<RuntimeString> = Vec::new();
    for (_, item) in crate::engine::agent::fold_retained_rollout_items(raw_items, is_side_task) {
        let crate::schemas::rollout::RolloutItem::Event(ev) = item else {
            continue;
        };
        if ev.event != INVOKED_SKILL_ROLLOUT_EVENT {
            continue;
        }
        let Some(obj) = ev.payload.as_ref().and_then(|p| p.as_object()) else {
            continue;
        };
        if let Some(crate::runtime_values::RuntimeJson::String(path)) = obj.get("path") {
            if !path.is_empty() {
                out.retain(|existing| existing != path);
                out.push(path.clone());
            }
        }
    }
    if out.len() > 32 {
        out.drain(..out.len() - 32);
    }
    out
}
