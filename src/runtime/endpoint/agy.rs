//! Antigravity CLI uses `-p --output-format stream-json`, not ACP v1.
mod guest;
mod stream;
mod transcript;

use crate::core::config::AppConfig;
use crate::runtime::common::{
    compose_runtime_prompt, is_cancelled,
    process::{apply_runtime_env, resolve_ask_cwd, run_command_cancellable, sanitize_cli_arg},
    resolve_success_response,
};
use crate::runtime::{
    AgentError, AgentFuture, AgentReply, AgentRequest, AgentRuntime, GuestScope, RuntimeBackend,
    StreamChunk,
};
use guest::guest_conversation_has_ephemeral_workspace;
use guest::{
    build_guest_scoped_settings, build_guest_skills_only_settings, ensure_guest_keychain_link,
    sync_guest_skills_dir,
};
use serde::Deserialize;
use std::path::Path;
use std::process::Stdio;
use stream::{
    AskExecError, compute_stream_idle_budget, plan_stream_idle_retry, run_ask_command_streaming,
};
use tokio::process::Command;
use tokio::sync::{mpsc, watch};

use transcript::{extract_final_turn_response, latest_compaction_step};

#[derive(Debug, Deserialize)]
struct AgyJsonResponse {
    conversation_id: Option<String>,
    status: Option<String>,
    response: Option<String>,
    error: Option<String>,
    #[serde(default)]
    denied_actions: Option<Vec<serde_json::Value>>,
}

fn summarize_denied_actions(denied: &[serde_json::Value]) -> String {
    let mut parts = Vec::new();
    for item in denied.iter().take(4) {
        let label = item
            .get("tool")
            .or_else(|| item.get("action"))
            .or_else(|| item.get("command"))
            .or_else(|| item.get("name"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| truncate_err(&item.to_string()));
        parts.push(label);
    }
    if parts.is_empty() {
        "未授权工具调用".to_string()
    } else {
        parts.join(", ")
    }
}

fn build_denied_recovery_prompt(denied: &[serde_json::Value]) -> String {
    let summary = summarize_denied_actions(denied);
    format!(
        "[工具权限反馈：上一轮尝试的操作（{summary}）被只读权限拦截了。请不要直接放弃，换其他允许的只读思路（例如 search_web、本轮已提供的白名单只读命令，或结合刚才已经查到的信息）继续完成对用户的回答；只有当用户本身确实在要求执行写操作或越权操作时，才用自然温和的口吻直接告诉对方当前没有对应权限。]"
    )
}

pub struct AgyRunner {
    cfg: AppConfig,
}

impl AgyRunner {
    pub fn new(cfg: AppConfig) -> Self {
        if let Some(ref guest_home) = cfg.guest_home {
            let _ = ensure_guest_keychain_link(guest_home);
            let source_dir = cfg.guest_skills_source_dir();
            let staging_dir = cfg.guest_skills_staging_dir();
            let allowed = cfg.guest_allowed_skills();
            match sync_guest_skills_dir(&source_dir, &staging_dir, guest_home, &allowed) {
                Ok(synced) => {
                    eprintln!("[agy] synced guest skills ({}): {:?}", synced.len(), synced);
                }
                Err(err) => {
                    eprintln!("[agy] guest skills sync failed: {err}");
                }
            }
        }
        Self { cfg }
    }

    fn apply_env(&self, cmd: &mut Command, uses_owner_storage: bool) {
        if let Some(ref threshold) = self.cfg.auto_compact_override
            && !threshold.trim().is_empty()
        {
            cmd.env("AGY_CLI_AUTO_COMPACT_OVERRIDE", threshold.trim());
        }
        // Prevent agy from switching to file-based token storage if madoka was launched via SSH.
        cmd.env_remove("SSH_CONNECTION");
        cmd.env_remove("SSH_CLIENT");
        cmd.env_remove("SSH_TTY");
        if !uses_owner_storage && let Some(ref guest_home) = self.cfg.guest_home {
            let _ = ensure_guest_keychain_link(guest_home);
            cmd.env("HOME", guest_home);
        }
    }

    pub async fn list_models(
        &self,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> Result<String, AgentError> {
        let mut cmd = Command::new(&self.cfg.agy_bin);
        cmd.arg("models")
            .current_dir(&self.cfg.guest_cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        self.apply_env(&mut cmd, true);
        apply_runtime_env(&mut cmd, &self.cfg, None);

        let output = run_command_cancellable(
            &mut cmd,
            20,
            "启动 agy models 失败",
            "agy models 超时".to_string(),
            &mut cancel_rx,
        )
        .await?;

        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        if !output.status.success() {
            return Err(AgentError::Failed(format!("agy models 失败: {stderr}")));
        }
        Ok(if stdout.is_empty() { stderr } else { stdout })
    }

    async fn run_turn(
        &self,
        req: AgentRequest<'_>,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> Result<AgentReply, AgentError> {
        let AgentRequest {
            is_owner,
            conversation_id,
            model,
            last_compaction_step,
            turns_since_soul,
            progress_file,
            ref stream_tx,
            ..
        } = req;
        if is_cancelled(&cancel_rx) {
            return Err(AgentError::Cancelled);
        }

        let uses_owner_storage = req.uses_owner_storage();
        let cwd: &Path = resolve_ask_cwd(is_owner, &self.cfg.owner_cwd, &self.cfg.guest_cwd);

        let effective_conv_id =
            conversation_id.filter(|id| uses_owner_storage || !self.stale_guest_session(id));
        let is_new_session = effective_conv_id.is_none();
        let pre_compaction_step = effective_conv_id.and_then(|cid| {
            latest_compaction_step(cid, uses_owner_storage, self.cfg.guest_home.as_deref())
        });
        let compacted = match (pre_compaction_step, last_compaction_step) {
            (Some(cur), Some(prev)) => cur > prev,
            (Some(_), None) => true,
            _ => false,
        };
        let (effective_prompt, injected_soul_hash) =
            compose_runtime_prompt(&self.cfg, &req, is_new_session, compacted);
        let injected_compaction_step = if injected_soul_hash.is_some() {
            eprintln!(
                "[soul] full injection (new={} compacted={} pre_cp={:?} last_cp={:?} turns_since={})",
                is_new_session,
                compacted,
                pre_compaction_step,
                last_compaction_step,
                turns_since_soul
            );
            Some(pre_compaction_step.unwrap_or(0))
        } else {
            None
        };

        let mut current_conv_id = effective_conv_id.map(str::to_string);
        let mut current_prompt = effective_prompt;
        let mut net_recovered_once = false;
        let mut parsed_opt: Option<AgyJsonResponse> = None;

        for attempt in 0..=2usize {
            let idle_budget =
                compute_stream_idle_budget(self.cfg.stream_idle_timeout_secs, model, attempt);
            let mut cmd =
                self.build_ask_command(&req, cwd, &current_prompt, current_conv_id.as_deref());
            match self
                .execute_ask_command_streaming(
                    &mut cmd,
                    idle_budget,
                    progress_file,
                    stream_tx.as_ref(),
                    &mut cancel_rx,
                )
                .await
            {
                Ok(p) => {
                    parsed_opt = Some(p);
                    break;
                }
                Err(AskExecError::Cancelled) => return Err(AgentError::Cancelled),
                Err(AskExecError::StreamIdleTimeout(info)) => {
                    if attempt < 2 && !is_cancelled(&cancel_rx) {
                        if let Some(tx) = stream_tx {
                            let _ = tx.send(StreamChunk::Reset);
                        }
                        eprintln!(
                            "[stream-watchdog] attempt={} idle {}s > {}s (conv={:?} user_input_persisted={} saw_work={}) -> recovering & retrying",
                            attempt + 1,
                            info.elapsed_secs,
                            idle_budget,
                            info.conversation_id
                                .as_deref()
                                .or(current_conv_id.as_deref()),
                            info.user_input_persisted,
                            info.saw_any_work_step
                        );
                        let _ = self
                            .try_network_recovery("stream idle watchdog timeout", &mut cancel_rx)
                            .await?;
                        let (next_conv_id, next_prompt, mode_label) = plan_stream_idle_retry(
                            &info,
                            current_conv_id.as_deref(),
                            &current_prompt,
                        );
                        let next_budget = compute_stream_idle_budget(
                            self.cfg.stream_idle_timeout_secs,
                            model,
                            attempt + 1,
                        );
                        eprintln!(
                            "[stream-watchdog] retrying attempt={} idle_budget={}s mode={} conv={:?}",
                            attempt + 2,
                            next_budget,
                            mode_label,
                            next_conv_id.as_deref()
                        );
                        current_conv_id = next_conv_id;
                        current_prompt = next_prompt;
                        continue;
                    }
                    return Err(AgentError::Failed(format!(
                        "Antigravity 流式响应空闲超时（>{}s）",
                        info.elapsed_secs
                    )));
                }
                Err(AskExecError::Failed(err_msg)) => {
                    if !net_recovered_once
                        && is_recoverable_network_error(&err_msg)
                        && !is_cancelled(&cancel_rx)
                    {
                        net_recovered_once = true;
                        if let Some(tx) = stream_tx {
                            let _ = tx.send(StreamChunk::Reset);
                        }
                        eprintln!("[net-recover] caught recoverable agy error: {err_msg}");
                        if self.try_network_recovery(&err_msg, &mut cancel_rx).await? {
                            continue;
                        }
                    }
                    return Err(AgentError::Failed(err_msg));
                }
            }
        }
        let parsed = parsed_opt.ok_or_else(|| {
            AgentError::Failed("Antigravity 多次重试后仍未返回有效结果".to_string())
        })?;
        let conv_id = parsed.conversation_id.clone().unwrap_or_default();
        let denied = parsed.denied_actions.as_deref().unwrap_or(&[]);
        let has_denied = !denied.is_empty();
        let trimmed_resp = parsed
            .response
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if has_denied {
            eprintln!(
                "[agy-denied] is_owner={is_owner} conv_id={conv_id} has_resp={} denied={}",
                trimmed_resp.is_some(),
                summarize_denied_actions(denied)
            );
        }

        // Defense-in-depth fallback: if a guest turn still hits a hard permission wall and exits
        // with an empty response (e.g. hook missed or timed out), feed the denial back into the
        // same conversation once so the agent can pivot to allowed read-only tools or decline in character.
        if !is_owner && trimmed_resp.is_none() && has_denied && !conv_id.is_empty() {
            if let Some(tx) = stream_tx {
                let _ = tx.send(StreamChunk::Reset);
            }
            let recovery_prompt = build_denied_recovery_prompt(denied);
            let mut retry_cmd = self.build_ask_command(&req, cwd, &recovery_prompt, Some(&conv_id));
            let denied_idle_budget =
                compute_stream_idle_budget(self.cfg.stream_idle_timeout_secs, model, 0);
            let retry = self
                .execute_ask_command_streaming(
                    &mut retry_cmd,
                    denied_idle_budget,
                    None,
                    stream_tx.as_ref(),
                    &mut cancel_rx,
                )
                .await;
            if matches!(retry, Err(AskExecError::Cancelled)) {
                return Err(AgentError::Cancelled);
            }
            if let Ok(retry_parsed) = retry {
                let retry_conv_id = retry_parsed
                    .conversation_id
                    .filter(|s| !s.is_empty())
                    .unwrap_or(conv_id);
                let retry_has_denied = retry_parsed
                    .denied_actions
                    .as_deref()
                    .is_some_and(|v| !v.is_empty());
                let retry_refined = extract_final_turn_response(
                    &retry_conv_id,
                    false,
                    self.cfg.guest_home.as_deref(),
                );
                let retry_raw = retry_refined
                    .as_deref()
                    .or(retry_parsed.response.as_deref());
                return Ok(AgentReply {
                    conversation_id: retry_conv_id,
                    response: resolve_success_response(retry_raw, retry_has_denied || has_denied),
                    injected_soul_hash,
                    injected_compaction_step,
                });
            }
        }

        let refined = extract_final_turn_response(
            &conv_id,
            uses_owner_storage,
            self.cfg.guest_home.as_deref(),
        );
        if let (Some(clean), Some(raw)) = (refined.as_deref(), trimmed_resp)
            && clean != raw
        {
            eprintln!(
                "[agy] refined multi-step response via transcript for conv={} (raw_len={} -> clean_len={})",
                conv_id,
                raw.len(),
                clean.len()
            );
        }
        let chosen_raw = refined.as_deref().or(parsed.response.as_deref());
        Ok(AgentReply {
            conversation_id: conv_id,
            response: resolve_success_response(chosen_raw, has_denied),
            injected_soul_hash,
            injected_compaction_step,
        })
    }

    fn build_ask_command(
        &self,
        req: &AgentRequest<'_>,
        cwd: &Path,
        effective_prompt: &str,
        conversation_id: Option<&str>,
    ) -> Command {
        let AgentRequest {
            is_owner,
            media_dir,
            guest_scope,
            repo_ids,
            model,
            ..
        } = *req;
        let mut cmd = Command::new(&self.cfg.agy_bin);
        cmd.arg("-p")
            .arg(sanitize_cli_arg(effective_prompt).as_ref())
            .arg("--output-format")
            .arg("stream-json")
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let uses_owner_storage = req.uses_owner_storage();
        if is_owner {
            if !uses_owner_storage && self.cfg.guest_home.is_some() {
                // Override guest_home's restrictive default settings.json for this owner-invoked
                // turn inside a shared group session while still resuming the shared brain dir.
                cmd.arg("--settings")
                    .arg(r#"{"agentMode":"","toolPermission":"always-proceed","permissions":{"allow":[],"deny":[]}}"#);
            }
            match self.cfg.owner_mode.as_str() {
                "" => {}
                "bypass" | "dangerously-skip-permissions" => {
                    cmd.arg("--dangerously-skip-permissions");
                }
                mode => {
                    cmd.arg("--mode").arg(sanitize_cli_arg(mode).as_ref());
                }
            }
        } else {
            cmd.arg("--disable-slash-commands");
            let mut tools = self.cfg.runtime_tool_paths();
            let staging_dir = self.cfg.guest_skills_staging_dir();
            let synced_skills = if let Some(ref guest_home) = self.cfg.guest_home {
                let source_dir = self.cfg.guest_skills_source_dir();
                let allowed = self.cfg.guest_allowed_skills();
                match sync_guest_skills_dir(&source_dir, &staging_dir, guest_home, &allowed) {
                    Ok(s) => s,
                    Err(err) => {
                        eprintln!("[agy] guest skills sync failed before turn: {err}");
                        Vec::new()
                    }
                }
            } else {
                Vec::new()
            };
            if !synced_skills.is_empty() {
                tools.guest_skills_dir = Some(staging_dir.clone());
                cmd.env("MADOKA_GUEST_SKILLS_DIR", &staging_dir);
            } else {
                cmd.env_remove("MADOKA_GUEST_SKILLS_DIR");
            }
            let img_cooldown_secs = match guest_scope {
                Some(GuestScope::Group(gid)) => self
                    .cfg
                    .guest_image_gen_cooldown_secs_for_chat(true, Some(gid), 0),
                Some(GuestScope::Private(uid)) => self
                    .cfg
                    .guest_image_gen_cooldown_secs_for_chat(false, None, uid),
                None => self.cfg.guest_image_gen_cooldown_secs(),
            };
            cmd.env(
                "MADOKA_GUEST_IMAGE_COOLDOWN_SECS",
                img_cooldown_secs.to_string(),
            );
            cmd.env(
                "MADOKA_GUEST_IMAGE_RATE_FILE",
                self.cfg.guest_image_rate_limit_path(),
            );
            let turn_start_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            cmd.env("MADOKA_GUEST_TURN_START", turn_start_secs.to_string());
            if let Some(guest_brain) = self.cfg.guest_brain_dir() {
                cmd.env("MADOKA_GUEST_BRAIN_DIR", guest_brain);
            } else {
                cmd.env_remove("MADOKA_GUEST_BRAIN_DIR");
            }
            if let Some(dir) = media_dir {
                cmd.arg("--settings").arg(build_guest_scoped_settings(
                    dir,
                    guest_scope,
                    repo_ids,
                    &tools,
                ));
            } else if let Some(ref skills_dir) = tools.guest_skills_dir {
                cmd.arg("--settings")
                    .arg(build_guest_skills_only_settings(skills_dir));
            } else if let Some(ref guest_home) = self.cfg.guest_home {
                let settings_path = guest_home.join(".gemini/antigravity-cli/settings.json");
                cmd.arg("--settings").arg(settings_path);
            }
        }
        if let Some(cid) = conversation_id {
            cmd.arg("--conversation")
                .arg(sanitize_cli_arg(cid).as_ref());
        }
        if let Some(m) = model {
            cmd.arg("--model").arg(sanitize_cli_arg(m).as_ref());
        }
        self.apply_env(&mut cmd, uses_owner_storage);

        apply_runtime_env(&mut cmd, &self.cfg, Some(req));
        cmd
    }

    async fn try_network_recovery(
        &self,
        reason: &str,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> Result<bool, AgentError> {
        let recover_bin = self.cfg.agy_net_recover_bin();
        if !recover_bin.exists() {
            return Ok(false);
        }
        let mut cmd = Command::new(&recover_bin);
        let safe_reason = truncate_err(reason);
        cmd.arg("--reason")
            .arg(sanitize_cli_arg(&safe_reason).as_ref())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        match run_command_cancellable(
            &mut cmd,
            120,
            "启动网络自愈脚本失败",
            "网络自愈脚本超时".to_string(),
            cancel_rx,
        )
        .await
        {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                let stderr = String::from_utf8_lossy(&out.stderr);
                eprintln!(
                    "[net-recover] exit={:?} stdout={} stderr={}",
                    out.status.code(),
                    stdout.trim(),
                    stderr.trim()
                );
                Ok(out.status.success())
            }
            Err(AgentError::Cancelled) => Err(AgentError::Cancelled),
            Err(AgentError::Failed(e)) => {
                eprintln!("[net-recover] error: {e}");
                Ok(false)
            }
        }
    }

    async fn execute_ask_command_streaming(
        &self,
        cmd: &mut Command,
        idle_timeout_secs: u64,
        progress_file: Option<&Path>,
        stream_tx: Option<&mpsc::UnboundedSender<StreamChunk>>,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> Result<AgyJsonResponse, AskExecError> {
        run_ask_command_streaming(
            cmd,
            self.cfg.timeout_secs,
            idle_timeout_secs,
            progress_file,
            stream_tx,
            cancel_rx,
        )
        .await
    }
}

impl AgentRuntime for AgyRunner {
    fn backend_kind(&self) -> RuntimeBackend {
        RuntimeBackend::AgyAcp
    }

    fn stale_guest_session(&self, conversation_id: &str) -> bool {
        self.cfg
            .guest_home
            .as_deref()
            .is_some_and(|home| guest_conversation_has_ephemeral_workspace(home, conversation_id))
    }

    fn transcript_snapshot(
        &self,
        conversation_id: Option<&str>,
        full_access: bool,
        max_items: usize,
        max_chars: usize,
    ) -> Option<String> {
        transcript::read_transcript_snapshot(
            conversation_id,
            full_access,
            self.cfg.guest_home.as_deref(),
            max_items,
            max_chars,
        )
    }

    fn list_models<'a>(&'a self, cancel_rx: watch::Receiver<bool>) -> AgentFuture<'a, String> {
        Box::pin(self.list_models(cancel_rx))
    }

    fn ask<'a>(
        &'a self,
        req: AgentRequest<'a>,
        cancel_rx: watch::Receiver<bool>,
    ) -> AgentFuture<'a, AgentReply> {
        Box::pin(self.run_turn(req, cancel_rx))
    }
}
pub fn is_recoverable_network_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    const MARKERS: &[&str] = &[
        "eligibility check failed",
        "network issue connecting",
        "loadcodeassist",
        ": eof",
        "unexpected eof",
        "connection reset",
        "connection refused",
        "broken pipe",
        "tls",
        "ssl",
        "proxyconnect",
        "dial tcp",
        "i/o timeout",
        "timed out",
        "stream idle timeout",
        "空闲超时",
        "响应超时",
        "502 bad gateway",
        "503 service unavailable",
        "504 gateway timeout",
        "user location is not supported",
        "code 400",
    ];
    MARKERS.iter().any(|m| lower.contains(m))
}

fn truncate_err(s: &str) -> String {
    let trimmed = s.trim();
    let mut out: String = trimmed.chars().take(400).collect();
    if trimmed.chars().count() > 400 {
        out.push_str("...");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resolves_denied_and_empty_agy_responses_gracefully() {
        let denied_json = r#"{"conversation_id":"c1","status":"SUCCESS","response":"","denied_actions":[{"action":"command"}]}"#;
        let parsed: AgyJsonResponse = serde_json::from_str(denied_json).unwrap();
        let has_denied = parsed
            .denied_actions
            .as_deref()
            .is_some_and(|v| !v.is_empty());
        assert_eq!(
            resolve_success_response(parsed.response.as_deref(), has_denied),
            "唔，这个操作超出了当前会话的权限范围，我这边没法执行哦"
        );

        let empty_json = r#"{"conversation_id":"c2","status":"SUCCESS","response":"   "}"#;
        let parsed_empty: AgyJsonResponse = serde_json::from_str(empty_json).unwrap();
        assert_eq!(
            resolve_success_response(
                parsed_empty.response.as_deref(),
                parsed_empty
                    .denied_actions
                    .as_deref()
                    .is_some_and(|v| !v.is_empty()),
            ),
            "（空回复）"
        );

        assert_eq!(
            resolve_success_response(Some("  正常回复  "), true),
            "正常回复"
        );
    }

    #[test]
    fn classifies_recoverable_network_errors_accurately() {
        assert!(is_recoverable_network_error(
            "agy 执行失败: Eligibility check failed: Post \"https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist\": EOF"
        ));
        assert!(is_recoverable_network_error(
            "agy 执行失败: There was a network issue connecting to the server, please try again."
        ));
        assert!(is_recoverable_network_error(
            "Antigravity 响应超时（>300s）"
        ));
        assert!(is_recoverable_network_error(
            "code 400: User location is not supported"
        ));

        assert!(!is_recoverable_network_error(
            "解析 agy JSON 失败: expected value"
        ));
        assert!(!is_recoverable_network_error(
            "agy 执行失败: authentication failed"
        ));
        assert!(!is_recoverable_network_error("权限拒绝：不允许访问"));
    }
}
