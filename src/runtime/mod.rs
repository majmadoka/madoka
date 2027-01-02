//! Layer 3: Model / Agent Runtime Layer.
//!
//! Decouples agent execution backends from the core orchestration layer and IM channels:
//! - `agy::AgyRunner` (`agy_acp`): Antigravity CLI over stream-json (legacy config name: `agy_acp`)
//! - `codex_app_server::CodexAppServerRunner` (`codex_app_server`): OpenAI Codex App Server over stdio JSON-RPC 2.0
//! - `claude_acp::ClaudeAcpRunner` (`claude_acp`): Claude Agent ACP (ACP v1) over stdio JSON-RPC 2.0
//! - `llm_http::HttpRunner` (`openai_api`): OpenAI Chat Completions API & compatible endpoints
//! - `llm_http::HttpRunner` (`claude_api`): Anthropic Claude Messages API (`/v1/messages`)

mod common;
mod endpoint;
pub mod router;

use crate::core::config::AppConfig;
pub(crate) use common::{http_client::build_http_client, is_cancelled, wait_cancelled};
use endpoint::{agy, claude_acp, codex_app_server, llm_http};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// Supported model/agent runtime backends selectable via `model_backend` in `madoka.toml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeBackend {
    /// Antigravity CLI (`agy`) over stream-json (legacy config name: `agy_acp`).
    AgyAcp,
    /// OpenAI Codex App Server (`codex app-server`) over stdio JSON-RPC 2.0.
    CodexAppServer,
    /// Claude Agent ACP (`claude-agent-acp` / ACP v1) over stdio JSON-RPC 2.0.
    ClaudeAcp,
    /// OpenAI Chat Completions API (and any OpenAI-compatible HTTP endpoint).
    OpenAiApi,
    /// Anthropic Claude Messages API (`/v1/messages`).
    ClaudeApi,
}

impl RuntimeBackend {
    /// Whether this runtime can run local tools, subject to the caller's permissions.
    pub fn supports_local_tools(self) -> bool {
        match self {
            Self::AgyAcp | Self::CodexAppServer | Self::ClaudeAcp => true,
            Self::OpenAiApi | Self::ClaudeApi => false,
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "agy" | "agy_acp" | "antigravity" => Ok(Self::AgyAcp),
            "codex" | "codex_app_server" | "codex-app-server" | "codex_agent_server"
            | "codex-agent-server" | "codex_server" => Ok(Self::CodexAppServer),
            "claude_acp" | "claude-acp" | "claude_agent_acp" | "claude-agent-acp"
            | "claude_code_acp" | "claude-code-acp" | "acp" => Ok(Self::ClaudeAcp),
            "openai" | "openai_api" | "openai_http" | "openai_compat" | "http" => {
                Ok(Self::OpenAiApi)
            }
            "claude" | "claude_api" | "anthropic" | "anthropic_api" => Ok(Self::ClaudeApi),
            other => Err(format!(
                "unsupported model_backend {other:?}; expected one of: agy_acp, codex_app_server, claude_acp, openai_api, claude_api"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AgyAcp => "agy_acp",
            Self::CodexAppServer => "codex_app_server",
            Self::ClaudeAcp => "claude_acp",
            Self::OpenAiApi => "openai_api",
            Self::ClaudeApi => "claude_api",
        }
    }
}

/// Build the configured `AgentRuntime` backend from `AppConfig`.
pub fn build_runtime(cfg: AppConfig) -> Result<Arc<dyn AgentRuntime>, String> {
    match cfg.model_backend {
        RuntimeBackend::AgyAcp => Ok(Arc::new(agy::AgyRunner::new(cfg))),
        RuntimeBackend::CodexAppServer => {
            Ok(Arc::new(codex_app_server::CodexAppServerRunner::new(cfg)))
        }
        RuntimeBackend::ClaudeAcp => Ok(Arc::new(claude_acp::ClaudeAcpRunner::new(cfg))),
        RuntimeBackend::OpenAiApi => Ok(Arc::new(llm_http::HttpRunner::new(
            cfg,
            llm_http::HttpApi::OpenAi,
        )?)),
        RuntimeBackend::ClaudeApi => Ok(Arc::new(llm_http::HttpRunner::new(
            cfg,
            llm_http::HttpApi::Claude,
        )?)),
    }
}

/// Scoped target passed to guest sandboxes so read-only channel tools cannot escape
/// the active chat room or private conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestScope {
    Group(i64),
    Private(i64),
}

impl GuestScope {
    pub fn as_arg(self) -> String {
        match self {
            Self::Group(gid) => format!("group:{gid}"),
            Self::Private(uid) => format!("private:{uid}"),
        }
    }

    pub fn is_group(self) -> bool {
        matches!(self, Self::Group(_))
    }
}

/// Resolved filesystem paths to scoped helper binaries used by the runtime layer.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct RuntimeToolPaths {
    pub qqscope_bin: PathBuf,
    pub reposcope_bin: PathBuf,
    pub webscope_bin: PathBuf,
    pub biliscope_bin: PathBuf,
    pub htmlscope_bin: PathBuf,
    pub xhsscope_bin: PathBuf,
    pub dyscope_bin: PathBuf,
    pub xscope_bin: PathBuf,
    pub linuxdoscope_bin: PathBuf,
    pub imgscope_bin: PathBuf,
    pub memescope_bin: PathBuf,
    pub guest_skills_dir: Option<PathBuf>,
    pub net_recover_bin: PathBuf,
}

#[derive(Debug, Clone)]
pub struct AgentReply {
    pub conversation_id: String,
    pub response: String,
    pub injected_soul_hash: Option<String>,
    pub injected_compaction_step: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentError {
    Cancelled,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamChunk {
    /// Incremental text delta belonging to the current assistant message.
    Delta(String),
    /// Reset the visible draft buffer (e.g., an intermediate tool call started
    /// after narration, or the runtime retried after a transient network error).
    Reset,
}

/// Request envelope passed from the orchestration/channel layer to an `AgentRuntime`.
#[cfg_attr(test, derive(Default))]
pub struct AgentRequest<'a> {
    /// Per-turn invoker tool privilege (`true` for owner/full-access users).
    pub is_owner: bool,
    /// True when this turn belongs to a shared group conversation (all participants share
    /// the same session storage and public memory; only tool privileges vary per invoker).
    pub shared_group: bool,
    pub prompt: &'a str,
    pub conversation_id: Option<&'a str>,
    pub model: Option<&'a str>,
    pub last_soul_hash: Option<&'a str>,
    pub turns_since_soul: u64,
    pub last_compaction_step: Option<u64>,
    pub media_dir: Option<&'a Path>,
    pub guest_scope: Option<GuestScope>,
    pub repo_ids: &'a [&'a str],
    pub progress_file: Option<&'a Path>,
    pub stream_tx: Option<mpsc::UnboundedSender<StreamChunk>>,
}

impl AgentRequest<'_> {
    /// Whether this turn uses owner-private storage (`HOME`/brain dir) and loads
    /// owner-private memory files. Shared group chats always use guest/shared storage and
    /// public memory so private vault/personal notes never enter a group transcript.
    pub fn uses_owner_storage(&self) -> bool {
        self.is_owner && !self.shared_group
    }
}

pub type AgentFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, AgentError>> + Send + 'a>>;

/// Backend-agnostic contract for plugging different LLM/Agent runtimes into Madoka.
pub trait AgentRuntime: Send + Sync {
    fn backend_kind(&self) -> RuntimeBackend;

    /// Optional local transcript for routing and soft forks.
    fn transcript_snapshot(
        &self,
        _conversation_id: Option<&str>,
        _full_access: bool,
        _max_items: usize,
        _max_chars: usize,
    ) -> Option<String> {
        None
    }

    fn stale_guest_session(&self, _conversation_id: &str) -> bool {
        false
    }

    fn list_models<'a>(&'a self, cancel_rx: watch::Receiver<bool>) -> AgentFuture<'a, String>;

    fn ask<'a>(
        &'a self,
        req: AgentRequest<'a>,
        cancel_rx: watch::Receiver<bool>,
    ) -> AgentFuture<'a, AgentReply>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_runtime_backend_aliases() {
        assert_eq!(
            RuntimeBackend::parse("agy_acp").unwrap(),
            RuntimeBackend::AgyAcp
        );
        assert_eq!(
            RuntimeBackend::parse("codex_app_server").unwrap(),
            RuntimeBackend::CodexAppServer
        );
        assert_eq!(
            RuntimeBackend::parse("codex_agent_server").unwrap(),
            RuntimeBackend::CodexAppServer
        );
        assert_eq!(
            RuntimeBackend::parse("codex").unwrap(),
            RuntimeBackend::CodexAppServer
        );
        assert_eq!(
            RuntimeBackend::parse("claude_acp").unwrap(),
            RuntimeBackend::ClaudeAcp
        );
        assert_eq!(
            RuntimeBackend::parse("claude-agent-acp").unwrap(),
            RuntimeBackend::ClaudeAcp
        );
        assert_eq!(
            RuntimeBackend::parse("claude_code_acp").unwrap(),
            RuntimeBackend::ClaudeAcp
        );
        assert_eq!(
            RuntimeBackend::parse("openai_api").unwrap(),
            RuntimeBackend::OpenAiApi
        );
        assert_eq!(
            RuntimeBackend::parse("claude_api").unwrap(),
            RuntimeBackend::ClaudeApi
        );
        assert!(RuntimeBackend::parse("nonexistent_runtime").is_err());
    }
}
