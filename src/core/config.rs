use crate::channel::ChannelKind;
use crate::runtime::{RuntimeBackend, RuntimeToolPaths};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

pub fn user_home_dir() -> PathBuf {
    env::var_os("MADOKA_REAL_HOME")
        .or_else(|| env::var_os("HOME"))
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn expand_tilde(raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" {
        return user_home_dir();
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        return user_home_dir().join(rest);
    }
    PathBuf::from(trimmed)
}

pub fn default_madoka_home() -> PathBuf {
    if let Ok(raw) = env::var("MADOKA_HOME") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    user_home_dir().join(".madoka")
}

pub fn default_state_dir() -> PathBuf {
    if let Ok(raw) = env::var("MADOKA_STATE_DIR") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    user_home_dir().join(".local/state/madoka")
}

pub fn detect_project_root() -> PathBuf {
    if let Ok(raw) = env::var("MADOKA_ROOT") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    if let Ok(cwd) = env::current_dir() {
        if cwd.join("scripts").is_dir() && cwd.join("Cargo.toml").is_file() {
            return cwd;
        }
    }
    if let Ok(exe) = env::current_exe() {
        for ancestor in exe.ancestors().skip(1) {
            if ancestor.join("scripts").is_dir() && ancestor.join("Cargo.toml").is_file() {
                return ancestor.to_path_buf();
            }
        }
    }
    env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

pub fn default_scripts_dir() -> PathBuf {
    if let Ok(raw) = env::var("MADOKA_SCRIPTS_DIR") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    detect_project_root().join("scripts")
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GroupRepoConfig {
    pub id: String,
    #[serde(default)]
    pub name: String,
    pub path: String,
    #[serde(default)]
    pub groups: Vec<i64>,
    #[serde(default)]
    pub group_name_keywords: Vec<String>,
    #[serde(default)]
    pub auto_pull_secs: u64,
    #[serde(default)]
    pub allow_all_guests: bool,
    #[serde(default)]
    pub description: String,
}

impl GroupRepoConfig {
    pub fn is_valid_id(id: &str) -> bool {
        let bytes = id.as_bytes();
        if bytes.is_empty() || bytes.len() > 64 {
            return false;
        }
        bytes[0].is_ascii_alphanumeric()
            && bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_')
    }

    pub fn display_name(&self) -> &str {
        if self.name.trim().is_empty() {
            &self.id
        } else {
            self.name.trim()
        }
    }

    pub fn matches(&self, group_id: i64, group_name: Option<&str>) -> bool {
        if self.groups.contains(&group_id) {
            return true;
        }
        let mut kw_iter = self
            .group_name_keywords
            .iter()
            .map(|k| k.trim())
            .filter(|k| !k.is_empty())
            .peekable();
        if kw_iter.peek().is_none() {
            return false;
        }
        let Some(name) = group_name.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        let lower_name = name.to_lowercase();
        kw_iter.all(|kw| {
            if kw.is_ascii() {
                lower_name.contains(&kw.to_ascii_lowercase())
            } else {
                lower_name.contains(&kw.to_lowercase())
            }
        })
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GroupJoinAction {
    Approve,
    Reject,
    Hold,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum GroupJoinMatchTarget {
    #[default]
    Answer,
    Comment,
}

fn default_true() -> bool {
    true
}

pub fn extract_join_answer(comment: &str) -> String {
    let normalized = comment.replace("\r\n", "\n");
    let lines: Vec<&str> = normalized.lines().collect();
    for (idx, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        let rest = trimmed
            .strip_prefix("答案：")
            .or_else(|| trimmed.strip_prefix("答案:"));
        if let Some(first_part) = rest {
            let mut out = String::from(first_part);
            for tail in &lines[idx + 1..] {
                out.push('\n');
                out.push_str(tail);
            }
            return out.trim().to_string();
        }
    }
    normalized.trim().to_string()
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GroupJoinRuleConfig {
    #[serde(default)]
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub groups: Vec<i64>,
    #[serde(default)]
    pub group_name_keywords: Vec<String>,
    #[serde(default)]
    pub match_target: GroupJoinMatchTarget,
    #[serde(default)]
    pub case_sensitive: bool,
    #[serde(default)]
    pub contains_all: Vec<String>,
    #[serde(default)]
    pub contains_any: Vec<String>,
    #[serde(default)]
    pub not_contains: Vec<String>,
    #[serde(default)]
    pub equals: Option<String>,
    pub action: GroupJoinAction,
    #[serde(default)]
    pub delay_secs: u64,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub notify_owners: bool,
}

impl GroupJoinRuleConfig {
    pub fn display_name(&self) -> &str {
        if self.name.trim().is_empty() {
            match self.action {
                GroupJoinAction::Approve => "approve",
                GroupJoinAction::Reject => "reject",
                GroupJoinAction::Hold => "hold",
            }
        } else {
            self.name.trim()
        }
    }

    pub fn uses_group_name(&self) -> bool {
        self.enabled
            && self
                .group_name_keywords
                .iter()
                .any(|k| !k.trim().is_empty())
    }

    pub fn matches_group(&self, group_id: i64, group_name: Option<&str>) -> bool {
        if !self.enabled {
            return false;
        }
        let has_keywords = self
            .group_name_keywords
            .iter()
            .any(|k| !k.trim().is_empty());
        if self.groups.is_empty() && !has_keywords {
            return true;
        }
        if self.groups.contains(&group_id) {
            return true;
        }
        if !has_keywords {
            return false;
        }
        let Some(name) = group_name.map(str::trim).filter(|s| !s.is_empty()) else {
            return false;
        };
        let lower_name = name.to_lowercase();
        self.group_name_keywords
            .iter()
            .map(|k| k.trim())
            .filter(|k| !k.is_empty())
            .all(|kw| lower_name.contains(&kw.to_lowercase()))
    }

    pub fn matches_text(&self, comment: &str) -> bool {
        let raw = match self.match_target {
            GroupJoinMatchTarget::Answer => extract_join_answer(comment),
            GroupJoinMatchTarget::Comment => comment.trim().to_string(),
        };
        let haystack = if self.case_sensitive {
            raw
        } else {
            raw.to_lowercase()
        };
        let matches_pat = |pat: &str| -> bool {
            let trimmed = pat.trim();
            if self.case_sensitive {
                haystack.contains(trimmed)
            } else {
                haystack.contains(&trimmed.to_lowercase())
            }
        };

        if let Some(ref eq) = self.equals {
            let eq_trimmed = eq.trim();
            let equal = if self.case_sensitive {
                haystack.trim() == eq_trimmed
            } else {
                haystack.trim() == eq_trimmed.to_lowercase()
            };
            if !equal {
                return false;
            }
        }

        if self
            .contains_all
            .iter()
            .filter(|p| !p.trim().is_empty())
            .any(|p| !matches_pat(p))
        {
            return false;
        }

        let mut any_iter = self
            .contains_any
            .iter()
            .filter(|p| !p.trim().is_empty())
            .peekable();
        if any_iter.peek().is_some() && !any_iter.any(|p| matches_pat(p)) {
            return false;
        }

        if self
            .not_contains
            .iter()
            .filter(|p| !p.trim().is_empty())
            .any(|p| matches_pat(p))
        {
            return false;
        }

        true
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct OpenAiApiConfig {
    #[serde(default = "default_openai_api_base")]
    pub api_base: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_openai_model")]
    pub model: String,
    #[serde(default = "default_llm_max_tokens")]
    pub max_tokens: u32,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default = "default_llm_max_history_messages")]
    pub max_history_messages: usize,
    #[serde(default = "default_llm_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_openai_api_base() -> String {
    "https://api.openai.com/v1".to_string()
}

fn default_openai_model() -> String {
    "gpt-4o-mini".to_string()
}

fn default_llm_max_tokens() -> u32 {
    4096
}

fn default_llm_max_history_messages() -> usize {
    40
}

fn default_llm_timeout_secs() -> u64 {
    120
}

impl Default for OpenAiApiConfig {
    fn default() -> Self {
        Self {
            api_base: default_openai_api_base(),
            api_key: String::new(),
            model: default_openai_model(),
            max_tokens: default_llm_max_tokens(),
            temperature: None,
            max_history_messages: default_llm_max_history_messages(),
            timeout_secs: default_llm_timeout_secs(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ClaudeApiConfig {
    #[serde(default = "default_claude_api_base")]
    pub api_base: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_claude_model")]
    pub model: String,
    #[serde(default = "default_claude_api_version")]
    pub api_version: String,
    /// Opt in only for endpoints that support Anthropic cache breakpoints.
    #[serde(default)]
    pub prompt_cache: bool,
    #[serde(default = "default_llm_max_tokens")]
    pub max_tokens: u32,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default = "default_llm_max_history_messages")]
    pub max_history_messages: usize,
    #[serde(default = "default_llm_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_claude_api_base() -> String {
    "https://api.anthropic.com".to_string()
}

fn default_claude_model() -> String {
    "claude-sonnet-4-20250514".to_string()
}

fn default_claude_api_version() -> String {
    "2023-06-01".to_string()
}

impl Default for ClaudeApiConfig {
    fn default() -> Self {
        Self {
            api_base: default_claude_api_base(),
            api_key: String::new(),
            model: default_claude_model(),
            api_version: default_claude_api_version(),
            prompt_cache: false,
            max_tokens: default_llm_max_tokens(),
            temperature: None,
            max_history_messages: default_llm_max_history_messages(),
            timeout_secs: default_llm_timeout_secs(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CodexAppServerConfig {
    #[serde(default = "default_codex_bin")]
    pub bin: String,
    #[serde(default = "default_codex_args")]
    pub args: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_codex_owner_approval_policy")]
    pub owner_approval_policy: String,
    #[serde(default = "default_codex_owner_sandbox")]
    pub owner_sandbox: String,
    #[serde(default = "default_codex_guest_approval_policy")]
    pub guest_approval_policy: String,
    #[serde(default = "default_codex_guest_sandbox")]
    pub guest_sandbox: String,
    #[serde(default)]
    pub timeout_secs: u64,
    #[serde(default)]
    pub idle_timeout_secs: Option<u64>,
}

fn default_codex_bin() -> String {
    "codex".to_string()
}

fn default_codex_args() -> Vec<String> {
    vec!["app-server".to_string()]
}

fn default_codex_owner_approval_policy() -> String {
    "never".to_string()
}

fn default_codex_owner_sandbox() -> String {
    "danger-full-access".to_string()
}

fn default_codex_guest_approval_policy() -> String {
    "on-request".to_string()
}

fn default_codex_guest_sandbox() -> String {
    "read-only".to_string()
}

impl Default for CodexAppServerConfig {
    fn default() -> Self {
        Self {
            bin: default_codex_bin(),
            args: default_codex_args(),
            model: None,
            owner_approval_policy: default_codex_owner_approval_policy(),
            owner_sandbox: default_codex_owner_sandbox(),
            guest_approval_policy: default_codex_guest_approval_policy(),
            guest_sandbox: default_codex_guest_sandbox(),
            timeout_secs: 0,
            idle_timeout_secs: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ClaudeAcpConfig {
    #[serde(default = "default_claude_acp_bin")]
    pub bin: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_claude_acp_owner_mode")]
    pub owner_mode: String,
    #[serde(default = "default_claude_acp_guest_mode")]
    pub guest_mode: String,
    #[serde(default)]
    pub timeout_secs: u64,
    #[serde(default)]
    pub idle_timeout_secs: Option<u64>,
}

fn default_claude_acp_bin() -> String {
    "claude-agent-acp".to_string()
}

fn default_claude_acp_owner_mode() -> String {
    "bypassPermissions".to_string()
}

fn default_claude_acp_guest_mode() -> String {
    "default".to_string()
}

impl Default for ClaudeAcpConfig {
    fn default() -> Self {
        Self {
            bin: default_claude_acp_bin(),
            args: Vec::new(),
            model: None,
            owner_mode: default_claude_acp_owner_mode(),
            guest_mode: default_claude_acp_guest_mode(),
            timeout_secs: 0,
            idle_timeout_secs: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelegramFileConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub allow_all: bool,
    #[serde(default)]
    pub bot_token: String,
    #[serde(default = "default_telegram_api_base")]
    pub api_base: String,
    #[serde(default)]
    pub owner_ids: Vec<i64>,
    #[serde(default)]
    pub full_access_ids: Vec<i64>,
    #[serde(default)]
    pub allowed_users: Vec<i64>,
    #[serde(default)]
    pub allowed_chats: Vec<i64>,
    #[serde(default)]
    pub ignored_users: Vec<i64>,
    #[serde(default = "default_telegram_notify_owner_on_qq")]
    pub notify_owner_on_qq: bool,
    #[serde(default = "default_telegram_poll_timeout_secs")]
    pub poll_timeout_secs: u64,
    #[serde(default = "default_telegram_debounce_ms")]
    pub debounce_ms: u64,
    #[serde(default = "default_telegram_streaming")]
    pub streaming: bool,
    #[serde(default = "default_telegram_stream_edit_interval_ms")]
    pub stream_edit_interval_ms: u64,
}

fn default_telegram_api_base() -> String {
    "https://api.telegram.org".to_string()
}

fn default_telegram_notify_owner_on_qq() -> bool {
    true
}

fn default_telegram_poll_timeout_secs() -> u64 {
    30
}

fn default_telegram_debounce_ms() -> u64 {
    1500
}

fn default_telegram_streaming() -> bool {
    true
}

fn default_telegram_stream_edit_interval_ms() -> u64 {
    700
}

impl Default for TelegramFileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allow_all: false,
            bot_token: String::new(),
            api_base: default_telegram_api_base(),
            owner_ids: Vec::new(),
            full_access_ids: Vec::new(),
            allowed_users: Vec::new(),
            allowed_chats: Vec::new(),
            ignored_users: Vec::new(),
            notify_owner_on_qq: default_telegram_notify_owner_on_qq(),
            poll_timeout_secs: default_telegram_poll_timeout_secs(),
            debounce_ms: default_telegram_debounce_ms(),
            streaming: default_telegram_streaming(),
            stream_edit_interval_ms: default_telegram_stream_edit_interval_ms(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TelegramConfig {
    pub enabled: bool,
    pub allow_all: bool,
    pub bot_token: String,
    pub api_base: String,
    pub owner_ids: HashSet<i64>,
    pub full_access_ids: HashSet<i64>,
    pub allowed_users: HashSet<i64>,
    pub allowed_chats: HashSet<i64>,
    pub ignored_users: HashSet<i64>,
    pub notify_owner_on_qq: bool,
    pub poll_timeout_secs: u64,
    pub debounce_ms: u64,
    pub streaming: bool,
    pub stream_edit_interval_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FileConfig {
    #[serde(default = "default_channel_backend")]
    pub channel_backend: String,
    #[serde(default = "default_model_backend")]
    pub model_backend: String,
    #[serde(default = "default_owner_name")]
    pub owner_name: String,
    #[serde(default)]
    pub madoka_home: Option<String>,
    #[serde(default)]
    pub state_dir: Option<String>,
    #[serde(default)]
    pub scripts_dir: Option<String>,
    #[serde(default)]
    pub stickers_dir: Option<String>,
    #[serde(default)]
    pub life_dir: Option<String>,
    #[serde(default)]
    pub peers_dir: Option<String>,
    #[serde(default = "default_agy_bin")]
    pub agy_bin: String,
    #[serde(default = "default_owner_cwd")]
    pub owner_cwd: String,
    #[serde(default = "default_guest_cwd")]
    pub guest_cwd: String,
    #[serde(default)]
    pub guest_home: Option<String>,
    #[serde(default)]
    pub guest_skills_source_dir: Option<String>,
    #[serde(default)]
    pub guest_allowed_skills: Vec<String>,
    #[serde(default = "default_guest_image_gen_cooldown_secs")]
    pub guest_image_gen_cooldown_secs: u64,
    #[serde(default = "default_proxy_url")]
    pub proxy_url: String,
    #[serde(default)]
    pub default_model: Option<String>,
    #[serde(default)]
    pub group_default_model: Option<String>,
    #[serde(default)]
    pub guest_default_model: Option<String>,
    #[serde(default)]
    pub auto_compact_override: Option<String>,
    #[serde(default = "default_owner_mode")]
    pub owner_mode: String,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_stream_idle_timeout_secs")]
    pub stream_idle_timeout_secs: u64,
    #[serde(default = "default_heartbeat_secs")]
    pub heartbeat_secs: u64,
    #[serde(default = "default_state_path")]
    pub state_path: String,
    #[serde(default = "default_soul_path")]
    pub soul_path: Option<String>,
    #[serde(default = "default_soul_light_path")]
    pub soul_light_path: Option<String>,
    #[serde(default = "default_memory_dir")]
    pub memory_dir: Option<String>,
    #[serde(default = "default_soul_refresh_turns")]
    pub soul_refresh_turns: u64,
    #[serde(default = "default_debounce_text_ms")]
    pub debounce_text_ms: u64,
    #[serde(default = "default_debounce_media_ms")]
    pub debounce_media_ms: u64,
    #[serde(default = "default_debounce_max_ms")]
    pub debounce_max_ms: u64,
    #[serde(default = "default_debounce_typing_extend_ms")]
    pub debounce_typing_extend_ms: u64,
    #[serde(default = "default_debounce_typing_max_ms")]
    pub debounce_typing_max_ms: u64,
    #[serde(default = "default_router_enabled")]
    pub router_enabled: bool,
    #[serde(default = "default_router_backend")]
    pub router_backend: String,
    #[serde(default = "default_router_model")]
    pub router_model: String,
    #[serde(default = "default_router_timeout_secs")]
    pub router_timeout_secs: u64,
    #[serde(default)]
    pub router_api_url: Option<String>,
    #[serde(default)]
    pub router_api_key: Option<String>,
    #[serde(default)]
    pub side_model: Option<String>,
    #[serde(default)]
    pub owner_qq: Vec<i64>,
    #[serde(default)]
    pub full_access_qq: Vec<i64>,
    #[serde(default)]
    pub short_bubble_qq: Vec<i64>,
    #[serde(default)]
    pub banter_groups: Vec<i64>,
    #[serde(default)]
    pub banter_prompt_path: Option<String>,
    #[serde(default)]
    pub group_context_groups: Vec<i64>,
    #[serde(default = "default_group_context_default_limit")]
    pub group_context_default_limit: usize,
    #[serde(default = "default_group_context_max_chars")]
    pub group_context_max_chars: usize,
    #[serde(default)]
    pub group_context_limits: HashMap<String, usize>,
    #[serde(default)]
    pub group_forward_default_threshold: usize,
    #[serde(default)]
    pub group_forward_thresholds: HashMap<String, usize>,
    #[serde(default)]
    pub allowed_groups: Vec<i64>,
    #[serde(default)]
    pub allowed_users: Vec<i64>,
    #[serde(default)]
    pub ignored_users: Vec<i64>,
    #[serde(default)]
    pub group_repos: Vec<GroupRepoConfig>,
    #[serde(default = "default_group_join_schedule_path")]
    pub group_join_schedule_path: String,
    #[serde(default)]
    pub group_join_rules: Vec<GroupJoinRuleConfig>,
    #[serde(default)]
    pub openai: OpenAiApiConfig,
    #[serde(default)]
    pub claude: ClaudeApiConfig,
    #[serde(default)]
    pub codex: CodexAppServerConfig,
    #[serde(default)]
    pub claude_acp: ClaudeAcpConfig,
    #[serde(default)]
    pub telegram: TelegramFileConfig,
}

fn default_channel_backend() -> String {
    "qq_onebot".to_string()
}

fn default_model_backend() -> String {
    "agy_acp".to_string()
}

fn default_owner_name() -> String {
    "管理员".to_string()
}

fn default_agy_bin() -> String {
    user_home_dir()
        .join(".local/bin/agy")
        .to_string_lossy()
        .into_owned()
}

fn default_owner_cwd() -> String {
    detect_project_root().to_string_lossy().into_owned()
}

fn default_guest_cwd() -> String {
    detect_project_root()
        .join("empty_cwd")
        .to_string_lossy()
        .into_owned()
}

fn default_proxy_url() -> String {
    String::new()
}

fn default_owner_mode() -> String {
    "bypass".to_string()
}

fn default_timeout_secs() -> u64 {
    0
}

fn default_stream_idle_timeout_secs() -> u64 {
    60
}

fn default_heartbeat_secs() -> u64 {
    300
}

fn default_guest_image_gen_cooldown_secs() -> u64 {
    600
}

fn default_state_path() -> String {
    detect_project_root()
        .join("data/state.json")
        .to_string_lossy()
        .into_owned()
}

fn default_soul_path() -> Option<String> {
    Some(
        default_madoka_home()
            .join("SOUL.md")
            .to_string_lossy()
            .into_owned(),
    )
}

fn default_soul_light_path() -> Option<String> {
    Some(
        default_madoka_home()
            .join("SOUL_LIGHT.md")
            .to_string_lossy()
            .into_owned(),
    )
}

fn default_memory_dir() -> Option<String> {
    Some(
        default_madoka_home()
            .join("memory")
            .to_string_lossy()
            .into_owned(),
    )
}

fn default_soul_refresh_turns() -> u64 {
    0
}

fn default_debounce_text_ms() -> u64 {
    2000
}

fn default_debounce_media_ms() -> u64 {
    4500
}

fn default_debounce_max_ms() -> u64 {
    7000
}

fn default_debounce_typing_extend_ms() -> u64 {
    5500
}

fn default_debounce_typing_max_ms() -> u64 {
    20000
}

fn default_router_enabled() -> bool {
    true
}

fn default_router_backend() -> String {
    "agy".to_string()
}

fn default_router_model() -> String {
    "gemini-helium-low".to_string()
}

fn default_router_timeout_secs() -> u64 {
    20
}

fn default_group_join_schedule_path() -> String {
    default_state_dir()
        .join("scheduled_group_requests.json")
        .to_string_lossy()
        .into_owned()
}

fn default_group_context_default_limit() -> usize {
    15
}

fn default_group_context_max_chars() -> usize {
    3000
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            channel_backend: default_channel_backend(),
            model_backend: default_model_backend(),
            owner_name: default_owner_name(),
            madoka_home: None,
            state_dir: None,
            scripts_dir: None,
            stickers_dir: None,
            life_dir: None,
            peers_dir: None,
            agy_bin: default_agy_bin(),
            owner_cwd: default_owner_cwd(),
            guest_cwd: default_guest_cwd(),
            guest_home: None,
            guest_skills_source_dir: None,
            guest_allowed_skills: Vec::new(),
            guest_image_gen_cooldown_secs: default_guest_image_gen_cooldown_secs(),
            proxy_url: default_proxy_url(),
            default_model: None,
            group_default_model: None,
            guest_default_model: None,
            auto_compact_override: None,
            owner_mode: default_owner_mode(),
            timeout_secs: default_timeout_secs(),
            stream_idle_timeout_secs: default_stream_idle_timeout_secs(),
            heartbeat_secs: default_heartbeat_secs(),
            state_path: default_state_path(),
            soul_path: default_soul_path(),
            soul_light_path: default_soul_light_path(),
            memory_dir: default_memory_dir(),
            soul_refresh_turns: default_soul_refresh_turns(),
            debounce_text_ms: default_debounce_text_ms(),
            debounce_media_ms: default_debounce_media_ms(),
            debounce_max_ms: default_debounce_max_ms(),
            debounce_typing_extend_ms: default_debounce_typing_extend_ms(),
            debounce_typing_max_ms: default_debounce_typing_max_ms(),
            router_enabled: default_router_enabled(),
            router_backend: default_router_backend(),
            router_model: default_router_model(),
            router_timeout_secs: default_router_timeout_secs(),
            router_api_url: None,
            router_api_key: None,
            side_model: None,
            owner_qq: Vec::new(),
            full_access_qq: Vec::new(),
            short_bubble_qq: Vec::new(),
            banter_groups: Vec::new(),
            banter_prompt_path: None,
            group_context_groups: Vec::new(),
            group_context_default_limit: default_group_context_default_limit(),
            group_context_max_chars: default_group_context_max_chars(),
            group_context_limits: HashMap::new(),
            group_forward_default_threshold: 0,
            group_forward_thresholds: HashMap::new(),
            allowed_groups: Vec::new(),
            allowed_users: Vec::new(),
            ignored_users: Vec::new(),
            group_repos: Vec::new(),
            group_join_schedule_path: default_group_join_schedule_path(),
            group_join_rules: Vec::new(),
            openai: OpenAiApiConfig::default(),
            claude: ClaudeApiConfig::default(),
            codex: CodexAppServerConfig::default(),
            claude_acp: ClaudeAcpConfig::default(),
            telegram: TelegramFileConfig::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConfigFileStamp {
    len: u64,
    modified: Option<SystemTime>,
}

impl ConfigFileStamp {
    fn from_path(path: &Path) -> Option<Self> {
        let meta = fs::metadata(path).ok()?;
        Some(Self {
            len: meta.len(),
            modified: meta.modified().ok(),
        })
    }
}

#[derive(Debug, Clone)]
struct DynamicRuntimePolicy {
    group_default_model: Option<String>,
    guest_default_model: Option<String>,
    short_bubble_qq: HashSet<i64>,
    banter_groups: HashSet<i64>,
    banter_prompt_path: Option<PathBuf>,
    guest_skills_source_dir: PathBuf,
    guest_allowed_skills: Vec<String>,
    guest_image_gen_cooldown_secs: u64,
    group_context_groups: HashSet<i64>,
    group_context_default_limit: usize,
    group_context_max_chars: usize,
    group_context_limits: HashMap<i64, usize>,
    group_forward_default_threshold: usize,
    group_forward_thresholds: HashMap<i64, usize>,
    allowed_groups: HashSet<i64>,
    allowed_users: HashSet<i64>,
    ignored_users: HashSet<i64>,
}

impl DynamicRuntimePolicy {
    fn from_file_config(file_cfg: &FileConfig) -> Result<Self, String> {
        let group_default_model = env::var("MADOKA_GROUP_DEFAULT_MODEL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                file_cfg
                    .group_default_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
        let guest_default_model = env::var("MADOKA_GUEST_DEFAULT_MODEL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                file_cfg
                    .guest_default_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });

        let mut ignored_users: HashSet<i64> = file_cfg.ignored_users.iter().copied().collect();
        if let Ok(raw) = env::var("MADOKA_IGNORED_USERS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                ignored_users = parsed;
            }
        }

        let mut short_bubble_qq: HashSet<i64> = file_cfg.short_bubble_qq.iter().copied().collect();
        if let Ok(raw) = env::var("MADOKA_SHORT_BUBBLE_QQ") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                short_bubble_qq = parsed;
            }
        }

        let mut banter_groups: HashSet<i64> = file_cfg.banter_groups.iter().copied().collect();
        if let Ok(raw) = env::var("MADOKA_BANTER_GROUPS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                banter_groups = parsed;
            }
        }

        let banter_prompt_path = match env::var("MADOKA_BANTER_PROMPT_PATH") {
            Ok(val) => {
                let trimmed = val.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(expand_tilde(trimmed))
                }
            }
            Err(_) => file_cfg
                .banter_prompt_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(expand_tilde),
        };

        let guest_skills_source_dir = env::var("MADOKA_GUEST_SKILLS_SOURCE_DIR")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                file_cfg
                    .guest_skills_source_dir
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            })
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(|| user_home_dir().join(".agents/skills"));

        let guest_allowed_skills = match env::var("MADOKA_GUEST_ALLOWED_SKILLS") {
            Ok(raw) => parse_skill_csv(&raw),
            Err(_) => sanitize_skill_names(&file_cfg.guest_allowed_skills),
        };
        let guest_image_gen_cooldown_secs = env::var("MADOKA_GUEST_IMAGE_GEN_COOLDOWN_SECS")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(file_cfg.guest_image_gen_cooldown_secs);

        let mut group_context_groups: HashSet<i64> =
            file_cfg.group_context_groups.iter().copied().collect();
        if let Ok(raw) = env::var("MADOKA_GROUP_CONTEXT_GROUPS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                group_context_groups = parsed;
            }
        }
        let group_context_default_limit = env::var("MADOKA_GROUP_CONTEXT_DEFAULT_LIMIT")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(file_cfg.group_context_default_limit);
        let group_context_max_chars = env::var("MADOKA_GROUP_CONTEXT_MAX_CHARS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(file_cfg.group_context_max_chars);

        let mut group_context_limits = HashMap::new();
        for (raw_gid, &limit) in &file_cfg.group_context_limits {
            let gid = raw_gid.trim().parse::<i64>().map_err(|_| {
                format!("invalid group_context_limits group id: {raw_gid:?}")
            })?;
            group_context_limits.insert(gid, limit);
        }

        let group_forward_default_threshold = env::var("MADOKA_GROUP_FORWARD_DEFAULT_THRESHOLD")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .unwrap_or(file_cfg.group_forward_default_threshold);

        let mut group_forward_thresholds = HashMap::new();
        for (raw_gid, &threshold) in &file_cfg.group_forward_thresholds {
            let gid = raw_gid.trim().parse::<i64>().map_err(|_| {
                format!("invalid group_forward_thresholds group id: {raw_gid:?}")
            })?;
            group_forward_thresholds.insert(gid, threshold);
        }

        Ok(Self {
            group_default_model,
            guest_default_model,
            short_bubble_qq,
            banter_groups,
            banter_prompt_path,
            guest_skills_source_dir,
            guest_allowed_skills,
            guest_image_gen_cooldown_secs,
            group_context_groups,
            group_context_default_limit,
            group_context_max_chars,
            group_context_limits,
            group_forward_default_threshold,
            group_forward_thresholds,
            allowed_groups: file_cfg.allowed_groups.iter().copied().collect(),
            allowed_users: file_cfg.allowed_users.iter().copied().collect(),
            ignored_users,
        })
    }
}

#[derive(Debug, Clone)]
struct CachedDynamicPolicy {
    stamp: ConfigFileStamp,
    policy: Arc<DynamicRuntimePolicy>,
}

fn dynamic_policy_cache() -> &'static Mutex<HashMap<PathBuf, CachedDynamicPolicy>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, CachedDynamicPolicy>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn seed_dynamic_policy_cache(path: &Path, policy: DynamicRuntimePolicy) {
    let Some(stamp) = ConfigFileStamp::from_path(path) else {
        return;
    };
    let mut cache = dynamic_policy_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache.insert(
        path.to_path_buf(),
        CachedDynamicPolicy {
            stamp,
            policy: Arc::new(policy),
        },
    );
}

fn load_dynamic_policy_cached(path: &Path) -> Option<Arc<DynamicRuntimePolicy>> {
    let stamp = ConfigFileStamp::from_path(path)?;
    let previous = {
        let cache = dynamic_policy_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = cache.get(path) {
            if entry.stamp == stamp {
                return Some(Arc::clone(&entry.policy));
            }
            Some(Arc::clone(&entry.policy))
        } else {
            None
        }
    };

    let content = match fs::read_to_string(path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!(
                "[config] hot-reload read failed for {}, keeping previous policy: {err}",
                path.display()
            );
            return previous;
        }
    };
    let parsed_file = match toml::from_str::<FileConfig>(&content) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!(
                "[config] hot-reload parse failed for {}, keeping previous policy: {err}",
                path.display()
            );
            return previous;
        }
    };
    let policy = match DynamicRuntimePolicy::from_file_config(&parsed_file) {
        Ok(p) => Arc::new(p),
        Err(err) => {
            eprintln!(
                "[config] hot-reload policy validation failed for {}, keeping previous policy: {err}",
                path.display()
            );
            return previous;
        }
    };

    if previous.is_some() {
        eprintln!(
            "[config] hot-reloaded dynamic policy from {} (banter_groups={}, guest_allowed_skills={}, ignored_users={}, short_bubble_qq={}, group_forward_default_threshold={}, group_forward_thresholds={})",
            path.display(),
            policy.banter_groups.len(),
            policy.guest_allowed_skills.len(),
            policy.ignored_users.len(),
            policy.short_bubble_qq.len(),
            policy.group_forward_default_threshold,
            policy.group_forward_thresholds.len(),
        );
    }

    let mut cache = dynamic_policy_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache.insert(
        path.to_path_buf(),
        CachedDynamicPolicy {
            stamp,
            policy: Arc::clone(&policy),
        },
    );
    Some(policy)
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PeerVoiceMode {
    #[default]
    Dual,
    NativeOnly,
    TextOnly,
}

impl PeerVoiceMode {
    pub fn as_cli_arg(self) -> &'static str {
        match self {
            PeerVoiceMode::Dual => "dual",
            PeerVoiceMode::NativeOnly => "native_only",
            PeerVoiceMode::TextOnly => "text_only",
        }
    }
}

fn default_proactive_frequency() -> u32 {
    200
}

fn default_proactive_max_staleness() -> u32 {
    20
}

fn default_proactive_context_messages() -> usize {
    50
}

/// Optional per-group proactive banter reply settings stored inside `group_<group_id>.toml`.
/// Only takes effect when BOTH `banter = true` and `[proactive_reply] enabled = true`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ProactiveReplyConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Expected eligible group messages between proactive banter replies (default: 200).
    #[serde(default = "default_proactive_frequency")]
    pub frequency: u32,
    /// Maximum subsequent messages allowed after the chosen target message before aborting (default: 20).
    #[serde(default = "default_proactive_max_staleness")]
    pub max_staleness: u32,
    /// Number of recent group messages pulled for context when triggered (default: 50).
    #[serde(default = "default_proactive_context_messages")]
    pub context_messages: usize,
    /// Dedicated model/thinking override for proactive banter mode (e.g. "gemini-helium-low").
    #[serde(default)]
    pub model: Option<String>,
}

impl Default for ProactiveReplyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            frequency: default_proactive_frequency(),
            max_staleness: default_proactive_max_staleness(),
            context_messages: default_proactive_context_messages(),
            model: None,
        }
    }
}

impl ProactiveReplyConfig {
    pub fn trimmed_model(&self) -> Option<&str> {
        self.model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn clamped_context_messages(&self) -> usize {
        self.context_messages.clamp(1, 200)
    }
}

/// Optional per-user (`private_<qq>.toml`) or per-group (`group_<group_id>.toml`)
/// configuration stored in `peers_dir` (default: `~/.madoka/peers/`) and hot-reloaded
/// on every turn without restarting the bot.
#[derive(Debug, Clone, Deserialize, Default, PartialEq, Eq)]
pub struct PeerProfile {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub voice_mode: Option<PeerVoiceMode>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub system_prompt_path: Option<String>,
    #[serde(default)]
    pub short_bubble: Option<bool>,
    #[serde(default)]
    pub ignored: Option<bool>,
    #[serde(default)]
    pub banter: Option<bool>,
    #[serde(default)]
    pub proactive_reply: Option<ProactiveReplyConfig>,
    #[serde(default)]
    pub group_context_limit: Option<usize>,
    #[serde(default)]
    pub group_context_max_chars: Option<usize>,
    #[serde(default)]
    pub group_forward_threshold: Option<usize>,
    #[serde(default)]
    pub guest_image_gen_cooldown_secs: Option<u64>,
    #[serde(default)]
    pub debounce_text_ms: Option<u64>,
    #[serde(default)]
    pub debounce_media_ms: Option<u64>,
    #[serde(default)]
    pub debounce_max_ms: Option<u64>,
    #[serde(default)]
    pub debounce_typing_extend_ms: Option<u64>,
    #[serde(default)]
    pub debounce_typing_max_ms: Option<u64>,
    #[serde(default)]
    pub join_rules: Vec<GroupJoinRuleConfig>,
}

impl PeerProfile {
    pub fn trimmed_model(&self) -> Option<&str> {
        self.model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }
}

#[derive(Debug, Clone)]
struct CachedPeerProfile {
    stamp: ConfigFileStamp,
    profile: Arc<PeerProfile>,
}

fn peer_profile_cache() -> &'static Mutex<HashMap<PathBuf, CachedPeerProfile>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, CachedPeerProfile>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn load_peer_profile_cached(path: &Path) -> Option<Arc<PeerProfile>> {
    let Some(stamp) = ConfigFileStamp::from_path(path) else {
        let mut cache = peer_profile_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.remove(path);
        return None;
    };

    let previous = {
        let cache = peer_profile_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = cache.get(path) {
            if entry.stamp == stamp {
                return Some(Arc::clone(&entry.profile));
            }
            Some(Arc::clone(&entry.profile))
        } else {
            None
        }
    };

    let content = match fs::read_to_string(path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!(
                "[config] peer profile read failed for {}, keeping previous profile: {err}",
                path.display()
            );
            return previous;
        }
    };
    let parsed = match toml::from_str::<PeerProfile>(&content) {
        Ok(profile) => Arc::new(profile),
        Err(err) => {
            eprintln!(
                "[config] peer profile parse failed for {}, keeping previous profile: {err}",
                path.display()
            );
            return previous;
        }
    };

    eprintln!(
        "[config] loaded peer profile {} (model={:?}, voice_mode={:?}, banter={:?}, proactive_enabled={:?}, has_prompt={})",
        path.display(),
        parsed.trimmed_model(),
        parsed.voice_mode,
        parsed.banter,
        parsed.proactive_reply.as_ref().map(|p| p.enabled),
        parsed
            .system_prompt
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || parsed
                .system_prompt_path
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()),
    );

    let mut cache = peer_profile_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache.insert(
        path.to_path_buf(),
        CachedPeerProfile {
            stamp,
            profile: Arc::clone(&parsed),
        },
    );
    Some(parsed)
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub config_path: Option<PathBuf>,
    pub channel_backend: ChannelKind,
    pub model_backend: RuntimeBackend,
    pub owner_name: String,
    pub madoka_home: PathBuf,
    pub state_dir: PathBuf,
    pub scripts_dir: PathBuf,
    pub stickers_dir: PathBuf,
    pub life_dir: PathBuf,
    pub peers_dir: PathBuf,
    pub agy_bin: PathBuf,
    pub owner_cwd: PathBuf,
    pub guest_cwd: PathBuf,
    pub guest_home: Option<PathBuf>,
    pub guest_skills_source_dir: PathBuf,
    pub guest_allowed_skills: Vec<String>,
    pub guest_image_gen_cooldown_secs: u64,
    pub proxy_url: String,
    pub default_model: Option<String>,
    pub group_default_model: Option<String>,
    pub guest_default_model: Option<String>,
    pub auto_compact_override: Option<String>,
    pub owner_mode: String,
    pub timeout_secs: u64,
    pub stream_idle_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub state_path: PathBuf,
    pub soul_path: Option<PathBuf>,
    pub soul_light_path: Option<PathBuf>,
    pub memory_dir: Option<PathBuf>,
    pub soul_refresh_turns: u64,
    pub debounce_text_ms: u64,
    pub debounce_media_ms: u64,
    pub debounce_max_ms: u64,
    pub debounce_typing_extend_ms: u64,
    pub debounce_typing_max_ms: u64,
    pub router_enabled: bool,
    pub router_backend: String,
    pub router_model: String,
    pub router_timeout_secs: u64,
    pub router_api_url: Option<String>,
    pub router_api_key: Option<String>,
    pub side_model: Option<String>,
    pub owner_qq: HashSet<i64>,
    pub full_access_qq: HashSet<i64>,
    pub short_bubble_qq: HashSet<i64>,
    pub banter_groups: HashSet<i64>,
    pub banter_prompt_path: Option<PathBuf>,
    pub group_context_groups: HashSet<i64>,
    pub group_context_default_limit: usize,
    pub group_context_max_chars: usize,
    pub group_context_limits: HashMap<i64, usize>,
    pub group_forward_default_threshold: usize,
    pub group_forward_thresholds: HashMap<i64, usize>,
    pub allowed_groups: HashSet<i64>,
    pub allowed_users: HashSet<i64>,
    pub ignored_users: HashSet<i64>,
    pub group_repos: Vec<GroupRepoConfig>,
    pub group_join_schedule_path: PathBuf,
    pub group_join_rules: Vec<GroupJoinRuleConfig>,
    pub openai: OpenAiApiConfig,
    pub claude: ClaudeApiConfig,
    pub codex: CodexAppServerConfig,
    pub claude_acp: ClaudeAcpConfig,
    pub telegram: TelegramConfig,
}

fn parse_i64_csv(raw: &str) -> HashSet<i64> {
    raw.split([',', ' '])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<i64>().ok())
        .collect()
}

pub fn is_valid_skill_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn sanitize_skill_names(raw: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in raw {
        let trimmed = item.trim();
        if is_valid_skill_name(trimmed) && seen.insert(trimmed.to_string()) {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn parse_skill_csv(raw: &str) -> Vec<String> {
    let items: Vec<String> = raw
        .split([',', ' '])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    sanitize_skill_names(&items)
}

fn resolve_config_path() -> PathBuf {
    if let Ok(raw) = env::var("MADOKA_CONFIG").or_else(|_| env::var("AGY_QQ_CONFIG")) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    let cwd_cfg = PathBuf::from("madoka.toml");
    if cwd_cfg.is_file() {
        return cwd_cfg;
    }
    let home_cfg = default_madoka_home().join("madoka.toml");
    if home_cfg.is_file() {
        return home_cfg;
    }
    cwd_cfg
}

impl AppConfig {
    pub fn runtime_model(&self, backend: RuntimeBackend) -> Option<&str> {
        let global = self.default_model.as_deref();
        let candidates = match backend {
            RuntimeBackend::AgyAcp => [global, None],
            RuntimeBackend::CodexAppServer => [self.codex.model.as_deref(), global],
            RuntimeBackend::ClaudeAcp => [self.claude_acp.model.as_deref(), global],
            RuntimeBackend::OpenAiApi => [global, Some(self.openai.model.as_str())],
            RuntimeBackend::ClaudeApi => [global, Some(self.claude.model.as_str())],
        };
        candidates
            .into_iter()
            .flatten()
            .map(str::trim)
            .find(|s| !s.is_empty())
    }

    pub fn load() -> Result<Self, String> {
        let cfg_path = resolve_config_path();
        let (config_path, file_cfg) = if cfg_path.exists() {
            let content = fs::read_to_string(&cfg_path)
                .map_err(|e| format!("failed to read {}: {e}", cfg_path.display()))?;
            let parsed = toml::from_str::<FileConfig>(&content)
                .map_err(|e| format!("failed to parse {}: {e}", cfg_path.display()))?;
            let resolved = fs::canonicalize(&cfg_path).unwrap_or(cfg_path);
            (Some(resolved), parsed)
        } else {
            (None, FileConfig::default())
        };

        let dynamic_policy = DynamicRuntimePolicy::from_file_config(&file_cfg)?;
        if let Some(ref path) = config_path {
            seed_dynamic_policy_cache(path, dynamic_policy.clone());
        }

        let channel_backend = ChannelKind::parse(
            &env::var("MADOKA_CHANNEL_BACKEND").unwrap_or(file_cfg.channel_backend),
        )?;
        let model_backend = RuntimeBackend::parse(
            &env::var("MADOKA_MODEL_BACKEND").unwrap_or(file_cfg.model_backend),
        )?;
        let owner_name = env::var("MADOKA_OWNER_NAME")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                let trimmed = file_cfg.owner_name.trim();
                if trimmed.is_empty() {
                    default_owner_name()
                } else {
                    trimmed.to_string()
                }
            });

        let madoka_home = env::var("MADOKA_HOME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.madoka_home.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(default_madoka_home);
        let state_dir = env::var("MADOKA_STATE_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.state_dir.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(default_state_dir);
        let scripts_dir = env::var("MADOKA_SCRIPTS_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.scripts_dir.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(default_scripts_dir);
        let stickers_dir = env::var("MADOKA_STICKERS_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.stickers_dir.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(|| madoka_home.join("stickers"));
        let life_dir = env::var("MADOKA_LIFE_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.life_dir.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(|| madoka_home.join("life"));
        let peers_dir = env::var("MADOKA_PEERS_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.peers_dir.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s))
            .unwrap_or_else(|| madoka_home.join("peers"));

        let mut owner_qq: HashSet<i64> = file_cfg.owner_qq.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_OWNER_QQ").or_else(|_| env::var("AGY_OWNER_QQ")) {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                owner_qq = parsed;
            }
        }

        let mut full_access_qq: HashSet<i64> = file_cfg.full_access_qq.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_FULL_ACCESS_QQ").or_else(|_| env::var("AGY_FULL_ACCESS_QQ"))
        {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                full_access_qq = parsed;
            }
        }

        let ignored_users = dynamic_policy.ignored_users;
        let short_bubble_qq = dynamic_policy.short_bubble_qq;
        let banter_groups = dynamic_policy.banter_groups;
        let banter_prompt_path = dynamic_policy.banter_prompt_path;
        let guest_skills_source_dir = dynamic_policy.guest_skills_source_dir;
        let guest_allowed_skills = dynamic_policy.guest_allowed_skills;
        let guest_image_gen_cooldown_secs = dynamic_policy.guest_image_gen_cooldown_secs;
        let group_context_groups = dynamic_policy.group_context_groups;
        let group_context_default_limit = dynamic_policy.group_context_default_limit;
        let group_context_max_chars = dynamic_policy.group_context_max_chars;
        let group_context_limits = dynamic_policy.group_context_limits;
        let group_forward_default_threshold = dynamic_policy.group_forward_default_threshold;
        let group_forward_thresholds = dynamic_policy.group_forward_thresholds;
        let allowed_groups = dynamic_policy.allowed_groups;
        let allowed_users = dynamic_policy.allowed_users;

        let agy_bin = expand_tilde(&env::var("AGY_BIN").unwrap_or(file_cfg.agy_bin));
        let owner_cwd = expand_tilde(&env::var("AGY_OWNER_CWD").unwrap_or(file_cfg.owner_cwd));
        let guest_cwd = expand_tilde(&env::var("AGY_GUEST_CWD").unwrap_or(file_cfg.guest_cwd));
        let guest_home = env::var("AGY_GUEST_HOME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.guest_home.filter(|s| !s.trim().is_empty()))
            .map(|s| expand_tilde(&s));
        let proxy_url = env::var("AGY_PROXY_URL").unwrap_or(file_cfg.proxy_url);
        let default_model = env::var("AGY_DEFAULT_MODEL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.default_model.filter(|s| !s.trim().is_empty()));
        let group_default_model = dynamic_policy.group_default_model.clone();
        let guest_default_model = dynamic_policy.guest_default_model.clone();
        let auto_compact_override = env::var("AGY_CLI_AUTO_COMPACT_OVERRIDE")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                file_cfg
                    .auto_compact_override
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            });
        let owner_mode = env::var("AGY_OWNER_MODE").unwrap_or(file_cfg.owner_mode);
        let timeout_secs = env::var("AGY_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.timeout_secs);
        let stream_idle_timeout_secs = env::var("MADOKA_STREAM_IDLE_TIMEOUT_SECS")
            .or_else(|_| env::var("AGY_STREAM_IDLE_TIMEOUT_SECS"))
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.stream_idle_timeout_secs);
        let heartbeat_secs = env::var("AGY_HEARTBEAT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.heartbeat_secs);
        let state_path = expand_tilde(&env::var("AGY_STATE_PATH").unwrap_or(file_cfg.state_path));
        let soul_path = match env::var("MADOKA_SOUL_PATH") {
            Ok(val) => {
                let trimmed = val.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(expand_tilde(trimmed))
                }
            }
            Err(_) => file_cfg
                .soul_path
                .filter(|s| !s.trim().is_empty())
                .map(|s| expand_tilde(&s)),
        };
        let soul_light_path = match env::var("MADOKA_SOUL_LIGHT_PATH") {
            Ok(val) => {
                let trimmed = val.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(expand_tilde(trimmed))
                }
            }
            Err(_) => file_cfg
                .soul_light_path
                .filter(|s| !s.trim().is_empty())
                .map(|s| expand_tilde(&s)),
        };
        let memory_dir = match env::var("MADOKA_MEMORY_DIR") {
            Ok(val) => {
                let trimmed = val.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(expand_tilde(trimmed))
                }
            }
            Err(_) => file_cfg
                .memory_dir
                .filter(|s| !s.trim().is_empty())
                .map(|s| expand_tilde(&s)),
        };
        let soul_refresh_turns = env::var("MADOKA_SOUL_REFRESH_TURNS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.soul_refresh_turns);
        let debounce_text_ms = env::var("MADOKA_DEBOUNCE_TEXT_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.debounce_text_ms);
        let debounce_media_ms = env::var("MADOKA_DEBOUNCE_MEDIA_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.debounce_media_ms);
        let debounce_max_ms = env::var("MADOKA_DEBOUNCE_MAX_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.debounce_max_ms);
        let debounce_typing_extend_ms = env::var("MADOKA_DEBOUNCE_TYPING_EXTEND_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.debounce_typing_extend_ms);
        let debounce_typing_max_ms = env::var("MADOKA_DEBOUNCE_TYPING_MAX_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.debounce_typing_max_ms);
        let router_enabled = env::var("MADOKA_ROUTER_ENABLED")
            .ok()
            .and_then(|s| match s.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => Some(true),
                "0" | "false" | "no" | "off" => Some(false),
                _ => None,
            })
            .unwrap_or(file_cfg.router_enabled);
        let router_backend = env::var("MADOKA_ROUTER_BACKEND")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(file_cfg.router_backend);
        let router_model = env::var("MADOKA_ROUTER_MODEL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(file_cfg.router_model);
        let router_timeout_secs = env::var("MADOKA_ROUTER_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(file_cfg.router_timeout_secs);
        let router_api_url = env::var("MADOKA_ROUTER_API_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.router_api_url.filter(|s| !s.trim().is_empty()));
        let router_api_key = env::var("MADOKA_ROUTER_API_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.router_api_key.filter(|s| !s.trim().is_empty()));
        let side_model = env::var("MADOKA_SIDE_MODEL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| file_cfg.side_model.filter(|s| !s.trim().is_empty()));

        let mut seen_repo_ids = HashSet::new();
        let mut group_repos = file_cfg.group_repos;
        for repo in &mut group_repos {
            if !GroupRepoConfig::is_valid_id(&repo.id) {
                return Err(format!("invalid group_repos id: {:?}", repo.id));
            }
            if !seen_repo_ids.insert(repo.id.clone()) {
                return Err(format!("duplicate group_repos id: {}", repo.id));
            }
            let expanded = expand_tilde(&repo.path);
            if !expanded.is_absolute() {
                return Err(format!(
                    "group_repos path must be absolute for {}: {:?}",
                    repo.id, repo.path
                ));
            }
            repo.path = expanded.to_string_lossy().into_owned();
        }

        let group_join_schedule_path = expand_tilde(&file_cfg.group_join_schedule_path);

        let mut openai = file_cfg.openai;
        if let Ok(v) = env::var("OPENAI_API_BASE").or_else(|_| env::var("OPENAI_BASE_URL")) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                openai.api_base = trimmed.to_string();
            }
        }
        if let Ok(v) = env::var("OPENAI_API_KEY") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                openai.api_key = trimmed.to_string();
            }
        }
        if let Ok(v) = env::var("OPENAI_MODEL") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                openai.model = trimmed.to_string();
            }
        }

        let mut claude = file_cfg.claude;
        if let Ok(v) = env::var("ANTHROPIC_API_BASE").or_else(|_| env::var("ANTHROPIC_BASE_URL")) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                claude.api_base = trimmed.to_string();
            }
        }
        if let Ok(v) = env::var("ANTHROPIC_API_KEY").or_else(|_| env::var("CLAUDE_API_KEY")) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                claude.api_key = trimmed.to_string();
            }
        }
        if let Ok(v) = env::var("CLAUDE_MODEL").or_else(|_| env::var("ANTHROPIC_MODEL")) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                claude.model = trimmed.to_string();
            }
        }

        let mut codex = file_cfg.codex;
        if let Ok(v) = env::var("CODEX_BIN") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                codex.bin = trimmed.to_string();
            }
        }
        if codex.bin.starts_with("~/") || codex.bin == "~" {
            codex.bin = expand_tilde(&codex.bin).to_string_lossy().into_owned();
        }
        if let Ok(v) = env::var("CODEX_MODEL") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                codex.model = Some(trimmed.to_string());
            }
        }

        let mut claude_acp = file_cfg.claude_acp;
        if let Ok(v) = env::var("CLAUDE_ACP_BIN") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                claude_acp.bin = trimmed.to_string();
            }
        }
        if claude_acp.bin.starts_with("~/") || claude_acp.bin == "~" {
            claude_acp.bin = expand_tilde(&claude_acp.bin).to_string_lossy().into_owned();
        }
        if let Ok(v) = env::var("CLAUDE_ACP_MODEL") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                claude_acp.model = Some(trimmed.to_string());
            }
        }

        let tg_file = file_cfg.telegram;
        let tg_enabled = env::var("MADOKA_TELEGRAM_ENABLED")
            .ok()
            .and_then(|s| match s.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => Some(true),
                "0" | "false" | "no" | "off" => Some(false),
                _ => None,
            })
            .unwrap_or(tg_file.enabled);
        let tg_bot_token = env::var("TELEGRAM_BOT_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(tg_file.bot_token)
            .trim()
            .to_string();
        let tg_api_base = env::var("TELEGRAM_API_BASE")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(tg_file.api_base)
            .trim()
            .to_string();
        let mut tg_owner_ids: HashSet<i64> = tg_file.owner_ids.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_TG_OWNER_IDS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                tg_owner_ids = parsed;
            }
        }
        let mut tg_full_access_ids: HashSet<i64> = tg_file.full_access_ids.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_TG_FULL_ACCESS_IDS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                tg_full_access_ids = parsed;
            }
        }
        let mut tg_allowed_users: HashSet<i64> = tg_file.allowed_users.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_TG_ALLOWED_USERS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                tg_allowed_users = parsed;
            }
        }
        let mut tg_allowed_chats: HashSet<i64> = tg_file.allowed_chats.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_TG_ALLOWED_CHATS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                tg_allowed_chats = parsed;
            }
        }
        let mut tg_ignored_users: HashSet<i64> = tg_file.ignored_users.into_iter().collect();
        if let Ok(raw) = env::var("MADOKA_TG_IGNORED_USERS") {
            let parsed = parse_i64_csv(&raw);
            if !parsed.is_empty() {
                tg_ignored_users = parsed;
            }
        }
        let telegram = TelegramConfig {
            enabled: tg_enabled,
            allow_all: tg_file.allow_all,
            bot_token: tg_bot_token,
            api_base: tg_api_base,
            owner_ids: tg_owner_ids,
            full_access_ids: tg_full_access_ids,
            allowed_users: tg_allowed_users,
            allowed_chats: tg_allowed_chats,
            ignored_users: tg_ignored_users,
            notify_owner_on_qq: tg_file.notify_owner_on_qq,
            poll_timeout_secs: tg_file.poll_timeout_secs.clamp(5, 60),
            debounce_ms: tg_file.debounce_ms,
            streaming: tg_file.streaming,
            stream_edit_interval_ms: tg_file.stream_edit_interval_ms.clamp(250, 5000),
        };

        Ok(Self {
            config_path,
            channel_backend,
            model_backend,
            owner_name,
            madoka_home,
            state_dir,
            scripts_dir,
            stickers_dir,
            life_dir,
            peers_dir,
            agy_bin,
            owner_cwd,
            guest_cwd,
            guest_home,
            guest_skills_source_dir,
            guest_allowed_skills,
            guest_image_gen_cooldown_secs,
            proxy_url,
            default_model,
            group_default_model,
            guest_default_model,
            auto_compact_override,
            owner_mode,
            timeout_secs,
            stream_idle_timeout_secs,
            heartbeat_secs,
            state_path,
            soul_path,
            soul_light_path,
            memory_dir,
            soul_refresh_turns,
            debounce_text_ms,
            debounce_media_ms,
            debounce_max_ms,
            debounce_typing_extend_ms,
            debounce_typing_max_ms,
            router_enabled,
            router_backend,
            router_model,
            router_timeout_secs,
            router_api_url,
            router_api_key,
            side_model,
            owner_qq,
            full_access_qq,
            short_bubble_qq,
            banter_groups,
            banter_prompt_path,
            group_context_groups,
            group_context_default_limit,
            group_context_max_chars,
            group_context_limits,
            group_forward_default_threshold,
            group_forward_thresholds,
            allowed_groups,
            allowed_users,
            ignored_users,
            group_repos,
            group_join_schedule_path,
            group_join_rules: file_cfg.group_join_rules,
            openai,
            claude,
            codex,
            claude_acp,
            telegram,
        })
    }

    pub fn qq_enabled(&self) -> bool {
        matches!(self.channel_backend, ChannelKind::QqOneBot | ChannelKind::Both)
    }

    pub fn telegram_enabled(&self) -> bool {
        matches!(self.channel_backend, ChannelKind::Telegram | ChannelKind::Both)
            || self.telegram.enabled
    }

    pub fn is_tg_owner(&self, user_id: i64) -> bool {
        self.telegram.owner_ids.contains(&user_id)
    }

    pub fn has_tg_full_access(&self, user_id: i64) -> bool {
        self.is_tg_owner(user_id) || self.telegram.full_access_ids.contains(&user_id)
    }

    /// Static whitelist check (default-deny unless `telegram.allow_all = true`).
    /// Dynamic runtime approvals are checked by `TelegramAccessStore`.
    pub fn is_tg_static_allowed(&self, is_group: bool, chat_id: i64, user_id: i64) -> bool {
        if self.telegram.allow_all || self.has_tg_full_access(user_id) {
            return true;
        }
        if is_group {
            self.telegram.allowed_chats.contains(&chat_id)
        } else {
            self.telegram.allowed_users.contains(&user_id)
                || self.telegram.allowed_chats.contains(&chat_id)
        }
    }

    pub fn telegram_access_path(&self) -> PathBuf {
        self.state_dir.join("telegram_access.json")
    }

    pub fn is_tg_ignored_user(&self, user_id: i64) -> bool {
        !self.has_tg_full_access(user_id) && self.telegram.ignored_users.contains(&user_id)
    }

    pub fn qqscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("channels/qq/qqscope")
    }

    pub fn qqcli_bin(&self) -> PathBuf {
        if let Ok(raw) = env::var("MADOKA_QQCLI_BIN") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return expand_tilde(trimmed);
            }
        }
        let local_bin = user_home_dir().join(".local/bin/qqcli");
        if local_bin.is_file() {
            return local_bin;
        }
        self.scripts_dir.join("channels/qq/qq.py")
    }

    pub fn reposcope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/reposcope")
    }

    pub fn webscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/webscope")
    }

    pub fn biliscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/biliscope")
    }

    pub fn htmlscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/htmlscope")
    }

    pub fn xhsscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/xhsscope")
    }

    pub fn dyscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/dyscope")
    }

    pub fn xscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/xscope")
    }

    pub fn linuxdoscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/linuxdoscope")
    }

    pub fn imgscope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/imgscope")
    }

    pub fn memescope_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/memescope")
    }

    pub fn guest_skills_staging_dir(&self) -> PathBuf {
        if let Ok(raw) = env::var("MADOKA_GUEST_SKILLS_DIR") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return expand_tilde(trimmed);
            }
        }
        #[cfg(unix)]
        {
            PathBuf::from("/tmp/madoka-guest-skills")
        }
        #[cfg(not(unix))]
        {
            std::env::temp_dir().join("madoka-guest-skills")
        }
    }

    pub fn guest_image_rate_limit_path(&self) -> PathBuf {
        self.state_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.join("guest_image_rate_limit.json"))
            .unwrap_or_else(|| self.state_dir.join("guest_image_rate_limit.json"))
    }

    pub fn progress_bin(&self) -> PathBuf {
        self.scripts_dir.join("core/madoka-progress")
    }

    pub fn agy_net_recover_bin(&self) -> PathBuf {
        self.scripts_dir.join("runtime/agy-net-recover.py")
    }

    pub fn memory_fts_bin(&self) -> PathBuf {
        if let Ok(raw) = env::var("MADOKA_MEMORY_FTS_BIN") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return expand_tilde(trimmed);
            }
        }
        user_home_dir().join(".agents/skills/madoka-life/scripts/memory_fts.py")
    }

    pub fn pending_requests_path(&self) -> PathBuf {
        self.state_dir.join("pending_requests.json")
    }

    #[allow(dead_code)]
    pub fn bg_jobs_dir(&self) -> PathBuf {
        self.state_dir.join("bg_jobs")
    }

    #[allow(dead_code)]
    pub fn wakeups_dir(&self) -> PathBuf {
        self.state_dir.join("wakeups")
    }

    pub fn allowed_local_image_roots(&self) -> Vec<PathBuf> {
        vec![
            self.life_dir.clone(),
            user_home_dir().join(".gemini/antigravity-cli/brain"),
            PathBuf::from("/tmp/madoka-media"),
        ]
    }

    pub fn guest_brain_dir(&self) -> Option<PathBuf> {
        self.guest_home
            .as_ref()
            .map(|h| h.join(".gemini/antigravity-cli/brain"))
    }

    pub fn runtime_tool_paths(&self) -> RuntimeToolPaths {
        RuntimeToolPaths {
            qqscope_bin: self.qqscope_bin(),
            reposcope_bin: self.reposcope_bin(),
            webscope_bin: self.webscope_bin(),
            biliscope_bin: self.biliscope_bin(),
            htmlscope_bin: self.htmlscope_bin(),
            xhsscope_bin: self.xhsscope_bin(),
            dyscope_bin: self.dyscope_bin(),
            xscope_bin: self.xscope_bin(),
            linuxdoscope_bin: self.linuxdoscope_bin(),
            imgscope_bin: self.imgscope_bin(),
            memescope_bin: self.memescope_bin(),
            guest_skills_dir: None,
            net_recover_bin: self.agy_net_recover_bin(),
        }
    }

    pub fn is_owner(&self, user_id: i64) -> bool {
        self.owner_qq.contains(&user_id)
    }

    pub fn has_full_access(&self, user_id: i64) -> bool {
        self.owner_qq.contains(&user_id) || self.full_access_qq.contains(&user_id)
    }

    fn hot_dynamic_policy(&self) -> Option<Arc<DynamicRuntimePolicy>> {
        self.config_path
            .as_deref()
            .and_then(load_dynamic_policy_cached)
    }

    pub fn peer_profile_path(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<PathBuf> {
        self.channel_peer_profile_path("qq", is_group, group_id, user_id)
    }

    pub fn channel_peer_profile_path(
        &self,
        channel: &str,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<PathBuf> {
        let prefix = if channel == "qq" || channel.is_empty() {
            ""
        } else {
            "tg_"
        };
        if is_group {
            let gid = group_id.filter(|&id| id != 0)?;
            Some(self.peers_dir.join(format!("{prefix}group_{gid}.toml")))
        } else if user_id > 0 {
            Some(self.peers_dir.join(format!("{prefix}private_{user_id}.toml")))
        } else {
            None
        }
    }

    pub fn peer_profile(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<Arc<PeerProfile>> {
        self.channel_peer_profile("qq", is_group, group_id, user_id)
    }

    pub fn channel_peer_profile(
        &self,
        channel: &str,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<Arc<PeerProfile>> {
        let path = self.channel_peer_profile_path(channel, is_group, group_id, user_id)?;
        load_peer_profile_cached(&path)
    }

    pub fn peer_model(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<String> {
        self.channel_peer_model("qq", is_group, group_id, user_id)
    }

    pub fn channel_peer_model(
        &self,
        channel: &str,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<String> {
        self.channel_peer_profile(channel, is_group, group_id, user_id)
            .and_then(|p| p.trimmed_model().map(str::to_owned))
    }

    /// Persist or clear a per-peer model override directly in `peers/*.toml` so both
    /// admin slash commands and external config edits share one hot-reloaded SSOT.
    pub fn set_peer_model(
        &self,
        channel: &str,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
        model: Option<&str>,
    ) -> Result<PathBuf, String> {
        let path = self
            .channel_peer_profile_path(channel, is_group, group_id, user_id)
            .ok_or_else(|| "无法定位该聊天的 peer 配置文件路径".to_string())?;
        let trimmed_model = model.map(str::trim).filter(|s| !s.is_empty());

        let mut table: toml::Table = if path.is_file() {
            let raw = fs::read_to_string(&path)
                .map_err(|e| format!("读取 {} 失败: {e}", path.display()))?;
            toml::from_str::<toml::Table>(&raw)
                .map_err(|e| format!("解析 {} 失败: {e}", path.display()))?
        } else {
            toml::Table::new()
        };

        if let Some(m) = trimmed_model {
            table.insert("model".to_string(), toml::Value::String(m.to_string()));
        } else {
            table.remove("model");
        }

        if table.is_empty() {
            if path.exists() {
                fs::remove_file(&path)
                    .map_err(|e| format!("删除空配置 {} 失败: {e}", path.display()))?;
            }
        } else {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("创建目录 {} 失败: {e}", parent.display()))?;
            }
            let serialized = toml::to_string_pretty(&table)
                .map_err(|e| format!("序列化 peer 配置失败: {e}"))?;
            let tmp = path.with_extension(format!("toml.{}.tmp", std::process::id()));
            fs::write(&tmp, serialized)
                .map_err(|e| format!("写入临时配置 {} 失败: {e}", tmp.display()))?;
            if let Err(e) = fs::rename(&tmp, &path) {
                let _ = fs::remove_file(&tmp);
                return Err(format!("替换配置 {} 失败: {e}", path.display()));
            }
        }

        let mut cache = peer_profile_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.remove(&path);
        Ok(path)
    }

    pub fn group_default_model(&self) -> Option<String> {
        if let Some(policy) = self.hot_dynamic_policy() {
            policy.group_default_model.clone()
        } else {
            self.group_default_model.clone()
        }
    }

    pub fn guest_default_model(&self) -> Option<String> {
        if let Some(policy) = self.hot_dynamic_policy() {
            policy.guest_default_model.clone()
        } else {
            self.guest_default_model.clone()
        }
    }

    /// Resolve effective model for a chat turn purely from hot-reloaded disk configs:
    /// 1. Per-peer config (`peers/[tg_]group_<id>.toml` or `peers/[tg_]private_<id>.toml`)
    /// 2. Hot-reloaded scope default (`group_default_model` for groups, `guest_default_model` for guest DMs)
    /// 3. Global runtime default (`default_model` / backend default)
    pub fn effective_chat_model(
        &self,
        channel: &str,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
        full_access: bool,
    ) -> Option<String> {
        self.channel_peer_model(channel, is_group, group_id, user_id)
            .or_else(|| {
                if is_group {
                    self.group_default_model()
                } else if !full_access {
                    self.guest_default_model()
                } else {
                    None
                }
            })
            .or_else(|| self.runtime_model(self.model_backend).map(str::to_owned))
    }

    pub fn peer_voice_mode(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> PeerVoiceMode {
        self.peer_profile(is_group, group_id, user_id)
            .and_then(|p| p.voice_mode)
            .unwrap_or(PeerVoiceMode::Dual)
    }

    pub fn peer_system_prompt(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> Option<String> {
        let profile = self.peer_profile(is_group, group_id, user_id)?;
        let mut parts: Vec<String> = Vec::new();
        if let Some(raw_path) = profile
            .system_prompt_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let expanded = expand_tilde(raw_path);
            let resolved = if expanded.is_absolute() {
                expanded
            } else {
                self.peers_dir.join(expanded)
            };
            match fs::read_to_string(&resolved) {
                Ok(text) => {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        parts.push(trimmed.to_string());
                    }
                }
                Err(err) => {
                    eprintln!(
                        "[config] failed to read peer system_prompt_path {}: {err}",
                        resolved.display()
                    );
                }
            }
        }
        if let Some(inline) = profile
            .system_prompt
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            parts.push(inline.to_string());
        }
        if parts.is_empty() {
            None
        } else {
            Some(parts.join("\n\n"))
        }
    }

    pub fn prefers_short_bubbles(&self, user_id: i64) -> bool {
        if let Some(flag) = self
            .peer_profile(false, None, user_id)
            .and_then(|p| p.short_bubble)
        {
            return flag;
        }
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.short_bubble_qq.contains(&user_id);
        }
        self.short_bubble_qq.contains(&user_id)
    }

    pub fn prefers_short_bubbles_in_chat(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> bool {
        if is_group
            && let Some(flag) = self
                .peer_profile(true, group_id, user_id)
                .and_then(|p| p.short_bubble)
        {
            return flag;
        }
        self.prefers_short_bubbles(user_id)
    }

    pub fn allows_banter_in_group(&self, group_id: i64) -> bool {
        if let Some(flag) = self
            .peer_profile(true, Some(group_id), 0)
            .and_then(|p| p.banter)
        {
            return flag;
        }
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.banter_groups.contains(&group_id);
        }
        self.banter_groups.contains(&group_id)
    }

    /// Return hot-reloaded proactive banter configuration for a QQ group.
    /// Strictly requires BOTH per-group `[proactive_reply] enabled = true` AND banter mode enabled.
    pub fn proactive_reply_config(&self, group_id: i64) -> Option<ProactiveReplyConfig> {
        if !self.allows_banter_in_group(group_id) {
            return None;
        }
        let profile = self.peer_profile(true, Some(group_id), 0)?;
        let cfg = profile.proactive_reply.as_ref()?;
        if !cfg.enabled {
            return None;
        }
        Some(cfg.clone())
    }

    /// Resolve the model used for proactive banter mode in a group:
    /// `proactive_reply.model` > group peer `model` > `group_default_model` > global `default_model`.
    pub fn proactive_reply_model(
        &self,
        group_id: i64,
        proactive_cfg: &ProactiveReplyConfig,
    ) -> Option<String> {
        proactive_cfg
            .trimmed_model()
            .map(str::to_owned)
            .or_else(|| self.effective_chat_model("qq", true, Some(group_id), 0, false))
    }

    pub fn banter_prompt_path(&self) -> Option<PathBuf> {
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.banter_prompt_path.clone();
        }
        self.banter_prompt_path.clone()
    }

    pub fn guest_skills_source_dir(&self) -> PathBuf {
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.guest_skills_source_dir.clone();
        }
        self.guest_skills_source_dir.clone()
    }

    pub fn guest_allowed_skills(&self) -> Vec<String> {
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.guest_allowed_skills.clone();
        }
        self.guest_allowed_skills.clone()
    }

    pub fn peer_debounce_typing_ms(&self, user_id: i64) -> (u64, u64) {
        let profile = self.peer_profile(false, None, user_id);
        let extend_ms = profile
            .as_ref()
            .and_then(|p| p.debounce_typing_extend_ms)
            .unwrap_or(self.debounce_typing_extend_ms);
        let max_ms = profile
            .as_ref()
            .and_then(|p| p.debounce_typing_max_ms)
            .unwrap_or(self.debounce_typing_max_ms);
        (extend_ms, max_ms)
    }

    pub fn guest_image_gen_cooldown_secs(&self) -> u64 {
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.guest_image_gen_cooldown_secs;
        }
        self.guest_image_gen_cooldown_secs
    }

    pub fn guest_image_gen_cooldown_secs_for_chat(
        &self,
        is_group: bool,
        group_id: Option<i64>,
        user_id: i64,
    ) -> u64 {
        if let Some(secs) = self
            .peer_profile(is_group, group_id, user_id)
            .and_then(|p| p.guest_image_gen_cooldown_secs)
        {
            return secs;
        }
        self.guest_image_gen_cooldown_secs()
    }

    pub fn group_context_limit(&self, group_id: i64) -> Option<usize> {
        if let Some(limit) = self
            .peer_profile(true, Some(group_id), 0)
            .and_then(|p| p.group_context_limit)
        {
            return (limit > 0).then_some(limit);
        }
        if let Some(policy) = self.hot_dynamic_policy() {
            if let Some(&limit) = policy.group_context_limits.get(&group_id) {
                return (limit > 0).then_some(limit);
            }
            if policy.group_context_groups.contains(&group_id)
                && policy.group_context_default_limit > 0
            {
                return Some(policy.group_context_default_limit);
            }
            return None;
        }
        if let Some(&limit) = self.group_context_limits.get(&group_id) {
            return (limit > 0).then_some(limit);
        }
        if self.group_context_groups.contains(&group_id) && self.group_context_default_limit > 0 {
            return Some(self.group_context_default_limit);
        }
        None
    }

    pub fn group_context_max_chars(&self) -> usize {
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.group_context_max_chars;
        }
        self.group_context_max_chars
    }

    pub fn group_context_max_chars_for_group(&self, group_id: i64) -> usize {
        if let Some(max_chars) = self
            .peer_profile(true, Some(group_id), 0)
            .and_then(|p| p.group_context_max_chars)
            .filter(|&v| v > 0)
        {
            return max_chars;
        }
        self.group_context_max_chars()
    }

    pub fn group_forward_threshold(&self, group_id: i64) -> Option<usize> {
        if let Some(threshold) = self
            .peer_profile(true, Some(group_id), 0)
            .and_then(|p| p.group_forward_threshold)
        {
            return (threshold > 0).then_some(threshold);
        }
        if let Some(policy) = self.hot_dynamic_policy() {
            if let Some(&threshold) = policy.group_forward_thresholds.get(&group_id) {
                return (threshold > 0).then_some(threshold);
            }
            return (policy.group_forward_default_threshold > 0)
                .then_some(policy.group_forward_default_threshold);
        }
        if let Some(&threshold) = self.group_forward_thresholds.get(&group_id) {
            return (threshold > 0).then_some(threshold);
        }
        (self.group_forward_default_threshold > 0).then_some(self.group_forward_default_threshold)
    }

    pub fn matching_group_repos(&self, group_id: i64, group_name: Option<&str>) -> Vec<&GroupRepoConfig> {
        self.group_repos
            .iter()
            .filter(|r| r.matches(group_id, group_name))
            .collect()
    }

    pub fn guest_public_repos(&self) -> Vec<&GroupRepoConfig> {
        self.group_repos
            .iter()
            .filter(|r| r.allow_all_guests)
            .collect()
    }

    fn peer_join_rule_groups(&self) -> Vec<i64> {
        let Ok(entries) = fs::read_dir(&self.peers_dir) else {
            return Vec::new();
        };
        let mut gids = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(id_str) = file_name
                .strip_prefix("group_")
                .and_then(|s| s.strip_suffix(".toml"))
            else {
                continue;
            };
            let Ok(gid) = id_str.parse::<i64>() else {
                continue;
            };
            if gid <= 0 {
                continue;
            }
            if let Some(profile) = load_peer_profile_cached(&path)
                && profile.join_rules.iter().any(|r| r.enabled)
            {
                gids.push(gid);
            }
        }
        gids.sort_unstable();
        gids
    }

    pub fn has_any_group_join_rules(&self) -> bool {
        self.group_join_rules.iter().any(|r| r.enabled) || !self.peer_join_rule_groups().is_empty()
    }

    pub fn has_group_join_rules_for_group(&self, group_id: i64) -> bool {
        if group_id <= 0 {
            return false;
        }
        if self
            .peer_profile(true, Some(group_id), 0)
            .is_some_and(|p| p.join_rules.iter().any(|r| r.enabled))
        {
            return true;
        }
        self.group_join_rules
            .iter()
            .any(|r| r.enabled && (r.groups.is_empty() || r.groups.contains(&group_id)))
    }

    pub fn group_join_rules_need_group_name_for_group(&self, group_id: i64) -> bool {
        if self
            .peer_profile(true, Some(group_id), 0)
            .is_some_and(|p| p.join_rules.iter().any(|r| r.uses_group_name()))
        {
            return true;
        }
        self.group_join_rules.iter().any(|r| r.uses_group_name())
    }

    pub fn explicit_group_join_rule_groups(&self) -> Vec<i64> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for gid in self.peer_join_rule_groups() {
            if seen.insert(gid) {
                out.push(gid);
            }
        }
        for rule in &self.group_join_rules {
            if !rule.enabled {
                continue;
            }
            for &gid in &rule.groups {
                if seen.insert(gid) {
                    out.push(gid);
                }
            }
        }
        out
    }

    pub fn match_group_join_rule(
        &self,
        group_id: i64,
        group_name: Option<&str>,
        comment: &str,
    ) -> Option<GroupJoinRuleConfig> {
        if let Some(profile) = self.peer_profile(true, Some(group_id), 0)
            && let Some(rule) = profile
                .join_rules
                .iter()
                .find(|r| r.matches_group(group_id, group_name) && r.matches_text(comment))
        {
            return Some(rule.clone());
        }
        self.group_join_rules
            .iter()
            .find(|r| r.matches_group(group_id, group_name) && r.matches_text(comment))
            .cloned()
    }

    pub fn is_ignored_user(&self, user_id: i64) -> bool {
        if self.has_full_access(user_id) {
            return false;
        }
        if let Some(flag) = self
            .peer_profile(false, None, user_id)
            .and_then(|p| p.ignored)
        {
            return flag;
        }
        if let Some(policy) = self.hot_dynamic_policy() {
            return policy.ignored_users.contains(&user_id);
        }
        self.ignored_users.contains(&user_id)
    }

    pub fn is_allowed(&self, is_group: bool, group_id: Option<i64>, user_id: i64) -> bool {
        if self.has_full_access(user_id) {
            return true;
        }
        if self.is_ignored_user(user_id) {
            return false;
        }
        if let Some(policy) = self.hot_dynamic_policy() {
            if is_group {
                if policy.allowed_groups.is_empty() {
                    return true;
                }
                return group_id.is_some_and(|gid| policy.allowed_groups.contains(&gid));
            }
            if policy.allowed_users.is_empty() {
                return true;
            }
            return policy.allowed_users.contains(&user_id);
        }
        if is_group {
            if self.allowed_groups.is_empty() {
                return true;
            }
            return group_id.is_some_and(|gid| self.allowed_groups.contains(&gid));
        }
        if self.allowed_users.is_empty() {
            return true;
        }
        self.allowed_users.contains(&user_id)
    }
}

#[cfg(test)]
pub(crate) fn test_app_config() -> AppConfig {
    let madoka_home = PathBuf::from("/tmp/test-madoka-home");
    let state_dir = PathBuf::from("/tmp/test-madoka-state");
    let scripts_dir = PathBuf::from("/tmp/test-madoka/scripts");
    AppConfig {
        config_path: None,
        channel_backend: ChannelKind::QqOneBot,
        model_backend: RuntimeBackend::AgyAcp,
        owner_name: "管理员".to_string(),
        madoka_home: madoka_home.clone(),
        state_dir: state_dir.clone(),
        scripts_dir,
        stickers_dir: madoka_home.join("stickers"),
        life_dir: madoka_home.join("life"),
        peers_dir: madoka_home.join("peers"),
        agy_bin: PathBuf::from("/usr/local/bin/agy"),
        owner_cwd: PathBuf::from("/tmp/workspace"),
        guest_cwd: PathBuf::from("/tmp/workspace/empty_cwd"),
        guest_home: None,
        guest_skills_source_dir: PathBuf::from("/tmp/test-madoka-skills"),
        guest_allowed_skills: Vec::new(),
        guest_image_gen_cooldown_secs: default_guest_image_gen_cooldown_secs(),
        proxy_url: String::new(),
        default_model: None,
        group_default_model: None,
        guest_default_model: None,
        auto_compact_override: None,
        owner_mode: default_owner_mode(),
        timeout_secs: 0,
        stream_idle_timeout_secs: default_stream_idle_timeout_secs(),
        heartbeat_secs: 300,
        state_path: state_dir.join("state.json"),
        soul_path: None,
        soul_light_path: None,
        memory_dir: None,
        soul_refresh_turns: 0,
        debounce_text_ms: 2000,
        debounce_media_ms: 4500,
        debounce_max_ms: 7000,
        debounce_typing_extend_ms: 5500,
        debounce_typing_max_ms: 20000,
        router_enabled: true,
        router_backend: default_router_backend(),
        router_model: default_router_model(),
        router_timeout_secs: default_router_timeout_secs(),
        router_api_url: None,
        router_api_key: None,
        side_model: None,
        owner_qq: HashSet::new(),
        full_access_qq: HashSet::new(),
        short_bubble_qq: HashSet::new(),
        banter_groups: HashSet::new(),
        banter_prompt_path: None,
        group_context_groups: HashSet::new(),
        group_context_default_limit: default_group_context_default_limit(),
        group_context_max_chars: default_group_context_max_chars(),
        group_context_limits: HashMap::new(),
        group_forward_default_threshold: 0,
        group_forward_thresholds: HashMap::new(),
        allowed_groups: HashSet::new(),
        allowed_users: HashSet::new(),
        ignored_users: HashSet::new(),
        group_repos: Vec::new(),
        group_join_schedule_path: state_dir.join("scheduled_group_requests.json"),
        group_join_rules: Vec::new(),
        openai: OpenAiApiConfig::default(),
        claude: ClaudeApiConfig::default(),
        codex: CodexAppServerConfig::default(),
        claude_acp: ClaudeAcpConfig::default(),
        telegram: TelegramConfig {
            enabled: false,
            allow_all: false,
            bot_token: String::new(),
            api_base: default_telegram_api_base(),
            owner_ids: HashSet::new(),
            full_access_ids: HashSet::new(),
            allowed_users: HashSet::new(),
            allowed_chats: HashSet::new(),
            ignored_users: HashSet::new(),
            notify_owner_on_qq: true,
            poll_timeout_secs: default_telegram_poll_timeout_secs(),
            debounce_ms: default_telegram_debounce_ms(),
            streaming: default_telegram_streaming(),
            stream_edit_interval_ms: default_telegram_stream_edit_interval_ms(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_access_list_grants_only_listed_and_owner() {
        let mut cfg = test_app_config();
        cfg.owner_qq = HashSet::from([200001]);
        cfg.full_access_qq = HashSet::from([200001, 200002]);
        cfg.short_bubble_qq = HashSet::from([200002]);
        cfg.banter_groups = HashSet::from([100001]);
        cfg.group_context_groups = HashSet::from([100001, 100002, 100003]);
        cfg.group_context_limits = HashMap::from([(100001, 30), (100002, 0)]);
        cfg.group_forward_thresholds = HashMap::from([(100001, 100), (100002, 0)]);
        cfg.ignored_users = HashSet::from([200001, 3000000001]);

        assert!(cfg.is_owner(200001));
        assert!(!cfg.is_owner(200002));
        assert!(cfg.has_full_access(200001));
        assert!(cfg.has_full_access(200002));
        assert!(!cfg.has_full_access(123456789));
        // Full-access / owner users can never be accidentally ignored.
        assert!(!cfg.is_ignored_user(200001));
        assert!(cfg.is_allowed(true, Some(100001), 200001));
        // Listed non-privileged users (e.g. other bots) are ignored in both group and private chats.
        assert!(cfg.is_ignored_user(3000000001));
        assert!(!cfg.is_allowed(true, Some(100001), 3000000001));
        assert!(!cfg.is_allowed(false, None, 3000000001));
        assert!(!cfg.is_ignored_user(123456789));
        assert!(cfg.is_allowed(true, Some(100001), 123456789));
        assert!(cfg.prefers_short_bubbles(200002));
        assert!(!cfg.prefers_short_bubbles(200001));
        assert!(cfg.allows_banter_in_group(100001));
        assert!(!cfg.allows_banter_in_group(100002));
        assert_eq!(cfg.group_context_limit(100001), Some(30));
        assert_eq!(cfg.group_context_limit(100003), Some(15));
        assert_eq!(cfg.group_context_limit(100002), None);
        assert_eq!(cfg.group_context_limit(100099), None);
        assert_eq!(cfg.group_forward_threshold(100001), Some(100));
        assert_eq!(cfg.group_forward_threshold(100002), None);
        assert_eq!(cfg.group_forward_threshold(100099), None);
        cfg.group_forward_default_threshold = 200;
        assert_eq!(cfg.group_forward_threshold(100001), Some(100));
        assert_eq!(cfg.group_forward_threshold(100002), None);
        assert_eq!(cfg.group_forward_threshold(100099), Some(200));
    }

    #[test]
    fn dynamic_runtime_policy_hot_reloads_from_config_file_and_survives_parse_error() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "madoka-hot-policy-{}-{nanos}.toml",
            std::process::id()
        ));

        fs::write(
            &path,
            r#"
banter_groups = [100001]
banter_prompt_path = "/tmp/banter-v1.md"
guest_skills_source_dir = "/tmp/skills-v1"
guest_allowed_skills = ["chuanzi-banter", "../escape", "bilibili", "bilibili"]
guest_image_gen_cooldown_secs = 600
short_bubble_qq = [200002]
ignored_users = [300001]
group_context_groups = [100001]
group_context_default_limit = 12
group_context_max_chars = 2400

[group_forward_thresholds]
"100001" = 100
"100002" = 0
"#,
        )
        .unwrap();

        let mut cfg = test_app_config();
        cfg.config_path = Some(path.clone());

        assert!(cfg.allows_banter_in_group(100001));
        assert!(!cfg.allows_banter_in_group(100002));
        assert_eq!(
            cfg.banter_prompt_path(),
            Some(PathBuf::from("/tmp/banter-v1.md"))
        );
        assert_eq!(cfg.guest_skills_source_dir(), PathBuf::from("/tmp/skills-v1"));
        assert_eq!(
            cfg.guest_allowed_skills(),
            vec!["chuanzi-banter".to_string(), "bilibili".to_string()]
        );
        assert_eq!(cfg.guest_image_gen_cooldown_secs(), 600);
        assert!(cfg.prefers_short_bubbles(200002));
        assert!(cfg.is_ignored_user(300001));
        assert_eq!(cfg.group_context_limit(100001), Some(12));
        assert_eq!(cfg.group_context_max_chars(), 2400);
        assert_eq!(cfg.group_forward_threshold(100001), Some(100));
        assert_eq!(cfg.group_forward_threshold(100002), None);
        assert_eq!(cfg.group_forward_threshold(100099), None);

        // Edit config on disk -> immediate hot-reload without restarting.
        fs::write(
            &path,
            r#"
banter_groups = [100001, 100002]
banter_prompt_path = "/tmp/banter-v2.md"
guest_skills_source_dir = "/tmp/skills-v2"
guest_allowed_skills = ["xiaohongshu", "linuxdo"]
guest_image_gen_cooldown_secs = 900
short_bubble_qq = [200003]
ignored_users = []
group_context_groups = [100002]
group_context_default_limit = 20
group_context_max_chars = 4096

[group_forward_thresholds]
"100002" = 240
"#,
        )
        .unwrap();

        assert!(cfg.allows_banter_in_group(100002));
        assert_eq!(
            cfg.banter_prompt_path(),
            Some(PathBuf::from("/tmp/banter-v2.md"))
        );
        assert_eq!(cfg.guest_skills_source_dir(), PathBuf::from("/tmp/skills-v2"));
        assert_eq!(
            cfg.guest_allowed_skills(),
            vec!["xiaohongshu".to_string(), "linuxdo".to_string()]
        );
        assert_eq!(cfg.guest_image_gen_cooldown_secs(), 900);
        assert_eq!(cfg.group_forward_threshold(100002), Some(240));
        assert!(!cfg.prefers_short_bubbles(200002));
        assert!(cfg.prefers_short_bubbles(200003));
        assert!(!cfg.is_ignored_user(300001));
        assert_eq!(cfg.group_context_limit(100002), Some(20));
        assert_eq!(cfg.group_context_max_chars(), 4096);
        assert_eq!(cfg.group_forward_threshold(100001), None);
        assert_eq!(cfg.group_forward_threshold(100002), Some(240));

        // Broken TOML during mid-edit must keep previous valid policy intact.
        fs::write(&path, "banter_groups = [100001, broken_toml").unwrap();
        assert!(cfg.allows_banter_in_group(100002));
        assert_eq!(
            cfg.banter_prompt_path(),
            Some(PathBuf::from("/tmp/banter-v2.md"))
        );
        assert_eq!(cfg.guest_skills_source_dir(), PathBuf::from("/tmp/skills-v2"));
        assert_eq!(
            cfg.guest_allowed_skills(),
            vec!["xiaohongshu".to_string(), "linuxdo".to_string()]
        );
        assert_eq!(cfg.guest_image_gen_cooldown_secs(), 900);
        assert_eq!(cfg.group_forward_threshold(100002), Some(240));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn group_repos_match_explicit_ids_and_future_name_keywords() {
        let repo = GroupRepoConfig {
            id: "sample-docs".to_string(),
            name: "Sample Docs".to_string(),
            path: "/tmp/repos/sample-docs".to_string(),
            groups: vec![100002, 100003],
            group_name_keywords: vec!["openlib".to_string(), "docs".to_string()],
            auto_pull_secs: 600,
            allow_all_guests: true,
            description: "docs".to_string(),
        };

        assert!(GroupRepoConfig::is_valid_id(&repo.id));
        assert!(!GroupRepoConfig::is_valid_id("../bad"));
        assert!(repo.matches(100002, None));
        assert!(repo.matches(100003, Some("任意名字")));
        assert!(repo.matches(999999999, Some("Sample OpenLib Docs 3")));
        assert!(repo.matches(888888888, Some("OpenLib Docs Group 4")));
        assert!(!repo.matches(100010, Some("OpenLib Ops")));
        assert!(!repo.matches(100011, Some("General Dev Group")));
    }

    #[test]
    fn extract_join_answer_strips_question_prefix() {
        assert_eq!(
            extract_join_answer("问题：站点网址\n答案：https://docs.example.org/"),
            "https://docs.example.org/"
        );
        assert_eq!(
            extract_join_answer("问题：请输入docs.example.org\r\n答案: 不知道"),
            "不知道"
        );
        assert_eq!(
            extract_join_answer("问题：暗号\n答案：第一行\n第二行"),
            "第一行\n第二行"
        );
        assert_eq!(
            extract_join_answer("  我是新人 example docs  "),
            "我是新人 example docs"
        );
    }

    #[test]
    fn group_join_rules_parse_and_evaluate_generically() {
        let toml_str = r#"
[[group_join_rules]]
name = "1群满员延迟拒"
groups = [100002]
action = "reject"
delay_secs = 600
reason = "已满 请加2群"

[[group_join_rules]]
name = "2群完整域名秒过"
groups = [100003]
contains_all = ["docs.example.org"]
action = "approve"
delay_secs = 0

[[group_join_rules]]
name = "2群模糊词延迟过"
groups = [100003]
contains_all = ["example", "docs"]
action = "approve"
delay_secs = 600

[[group_join_rules]]
name = "2群其余搁置"
groups = [100003]
action = "hold"

[[group_join_rules]]
name = "按群名和排除词匹配的通用规则"
group_name_keywords = ["测试群"]
contains_any = ["暗号a", "暗号b"]
not_contains = ["广告"]
action = "approve"
"#;
        let parsed: FileConfig = toml::from_str(toml_str).expect("valid toml");
        let mut cfg = test_app_config();
        cfg.group_join_rules = parsed.group_join_rules;

        // Group 1: always reject after 600s
        let r1 = cfg
            .match_group_join_rule(100002, None, "问题：站点网址\n答案：https://docs.example.org/")
            .unwrap();
        assert_eq!(r1.action, GroupJoinAction::Reject);
        assert_eq!(r1.delay_secs, 600);
        assert_eq!(r1.reason, "已满 请加2群");

        // Group 2: exact domain -> instant approve (case-insensitive)
        let r2_exact = cfg
            .match_group_join_rule(100003, None, "问题：站点网址\n答案：HTTPS://DOCS.EXAMPLE.ORG/")
            .unwrap();
        assert_eq!(r2_exact.action, GroupJoinAction::Approve);
        assert_eq!(r2_exact.delay_secs, 0);

        // Group 2: contains both example and docs -> approve after 600s
        let r2_fuzzy = cfg
            .match_group_join_rule(100003, None, "问题：站点网址\n答案：Example 的 Docs 网站")
            .unwrap();
        assert_eq!(r2_fuzzy.action, GroupJoinAction::Approve);
        assert_eq!(r2_fuzzy.delay_secs, 600);

        // Group 2: question mentions docs.example.org but answer does not -> hold
        let r2_q_trap = cfg
            .match_group_join_rule(100003, None, "问题：请填docs.example.org\n答案：不知道")
            .unwrap();
        assert_eq!(r2_q_trap.action, GroupJoinAction::Hold);

        // Group 2: only example without docs -> hold
        let r2_partial = cfg
            .match_group_join_rule(100003, None, "问题：站点网址\n答案：example.com")
            .unwrap();
        assert_eq!(r2_partial.action, GroupJoinAction::Hold);

        // Generic group name + contains_any + not_contains
        let r_gen_ok = cfg
            .match_group_join_rule(999, Some("我的测试群"), "答案：暗号A")
            .unwrap();
        assert_eq!(r_gen_ok.action, GroupJoinAction::Approve);
        assert!(cfg
            .match_group_join_rule(999, Some("我的测试群"), "答案：暗号A 广告")
            .is_none());

        // Unrelated group -> None
        assert!(cfg.match_group_join_rule(100099, Some("无关群"), "hello").is_none());
    }

    #[test]
    fn expand_tilde_resolves_home_prefix() {
        let p = expand_tilde("~/.madoka/SOUL.md");
        assert!(p.ends_with(".madoka/SOUL.md"));
        assert!(!p.to_string_lossy().starts_with('~'));
    }

    #[test]
    fn peer_profiles_hot_reload_and_override_defaults() {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = env::temp_dir().join(format!(
            "madoka-peer-profile-test-{}-{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&dir).unwrap();

        let mut cfg = test_app_config();
        cfg.peers_dir = dir.clone();

        // Missing profile falls back to defaults.
        assert!(cfg.peer_profile(false, None, 100001).is_none());
        assert_eq!(cfg.peer_voice_mode(false, None, 100001), PeerVoiceMode::Dual);
        assert!(cfg.peer_model(false, None, 100001).is_none());
        assert!(cfg.peer_system_prompt(false, None, 100001).is_none());

        // Write a private peer profile + relative external prompt file.
        let prompt_file = dir.join("elder_prompt.md");
        fs::write(&prompt_file, "语气温和耐心，尽量用短句表达。").unwrap();
        let priv_path = dir.join("private_100001.toml");
        fs::write(
            &priv_path,
            r#"
model = "gemini-helium-low"
voice_mode = "native_only"
system_prompt_path = "elder_prompt.md"
system_prompt = "不需要解释技术细节。"
short_bubble = true
debounce_media_ms = 1200
"#,
        )
        .unwrap();

        assert_eq!(
            cfg.peer_model(false, None, 100001).as_deref(),
            Some("gemini-helium-low")
        );
        assert_eq!(
            cfg.peer_voice_mode(false, None, 100001),
            PeerVoiceMode::NativeOnly
        );
        assert!(cfg.prefers_short_bubbles(100001));
        let prompt = cfg.peer_system_prompt(false, None, 100001).unwrap();
        assert!(prompt.contains("语气温和耐心"));
        assert!(prompt.contains("不需要解释技术细节"));
        assert_eq!(
            cfg.peer_profile(false, None, 100001)
                .unwrap()
                .debounce_media_ms,
            Some(1200)
        );

        // Group profile overrides banter / context limit / forward threshold.
        let grp_path = dir.join("group_200001.toml");
        fs::write(
            &grp_path,
            r#"
model = "gemini-2.5-flash"
banter = true
group_context_limit = 30
group_forward_threshold = 220
"#,
        )
        .unwrap();
        assert_eq!(
            cfg.peer_model(true, Some(200001), 100001).as_deref(),
            Some("gemini-2.5-flash")
        );
        assert!(cfg.allows_banter_in_group(200001));
        assert_eq!(cfg.group_context_limit(200001), Some(30));
        assert_eq!(cfg.group_forward_threshold(200001), Some(220));

        // Corrupted edit keeps the previous cached profile safely.
        fs::write(&priv_path, "model = [invalid toml").unwrap();
        assert_eq!(
            cfg.peer_model(false, None, 100001).as_deref(),
            Some("gemini-helium-low")
        );

        // Removing the file clears the cache and reverts to defaults.
        fs::remove_file(&priv_path).unwrap();
        assert!(cfg.peer_profile(false, None, 100001).is_none());
        assert_eq!(cfg.peer_voice_mode(false, None, 100001), PeerVoiceMode::Dual);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn effective_chat_model_respects_config_ssot_and_peer_writes() {
        let dir = env::temp_dir().join(format!(
            "madoka-peer-model-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut cfg = test_app_config();
        cfg.peers_dir = dir.clone();
        cfg.default_model = Some("global-pro".to_string());
        cfg.group_default_model = Some("group-neon".to_string());
        cfg.guest_default_model = Some("guest-neon".to_string());

        // Owner private chat stays on global default
        assert_eq!(
            cfg.effective_chat_model("qq", false, None, 10001, true)
                .as_deref(),
            Some("global-pro")
        );
        // Guest private chat falls back to guest_default_model
        assert_eq!(
            cfg.effective_chat_model("qq", false, None, 20002, false)
                .as_deref(),
            Some("guest-neon")
        );
        // Group chat uses group_default_model
        assert_eq!(
            cfg.effective_chat_model("qq", true, Some(99999), 20002, false)
                .as_deref(),
            Some("group-neon")
        );

        // Writing a per-group override via set_peer_model takes effect immediately
        let grp_file = cfg
            .set_peer_model("qq", true, Some(99999), 10001, Some("custom-high"))
            .unwrap();
        assert!(grp_file.is_file());
        assert_eq!(
            cfg.effective_chat_model("qq", true, Some(99999), 20002, false)
                .as_deref(),
            Some("custom-high")
        );

        // Clearing model removes empty peer file and falls back to group_default_model
        cfg.set_peer_model("qq", true, Some(99999), 10001, None)
            .unwrap();
        assert!(!grp_file.exists());
        assert_eq!(
            cfg.effective_chat_model("qq", true, Some(99999), 20002, false)
                .as_deref(),
            Some("group-neon")
        );

        // Clearing model preserves sibling peer settings (e.g. banter = true)
        fs::write(&grp_file, "model = \"old\"\nbanter = true\n").unwrap();
        cfg.set_peer_model("qq", true, Some(99999), 10001, None)
            .unwrap();
        assert!(grp_file.is_file());
        assert!(cfg.allows_banter_in_group(99999));
        assert_eq!(
            cfg.effective_chat_model("qq", true, Some(99999), 20002, false)
                .as_deref(),
            Some("group-neon")
        );

        // Telegram negative group IDs work cleanly too
        let tg_file = cfg
            .set_peer_model("tg", true, Some(-100555), 10001, Some("tg-special"))
            .unwrap();
        assert!(tg_file.ends_with("tg_group_-100555.toml"));
        assert_eq!(
            cfg.effective_chat_model("tg", true, Some(-100555), 20002, false)
                .as_deref(),
            Some("tg-special")
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn proactive_reply_config_requires_banter_and_resolves_dedicated_model() {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = env::temp_dir().join(format!(
            "madoka-proactive-cfg-test-{}-{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&dir).unwrap();

        let mut cfg = test_app_config();
        cfg.peers_dir = dir.clone();
        cfg.default_model = Some("global-pro".to_string());
        cfg.group_default_model = Some("group-default".to_string());

        let grp_path = dir.join("group_300001.toml");

        // Disabled by default when no peer file exists.
        assert!(cfg.proactive_reply_config(300001).is_none());

        // Enabling proactive_reply WITHOUT banter = true must NOT activate it.
        fs::write(
            &grp_path,
            r#"
[proactive_reply]
enabled = true
frequency = 150
"#,
        )
        .unwrap();
        assert!(!cfg.allows_banter_in_group(300001));
        assert!(cfg.proactive_reply_config(300001).is_none());

        // Enabling banter = true activates proactive_reply with defaults and overrides.
        fs::write(
            &grp_path,
            r#"
banter = true

[proactive_reply]
enabled = true
"#,
        )
        .unwrap();
        let active_default = cfg.proactive_reply_config(300001).expect("enabled with banter");
        assert_eq!(active_default.frequency, 200);
        assert_eq!(active_default.max_staleness, 20);
        assert_eq!(active_default.context_messages, 50);
        assert_eq!(
            cfg.proactive_reply_model(300001, &active_default).as_deref(),
            Some("group-default")
        );

        // Dedicated proactive model overrides group peer model and group default.
        fs::write(
            &grp_path,
            r#"
model = "group-peer-model"
banter = true

[proactive_reply]
enabled = true
frequency = 120
max_staleness = 12
context_messages = 40
model = "gemini-helium-low"
"#,
        )
        .unwrap();
        let active_custom = cfg.proactive_reply_config(300001).expect("hot-reloaded custom");
        assert_eq!(active_custom.frequency, 120);
        assert_eq!(active_custom.max_staleness, 12);
        assert_eq!(active_custom.context_messages, 40);
        assert_eq!(
            cfg.proactive_reply_model(300001, &active_custom).as_deref(),
            Some("gemini-helium-low")
        );

        // Explicitly disabling banter turns proactive_reply off again.
        fs::write(
            &grp_path,
            r#"
banter = false

[proactive_reply]
enabled = true
"#,
        )
        .unwrap();
        assert!(cfg.proactive_reply_config(300001).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn peer_profiles_support_join_rules_ignored_cooldown_and_context_overrides() {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = env::temp_dir().join(format!(
            "madoka-peer-ext-test-{}-{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&dir).unwrap();

        let mut cfg = test_app_config();
        cfg.peers_dir = dir.clone();
        cfg.owner_qq.insert(100001);
        cfg.ignored_users.insert(100003);
        cfg.group_context_max_chars = 3000;
        cfg.guest_image_gen_cooldown_secs = 600;
        cfg.debounce_typing_extend_ms = 5500;
        cfg.debounce_typing_max_ms = 20000;

        // Per-user ignored, cooldown, and typing debounce overrides
        fs::write(
            dir.join("private_100002.toml"),
            r#"
ignored = true
guest_image_gen_cooldown_secs = 0
debounce_typing_extend_ms = 3000
debounce_typing_max_ms = 9000
"#,
        )
        .unwrap();
        // Owner remains immune even if a peer file sets ignored = true
        fs::write(dir.join("private_100001.toml"), "ignored = true\n").unwrap();
        // Explicit ignored = false can unignore a globally ignored user
        fs::write(dir.join("private_100003.toml"), "ignored = false\n").unwrap();

        assert!(!cfg.is_ignored_user(100001));
        assert!(cfg.is_ignored_user(100002));
        assert!(!cfg.is_ignored_user(100003));
        assert_eq!(
            cfg.guest_image_gen_cooldown_secs_for_chat(false, None, 100002),
            0
        );
        assert_eq!(
            cfg.guest_image_gen_cooldown_secs_for_chat(false, None, 100099),
            600
        );
        assert_eq!(cfg.peer_debounce_typing_ms(100002), (3000, 9000));
        assert_eq!(cfg.peer_debounce_typing_ms(100099), (5500, 20000));

        // Per-group join_rules, context max chars, and cooldown overrides
        assert!(!cfg.has_any_group_join_rules());
        assert!(!cfg.has_group_join_rules_for_group(200010));

        fs::write(
            dir.join("group_200010.toml"),
            r#"
group_context_limit = 25
group_context_max_chars = 5000
guest_image_gen_cooldown_secs = 120

[[join_rules]]
name = "peer-exact-domain"
contains_all = ["docs.example.org"]
action = "approve"
delay_secs = 0

[[join_rules]]
name = "peer-fallback-hold"
action = "hold"
"#,
        )
        .unwrap();

        assert_eq!(cfg.group_context_limit(200010), Some(25));
        assert_eq!(cfg.group_context_max_chars_for_group(200010), 5000);
        assert_eq!(cfg.group_context_max_chars_for_group(200099), 3000);
        assert_eq!(
            cfg.guest_image_gen_cooldown_secs_for_chat(true, Some(200010), 0),
            120
        );
        assert!(cfg.has_any_group_join_rules());
        assert!(cfg.has_group_join_rules_for_group(200010));
        assert!(!cfg.has_group_join_rules_for_group(200099));
        assert_eq!(cfg.explicit_group_join_rule_groups(), vec![200010]);

        let matched_ok = cfg
            .match_group_join_rule(200010, None, "问题：官网\n答案：https://docs.example.org")
            .unwrap();
        assert_eq!(matched_ok.name, "peer-exact-domain");
        assert_eq!(matched_ok.action, GroupJoinAction::Approve);

        let matched_hold = cfg
            .match_group_join_rule(200010, None, "问题：官网\n答案：随便填")
            .unwrap();
        assert_eq!(matched_hold.name, "peer-fallback-hold");
        assert_eq!(matched_hold.action, GroupJoinAction::Hold);

        // Peer join_rules never leak into another group
        assert!(cfg
            .match_group_join_rule(200099, None, "答案：https://docs.example.org")
            .is_none());

        let _ = fs::remove_dir_all(&dir);
    }
}
