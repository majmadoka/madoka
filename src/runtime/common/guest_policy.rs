use crate::core::config::AppConfig;
use crate::runtime::{AgentRequest, GuestScope, RuntimeToolPaths};
use std::fs;
use std::path::{Component, Path, PathBuf};

/// Strictly enforces Madoka's guest read-only & scoped-tool boundary inside protocol
/// approval callbacks (`codex app-server` `requestApproval` & ACP `session/request_permission`).
#[derive(Debug, Clone)]
pub struct GuestPolicy {
    pub is_owner: bool,
    pub deny_all: bool,
    pub media_dir: Option<PathBuf>,
    pub guest_skills_dir: Option<PathBuf>,
    pub guest_scope: Option<GuestScope>,
    pub repo_ids: Vec<String>,
    pub tools: RuntimeToolPaths,
}

impl GuestPolicy {
    pub fn from_request(cfg: &AppConfig, req: &AgentRequest<'_>) -> Self {
        let staging = cfg.guest_skills_staging_dir();
        let guest_skills_dir = staging.is_dir().then_some(staging);
        Self {
            is_owner: req.is_owner,
            deny_all: false,
            media_dir: req.media_dir.map(Path::to_path_buf),
            guest_skills_dir,
            guest_scope: req.guest_scope,
            repo_ids: req.repo_ids.iter().map(|s| (*s).to_string()).collect(),
            tools: cfg.runtime_tool_paths(),
        }
    }

    pub fn deny_all(cfg: &AppConfig) -> Self {
        Self {
            is_owner: false,
            deny_all: true,
            media_dir: None,
            guest_skills_dir: None,
            guest_scope: None,
            repo_ids: Vec::new(),
            tools: cfg.runtime_tool_paths(),
        }
    }

    pub fn is_allowed_command(&self, raw_cmd: &str) -> bool {
        if self.deny_all {
            return false;
        }
        if self.is_owner {
            return true;
        }
        let cmd = raw_cmd.trim();
        if cmd.is_empty() {
            return false;
        }
        // Reject shell metacharacters / chaining / redirection / command substitution.
        // `&` is permitted only inside balanced single or double quotes (e.g. multi-param URLs);
        // backslashes are forbidden everywhere so quotes cannot be escaped.
        if has_disallowed_shell_chars(cmd) {
            return false;
        }

        if let (Some(scope), Some(media_dir)) = (self.guest_scope, self.media_dir.as_deref()) {
            let scope_arg = scope.as_arg();
            let media_str = media_dir.to_string_lossy();

            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --scope {} --media-dir {}",
                    self.tools.qqscope_bin.to_string_lossy(),
                    scope_arg,
                    media_str
                ),
                &[
                    "history", "search", "sync", "msg", "members", "avatar", "essence", "files",
                    "file-get", "forward", "download", "react", "escalate",
                ],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &self.tools.webscope_bin.to_string_lossy(),
                &["fetch", "head"],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --media-dir {}",
                    self.tools.biliscope_bin.to_string_lossy(),
                    media_str
                ),
                &[
                    "video",
                    "frames",
                    "audio",
                    "search",
                    "user",
                    "user-videos",
                    "hot",
                    "rank",
                ],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --media-dir {}",
                    self.tools.htmlscope_bin.to_string_lossy(),
                    media_str
                ),
                &["render"],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --media-dir {}",
                    self.tools.xhsscope_bin.to_string_lossy(),
                    media_str
                ),
                &["info", "download"],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --media-dir {}",
                    self.tools.dyscope_bin.to_string_lossy(),
                    media_str
                ),
                &["info", "download"],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --media-dir {}",
                    self.tools.xscope_bin.to_string_lossy(),
                    media_str
                ),
                &["info", "download"],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!("{} feed", self.tools.linuxdoscope_bin.to_string_lossy()),
                &[
                    "top", "latest", "develop", "resource", "gossip", "general", "welfare",
                ],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --media-dir {}",
                    self.tools.imgscope_bin.to_string_lossy(),
                    media_str
                ),
                &["search"],
            ) {
                return true;
            }
            if matches_scoped_prefix(
                cmd,
                &self.tools.memescope_bin.to_string_lossy(),
                &["search", "detail", "recent", "hot"],
            ) {
                return true;
            }
        }

        for repo_id in &self.repo_ids {
            let rid = repo_id.trim();
            if rid.is_empty() {
                continue;
            }
            if matches_scoped_prefix(
                cmd,
                &format!(
                    "{} --repo {}",
                    self.tools.reposcope_bin.to_string_lossy(),
                    rid
                ),
                &["find", "search", "read", "tree", "log", "status"],
            ) {
                return true;
            }
        }

        false
    }

    pub fn is_allowed_read_path(&self, candidate: &Path) -> bool {
        if self.deny_all {
            return false;
        }
        if self.is_owner {
            return true;
        }
        if let Some(ref media_dir) = self.media_dir
            && is_path_within(candidate, media_dir)
        {
            return true;
        }
        if let Some(ref skills_dir) = self.guest_skills_dir
            && is_path_within(candidate, skills_dir)
        {
            let ext = candidate
                .extension()
                .and_then(|e| e.to_str())
                .map(str::to_ascii_lowercase);
            if matches!(ext.as_deref(), Some("md" | "txt")) {
                return true;
            }
        }
        false
    }

    pub fn is_allowed_write_path(&self, candidate: &Path) -> bool {
        if self.deny_all {
            return false;
        }
        if self.is_owner {
            return true;
        }
        if self.guest_scope.is_none() {
            return false;
        }
        let Some(ref media_dir) = self.media_dir else {
            return false;
        };
        let work_dir = media_dir.join("work");
        if !is_path_within(candidate, &work_dir) {
            return false;
        }
        let ext = candidate
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase);
        matches!(ext.as_deref(), Some("html" | "htm"))
    }
}

fn has_disallowed_shell_chars(cmd: &str) -> bool {
    let mut quote: Option<char> = None;
    for ch in cmd.chars() {
        if matches!(
            ch,
            '\r' | '\n' | ';' | '|' | '`' | '$' | '>' | '<' | '\\' | '(' | ')'
        ) {
            return true;
        }
        match quote {
            None => match ch {
                '&' => return true,
                '"' | '\'' => quote = Some(ch),
                _ => {}
            },
            Some(q) => {
                if ch == q {
                    quote = None;
                }
            }
        }
    }
    quote.is_some()
}

fn matches_scoped_prefix(cmd: &str, prefix: &str, allowed_subcommands: &[&str]) -> bool {
    let Some(rest) = cmd.strip_prefix(prefix) else {
        return false;
    };
    let Some(after_space) = rest.strip_prefix(' ') else {
        return false;
    };
    let subcmd = after_space.split_whitespace().next().unwrap_or("");
    allowed_subcommands.contains(&subcmd)
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn canonicalize_best_effort(path: &Path) -> Option<PathBuf> {
    if let Ok(c) = fs::canonicalize(path) {
        return Some(c);
    }
    // For not-yet-created files under an existing directory (e.g. `<media_dir>/work/card.html`),
    // canonicalize the deepest existing ancestor and re-append the remaining components.
    let mut missing = Vec::new();
    let mut cur = path;
    loop {
        if let Ok(c) = fs::canonicalize(cur) {
            let mut full = c;
            for part in missing.into_iter().rev() {
                full.push(part);
            }
            return Some(normalize_lexical(&full));
        }
        let name = cur.file_name()?.to_os_string();
        missing.push(name);
        cur = cur.parent()?;
    }
}

pub fn is_path_within(candidate: &Path, allowed_dir: &Path) -> bool {
    if !candidate.is_absolute() {
        return false;
    }
    if candidate
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return false;
    }
    let Some(dir_real) = canonicalize_best_effort(allowed_dir) else {
        return false;
    };
    let Some(cand_real) = canonicalize_best_effort(candidate) else {
        return false;
    };
    cand_real == dir_real || cand_real.starts_with(&dir_real)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_tools() -> RuntimeToolPaths {
        RuntimeToolPaths {
            qqscope_bin: PathBuf::from("/opt/madoka/scripts/channels/qq/qqscope"),
            reposcope_bin: PathBuf::from("/opt/madoka/scripts/core/reposcope"),
            webscope_bin: PathBuf::from("/opt/madoka/scripts/core/webscope"),
            biliscope_bin: PathBuf::from("/opt/madoka/scripts/core/biliscope"),
            htmlscope_bin: PathBuf::from("/opt/madoka/scripts/core/htmlscope"),
            xhsscope_bin: PathBuf::from("/opt/madoka/scripts/core/xhsscope"),
            dyscope_bin: PathBuf::from("/opt/madoka/scripts/core/dyscope"),
            xscope_bin: PathBuf::from("/opt/madoka/scripts/core/xscope"),
            linuxdoscope_bin: PathBuf::from("/opt/madoka/scripts/core/linuxdoscope"),
            imgscope_bin: PathBuf::from("/opt/madoka/scripts/core/imgscope"),
            memescope_bin: PathBuf::from("/opt/madoka/scripts/core/memescope"),
            guest_skills_dir: None,
            net_recover_bin: PathBuf::from("/opt/madoka/scripts/runtime/agy-net-recover.py"),
        }
    }

    #[test]
    fn guest_policy_enforces_command_whitelist_and_metacharacters() {
        let media = std::env::temp_dir().join("madoka-rpc-policy-test");
        let _ = fs::create_dir_all(media.join("work"));
        let policy = GuestPolicy {
            is_owner: false,
            deny_all: false,
            media_dir: Some(media.clone()),
            guest_skills_dir: None,
            guest_scope: Some(GuestScope::Group(10001)),
            repo_ids: vec!["madoka".to_string()],
            tools: test_tools(),
        };

        let ok_qq = format!(
            "/opt/madoka/scripts/channels/qq/qqscope --scope group:10001 --media-dir {} history --limit 10",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_qq));
        let ok_qq_sync = format!(
            "/opt/madoka/scripts/channels/qq/qqscope --scope group:10001 --media-dir {} sync --since 7d --max-pages 30",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_qq_sync));
        let ok_qq_avatar = format!(
            "/opt/madoka/scripts/channels/qq/qqscope --scope group:10001 --media-dir {} avatar 200002",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_qq_avatar));

        // Quoted multi-parameter URLs containing `&` must be allowed, while unquoted `&`,
        // unbalanced quotes, backslash escapes, and other metacharacters remain blocked.
        let ok_xhs_dq = format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} info \"https://www.xiaohongshu.com/discovery/item/123?a=1&xsec_token=abc%3D\"",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_xhs_dq));
        let ok_xhs_sq = format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} download 'https://www.xiaohongshu.com/discovery/item/123?a=1&xsec_token=abc%3D'",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_xhs_sq));
        let ok_x_info = format!(
            "/opt/madoka/scripts/core/xscope --media-dir {} info \"https://x.com/alice/status/1234567890?s=20&t=abc\"",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_x_info));
        let ok_x_dl = format!(
            "/opt/madoka/scripts/core/xscope --media-dir {} download --index \"1-4\" \"https://x.com/alice/status/1234567890\"",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_x_dl));
        let ok_dy_info = format!(
            "/opt/madoka/scripts/core/dyscope --media-dir {} info \"https://v.douyin.com/abc123/\"",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_dy_info));
        let ok_dy_dl = format!(
            "/opt/madoka/scripts/core/dyscope --media-dir {} download \"https://v.douyin.com/abc123/\"",
            media.display()
        );
        assert!(policy.is_allowed_command(&ok_dy_dl));
        assert!(!policy.is_allowed_command(&format!(
            "/opt/madoka/scripts/core/xscope --media-dir {} post \"hello\"",
            media.display()
        )));
        assert!(!policy.is_allowed_command(&format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} info https://www.xiaohongshu.com/discovery/item/123?a=1&whoami",
            media.display()
        )));
        assert!(!policy.is_allowed_command(&format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} info \"https://xhslink.com/a\" && whoami",
            media.display()
        )));
        assert!(!policy.is_allowed_command(&format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} info \"https://xhslink.com/a&b",
            media.display()
        )));
        assert!(!policy.is_allowed_command(&format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} info \"https://xhslink.com/a\\\"&whoami\"",
            media.display()
        )));
        assert!(!policy.is_allowed_command(&format!(
            "/opt/madoka/scripts/core/xhsscope --media-dir {} info \"$(whoami)&b=1\"",
            media.display()
        )));

        // Shell chaining must be blocked.
        assert!(!policy.is_allowed_command(&format!("{ok_qq}; cat /etc/passwd")));
        assert!(!policy.is_allowed_command(&format!("{ok_qq} | head")));
        assert!(!policy.is_allowed_command("ls -la /Users"));
        assert!(!policy.is_allowed_command(
            "/opt/madoka/scripts/channels/qq/qqscope --scope group:99999 --media-dir /tmp history"
        ));

        // Scoped repo allowed, unauthorized repo blocked.
        assert!(
            policy
                .is_allowed_command("/opt/madoka/scripts/core/reposcope --repo madoka search foo")
        );
        assert!(
            !policy
                .is_allowed_command("/opt/madoka/scripts/core/reposcope --repo secret search foo")
        );

        // Scoped HTML write allowed, non-HTML or outside work/ blocked.
        assert!(policy.is_allowed_write_path(&media.join("work/card.html")));
        assert!(!policy.is_allowed_write_path(&media.join("work/evil.py")));
        assert!(!policy.is_allowed_write_path(&media.join("other.html")));
        assert!(!policy.is_allowed_write_path(Path::new("/etc/hosts")));

        // Read inside media_dir allowed, outside blocked.
        assert!(policy.is_allowed_read_path(&media.join("img.png")));
        assert!(!policy.is_allowed_read_path(Path::new("/etc/passwd")));

        let _ = fs::remove_dir_all(&media);
    }

    #[test]
    fn guest_policy_deny_all_blocks_everything() {
        let policy = GuestPolicy {
            is_owner: false,
            deny_all: true,
            media_dir: Some(PathBuf::from("/tmp")),
            guest_skills_dir: None,
            guest_scope: Some(GuestScope::Group(1)),
            repo_ids: vec!["madoka".to_string()],
            tools: test_tools(),
        };
        assert!(
            !policy
                .is_allowed_command("/opt/madoka/scripts/core/webscope fetch https://example.com")
        );
        assert!(!policy.is_allowed_read_path(Path::new("/tmp/a.png")));
        assert!(!policy.is_allowed_write_path(Path::new("/tmp/work/a.html")));
    }
}
