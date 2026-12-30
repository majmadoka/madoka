use crate::core::config::is_valid_skill_name;
use crate::runtime::{GuestScope, RuntimeToolPaths};
use std::collections::HashSet;
use std::path::Path;
use std::process::Stdio;

fn escape_regex_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if matches!(
            ch,
            '.' | '^' | '$' | '|' | '?' | '*' | '+' | '(' | ')' | '[' | ']' | '{' | '}' | '\\'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub(crate) fn guest_conversation_has_ephemeral_workspace(guest_home: &Path, conv_id: &str) -> bool {
    let cid = conv_id.trim();
    if cid.is_empty()
        || !cid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return false;
    }
    let db_path = guest_home.join(".gemini/antigravity-cli/conversation_summaries.db");
    if !db_path.is_file() {
        return false;
    }
    let query = format!(
        "SELECT workspace_uris FROM conversation_summaries WHERE conversation_id = '{cid}' LIMIT 1;"
    );
    // Note: conversation_summaries.db uses SQLite WAL mode. Passing `-readonly` fails with
    // SQLITE_CANTOPEN (14) when no `-shm` file currently exists. Use `PRAGMA query_only = ON`
    // instead so SQLite can open WAL databases cleanly while remaining strictly read-only.
    let Ok(output) = std::process::Command::new("/usr/bin/sqlite3")
        .arg("-cmd")
        .arg(".timeout 3000")
        .arg("-cmd")
        .arg("PRAGMA query_only = ON;")
        .arg(&db_path)
        .arg(&query)
        .stdin(Stdio::null())
        .output()
    else {
        return false;
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        eprintln!(
            "[agy] sqlite3 workspace check failed for {cid} (code={:?}): {}",
            output.status.code(),
            stderr.trim()
        );
        return false;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout.contains("/madoka-media/turn-")
}

#[cfg(test)]
pub fn build_guest_media_settings(media_dir: &Path, tools: &RuntimeToolPaths) -> String {
    build_guest_scoped_settings(media_dir, None, &[], tools)
}

fn push_read_file_dir_rules(allow: &mut Vec<serde_json::Value>, dir: &Path) {
    let dir_str = dir.to_string_lossy();
    if dir_str.is_empty() {
        return;
    }
    let mut push_unique = |entry: String| {
        if !allow.iter().any(|v| v.as_str() == Some(entry.as_str())) {
            allow.push(serde_json::Value::String(entry));
        }
    };
    push_unique(format!("read_file({dir_str})"));
    if dir_str.starts_with("/tmp/") || dir_str == "/tmp" {
        push_unique(format!("read_file(/private{dir_str})"));
    }
    if let Ok(canon) = std::fs::canonicalize(dir) {
        let c_str = canon.to_string_lossy();
        push_unique(format!("read_file({c_str})"));
    }
}

pub fn build_guest_skills_only_settings(skills_dir: &Path) -> String {
    let mut allow = vec![serde_json::Value::String("read_url(*)".to_string())];
    push_read_file_dir_rules(&mut allow, skills_dir);
    let deny = vec![
        "write_file(*)",
        "edit_file(*)",
        "command(*)",
        "execute_url(*)",
        "download_url(*)",
        "mcp(*)",
        "read_file(/Users)",
        "read_file(/etc)",
        "read_file(/private/etc)",
        "read_file(/var)",
        "read_file(/private/var)",
        "read_file(/Volumes)",
        "read_file(/opt)",
        "read_file(/Library)",
        "read_file(/System)",
    ];
    serde_json::json!({
        "agentMode": "",
        "toolPermission": "request-review",
        "permissions": {
            "allow": allow,
            "deny": deny
        }
    })
    .to_string()
}

/// Allow `&` only inside balanced single/double quotes (e.g. multi-query URLs like XHS/Bili links).
/// Backslash and all other shell metacharacters remain forbidden everywhere so quotes cannot be escaped.
pub(crate) const SAFE_GUEST_CMD_ARGS_RE: &str =
    r#"( (?:[^\r\n;|&`$><\\()'"]|"[^\r\n;|`$><\\()"]*"|'[^\r\n;|`$><\\()']*')*)?$"#;

pub fn build_guest_scoped_settings(
    media_dir: &Path,
    scope: Option<GuestScope>,
    repo_ids: &[&str],
    tools: &RuntimeToolPaths,
) -> String {
    let dir_str = media_dir.to_string_lossy();
    let mut allow = vec![serde_json::Value::String("read_url(*)".to_string())];
    push_read_file_dir_rules(&mut allow, media_dir);
    if let Some(ref skills_dir) = tools.guest_skills_dir {
        push_read_file_dir_rules(&mut allow, skills_dir);
    }

    let mut deny: Vec<&str> = Vec::new();
    let mut has_allowed_commands = false;
    let mut has_scoped_html_work = false;
    if let Some(s) = scope {
        let qqscope_str = tools.qqscope_bin.to_string_lossy();
        let bin_re = escape_regex_literal(&qqscope_str);
        let dir_re = escape_regex_literal(&dir_str);
        let scope_arg = s.as_arg();
        let cmd_rule = format!(
            "command(regex:^{bin_re} --scope {scope_arg} --media-dir {dir_re} (history|search|sync|msg|members|avatar|essence|files|file-get|forward|download|react|escalate){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(cmd_rule));

        let webscope_str = tools.webscope_bin.to_string_lossy();
        let web_bin_re = escape_regex_literal(&webscope_str);
        let web_rule =
            format!("command(regex:^{web_bin_re} (fetch|head){SAFE_GUEST_CMD_ARGS_RE})");
        allow.push(serde_json::Value::String(web_rule));

        let biliscope_str = tools.biliscope_bin.to_string_lossy();
        let bili_bin_re = escape_regex_literal(&biliscope_str);
        let bili_rule = format!(
            "command(regex:^{bili_bin_re} --media-dir {dir_re} (video|frames|audio|search|user|user-videos|hot|rank){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(bili_rule));

        let htmlscope_str = tools.htmlscope_bin.to_string_lossy();
        let html_bin_re = escape_regex_literal(&htmlscope_str);
        let html_rule = format!(
            "command(regex:^{html_bin_re} --media-dir {dir_re} render{SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(html_rule));

        let xhsscope_str = tools.xhsscope_bin.to_string_lossy();
        let xhs_bin_re = escape_regex_literal(&xhsscope_str);
        let xhs_rule = format!(
            "command(regex:^{xhs_bin_re} --media-dir {dir_re} (info|download){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(xhs_rule));

        let dyscope_str = tools.dyscope_bin.to_string_lossy();
        let dy_bin_re = escape_regex_literal(&dyscope_str);
        let dy_rule = format!(
            "command(regex:^{dy_bin_re} --media-dir {dir_re} (info|download){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(dy_rule));

        let xscope_str = tools.xscope_bin.to_string_lossy();
        let x_bin_re = escape_regex_literal(&xscope_str);
        let x_rule = format!(
            "command(regex:^{x_bin_re} --media-dir {dir_re} (info|download){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(x_rule));

        let linuxdoscope_str = tools.linuxdoscope_bin.to_string_lossy();
        let linuxdo_bin_re = escape_regex_literal(&linuxdoscope_str);
        let linuxdo_rule = format!(
            "command(regex:^{linuxdo_bin_re} feed (top|latest|develop|resource|gossip|general|welfare){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(linuxdo_rule));

        let imgscope_str = tools.imgscope_bin.to_string_lossy();
        let img_bin_re = escape_regex_literal(&imgscope_str);
        let img_rule = format!(
            "command(regex:^{img_bin_re} --media-dir {dir_re} search{SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(img_rule));

        let memescope_str = tools.memescope_bin.to_string_lossy();
        let meme_bin_re = escape_regex_literal(&memescope_str);
        let meme_rule = format!(
            "command(regex:^{meme_bin_re} (search|detail|recent|hot){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(meme_rule));

        let work_dir = media_dir.join("work");
        let work_str = work_dir.to_string_lossy();
        allow.push(serde_json::Value::String(format!("write_file({work_str})")));
        allow.push(serde_json::Value::String(format!("edit_file({work_str})")));
        if work_str.starts_with("/tmp/") {
            allow.push(serde_json::Value::String(format!(
                "write_file(/private{work_str})"
            )));
            allow.push(serde_json::Value::String(format!(
                "edit_file(/private{work_str})"
            )));
        }
        if let Ok(canon_work) = std::fs::canonicalize(&work_dir) {
            let cw_str = canon_work.to_string_lossy();
            let w_entry = format!("write_file({cw_str})");
            if !allow.iter().any(|v| v.as_str() == Some(w_entry.as_str())) {
                allow.push(serde_json::Value::String(w_entry));
            }
            let e_entry = format!("edit_file({cw_str})");
            if !allow.iter().any(|v| v.as_str() == Some(e_entry.as_str())) {
                allow.push(serde_json::Value::String(e_entry));
            }
        }
        has_allowed_commands = true;
        has_scoped_html_work = true;
    }
    if !has_scoped_html_work {
        deny.push("write_file(*)");
        deny.push("edit_file(*)");
    } else {
        deny.extend([
            "write_file(/Users)",
            "write_file(/etc)",
            "write_file(/private/etc)",
            "write_file(/var)",
            "write_file(/private/var)",
            "write_file(/Volumes)",
            "write_file(/opt)",
            "write_file(/Library)",
            "write_file(/System)",
            "edit_file(/Users)",
            "edit_file(/etc)",
            "edit_file(/private/etc)",
            "edit_file(/var)",
            "edit_file(/private/var)",
            "edit_file(/Volumes)",
            "edit_file(/opt)",
            "edit_file(/Library)",
            "edit_file(/System)",
        ]);
    }
    for repo_id in repo_ids {
        let reposcope_str = tools.reposcope_bin.to_string_lossy();
        let repo_bin_re = escape_regex_literal(&reposcope_str);
        let repo_id_re = escape_regex_literal(repo_id);
        let cmd_rule = format!(
            "command(regex:^{repo_bin_re} --repo {repo_id_re} (find|search|read|tree|log|status){SAFE_GUEST_CMD_ARGS_RE})"
        );
        allow.push(serde_json::Value::String(cmd_rule));
        has_allowed_commands = true;
    }
    if !has_allowed_commands {
        deny.push("command(*)");
    }
    deny.extend([
        "execute_url(*)",
        "download_url(*)",
        "mcp(*)",
        "read_file(/Users)",
        "read_file(/etc)",
        "read_file(/private/etc)",
        "read_file(/var)",
        "read_file(/private/var)",
        "read_file(/Volumes)",
        "read_file(/opt)",
        "read_file(/Library)",
        "read_file(/System)",
    ]);

    let settings = serde_json::json!({
        "agentMode": "",
        "toolPermission": "request-review",
        "permissions": {
            "allow": allow,
            "deny": deny
        }
    });
    settings.to_string()
}

#[cfg(target_os = "macos")]
pub(super) fn ensure_guest_keychain_link(guest_home: &Path) -> std::io::Result<()> {
    let Some(real_home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    ensure_guest_keychain_link_from(Path::new(&real_home), guest_home)
}

#[cfg(not(target_os = "macos"))]
pub(super) fn ensure_guest_keychain_link(_guest_home: &Path) -> std::io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn ensure_guest_keychain_link_from(real_home: &Path, guest_home: &Path) -> std::io::Result<()> {
    if real_home == guest_home {
        return Ok(());
    }
    let src = real_home.join("Library").join("Keychains");
    if !src.exists() {
        return Ok(());
    }
    let lib_dir = guest_home.join("Library");
    let dst = lib_dir.join("Keychains");

    if let Ok(meta) = std::fs::symlink_metadata(&dst) {
        if meta.file_type().is_symlink() {
            if dst.exists() {
                return Ok(());
            }
            std::fs::remove_file(&dst)?;
        } else {
            return Ok(());
        }
    }

    std::fs::create_dir_all(&lib_dir)?;
    std::os::unix::fs::symlink(&src, &dst)
}

const MAX_GUEST_SKILL_FILE_BYTES: u64 = 512 * 1024;

fn guest_skills_sync_lock() -> &'static std::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
}

fn write_file_atomic_if_changed(dst: &Path, bytes: &[u8], read_only: bool) -> std::io::Result<()> {
    if let Ok(existing) = std::fs::read(dst)
        && existing == bytes
    {
        return Ok(());
    }
    let parent = dst.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "destination has no parent",
        )
    })?;
    std::fs::create_dir_all(parent)?;
    let file_name = dst.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{nanos}", std::process::id()));
    std::fs::write(&tmp_path, bytes)?;
    #[cfg(unix)]
    if read_only {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o444));
    }
    #[cfg(not(unix))]
    let _ = read_only;
    if let Err(err) = std::fs::rename(&tmp_path, dst) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }
    Ok(())
}

fn read_safe_skill_file(skill_root_canon: &Path, candidate: &Path) -> Option<Vec<u8>> {
    let meta = std::fs::metadata(candidate).ok()?;
    if !meta.is_file() || meta.len() > MAX_GUEST_SKILL_FILE_BYTES {
        return None;
    }
    let canon = std::fs::canonicalize(candidate).ok()?;
    if !canon.starts_with(skill_root_canon) {
        return None;
    }
    std::fs::read(&canon).ok()
}

/// Safely materialize whitelisted guest skills into `staging_dir` (outside `/Users`)
/// and write `<guest_home>/.gemini/config/skills.json` with `include_only`.
///
/// Security invariants:
/// - Only skills listed in `allowed_skills` with valid `[A-Za-z0-9][A-Za-z0-9_-]*` names are synced.
/// - Prefers `GUEST_SKILL.md` over `SKILL.md` so guest instructions never leak host paths/credentials.
/// - Copies only `SKILL.md` and optional non-hidden `.md`/`.txt` regular files inside `references/`.
/// - Never copies `.env`, `scripts/`, hidden files, or symlinks escaping the skill directory.
/// - Removes stale skill directories whenever removed from the whitelist (hot-reload safe).
pub fn sync_guest_skills_dir(
    source_dir: &Path,
    staging_dir: &Path,
    guest_home: &Path,
    allowed_skills: &[String],
) -> std::io::Result<Vec<String>> {
    let _guard = guest_skills_sync_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());

    std::fs::create_dir_all(staging_dir)?;

    let mut seen = HashSet::new();
    let mut synced = Vec::new();

    for raw_name in allowed_skills {
        let name = raw_name.trim();
        if !is_valid_skill_name(name) || !seen.insert(name.to_string()) {
            continue;
        }
        let skill_src = source_dir.join(name);
        if !skill_src.is_dir() {
            continue;
        }
        let Ok(skill_src_canon) = std::fs::canonicalize(&skill_src) else {
            continue;
        };

        let guest_md = skill_src_canon.join("GUEST_SKILL.md");
        let default_md = skill_src_canon.join("SKILL.md");
        let skill_bytes = read_safe_skill_file(&skill_src_canon, &guest_md)
            .or_else(|| read_safe_skill_file(&skill_src_canon, &default_md));
        let Some(skill_bytes) = skill_bytes else {
            continue;
        };

        let dst_skill_dir = staging_dir.join(name);
        std::fs::create_dir_all(&dst_skill_dir)?;
        write_file_atomic_if_changed(&dst_skill_dir.join("SKILL.md"), &skill_bytes, true)?;

        // Sync optional safe references/*.md|*.txt files (non-hidden regular files only).
        let src_refs = skill_src_canon.join("references");
        let dst_refs = dst_skill_dir.join("references");
        let mut active_ref_names = HashSet::new();
        if src_refs.is_dir()
            && let Ok(entries) = std::fs::read_dir(&src_refs)
        {
            for entry in entries.flatten() {
                let fname_os = entry.file_name();
                let Some(fname) = fname_os.to_str() else {
                    continue;
                };
                if fname.starts_with('.') {
                    continue;
                }
                let path = entry.path();
                let lower = fname.to_ascii_lowercase();
                if !(lower.ends_with(".md") || lower.ends_with(".txt")) {
                    continue;
                }
                let Ok(sym_meta) = std::fs::symlink_metadata(&path) else {
                    continue;
                };
                if sym_meta.file_type().is_symlink() || !sym_meta.is_file() {
                    continue;
                }
                let Some(ref_bytes) = read_safe_skill_file(&skill_src_canon, &path) else {
                    continue;
                };
                std::fs::create_dir_all(&dst_refs)?;
                write_file_atomic_if_changed(&dst_refs.join(fname), &ref_bytes, true)?;
                active_ref_names.insert(fname.to_string());
            }
        }
        if dst_refs.exists() {
            if active_ref_names.is_empty() {
                let _ = std::fs::remove_dir_all(&dst_refs);
            } else if let Ok(entries) = std::fs::read_dir(&dst_refs) {
                for entry in entries.flatten() {
                    let fname = entry.file_name();
                    let keep = fname.to_str().is_some_and(|s| active_ref_names.contains(s));
                    if !keep {
                        let p = entry.path();
                        if p.is_dir() {
                            let _ = std::fs::remove_dir_all(&p);
                        } else {
                            let _ = std::fs::remove_file(&p);
                        }
                    }
                }
            }
        }

        // Remove any unexpected files/dirs inside dst_skill_dir.
        if let Ok(entries) = std::fs::read_dir(&dst_skill_dir) {
            for entry in entries.flatten() {
                let fname = entry.file_name();
                let keep = fname.to_str().is_some_and(|s| {
                    s == "SKILL.md" || (s == "references" && !active_ref_names.is_empty())
                });
                if !keep {
                    let p = entry.path();
                    if p.is_dir() {
                        let _ = std::fs::remove_dir_all(&p);
                    } else {
                        let _ = std::fs::remove_file(&p);
                    }
                }
            }
        }

        synced.push(name.to_string());
    }

    // Remove stale skill entries from staging_dir that are no longer whitelisted.
    let active_set: HashSet<&str> = synced.iter().map(String::as_str).collect();
    if let Ok(entries) = std::fs::read_dir(staging_dir) {
        for entry in entries.flatten() {
            let fname = entry.file_name();
            let keep = fname.to_str().is_some_and(|s| active_set.contains(s));
            if !keep {
                let p = entry.path();
                if p.is_dir() {
                    let _ = std::fs::remove_dir_all(&p);
                } else {
                    let _ = std::fs::remove_file(&p);
                }
            }
        }
    }

    // Write <guest_home>/.gemini/config/skills.json cleanly.
    let config_dir = guest_home.join(".gemini").join("config");
    std::fs::create_dir_all(&config_dir)?;
    let skills_json_path = config_dir.join("skills.json");
    let manifest = if synced.is_empty() {
        serde_json::json!({ "entries": [] })
    } else {
        serde_json::json!({
            "entries": [
                {
                    "path": staging_dir.to_string_lossy(),
                    "include_only": synced
                }
            ]
        })
    };
    let mut rendered =
        serde_json::to_string_pretty(&manifest).unwrap_or_else(|_| "{\"entries\":[]}".to_string());
    rendered.push('\n');
    write_file_atomic_if_changed(&skills_json_path, rendered.as_bytes(), false)?;

    Ok(synced)
}

#[cfg(test)]
mod tests;
