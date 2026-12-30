use super::*;
use serde_json::Value;
use std::time::SystemTime;
fn test_tools() -> RuntimeToolPaths {
    RuntimeToolPaths {
        qqscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/channels/qq/qqscope"),
        reposcope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/reposcope"),
        webscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/webscope"),
        biliscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/biliscope"),
        htmlscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/htmlscope"),
        xhsscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/xhsscope"),
        dyscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/dyscope"),
        xscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/xscope"),
        linuxdoscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/linuxdoscope"),
        imgscope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/imgscope"),
        memescope_bin: std::path::PathBuf::from("/opt/madoka/scripts/core/memescope"),
        guest_skills_dir: None,
        net_recover_bin: std::path::PathBuf::from("/opt/madoka/scripts/runtime/agy-net-recover.py"),
    }
}

#[cfg(unix)]
#[test]
fn ensure_guest_keychain_link_creates_and_repairs_symlink() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("madoka-keychain-test-{nanos}"));
    let real_home = root.join("real_home");
    let guest_home = root.join("guest_home");
    let real_keychains = real_home.join("Library").join("Keychains");
    std::fs::create_dir_all(&real_keychains).unwrap();
    std::fs::create_dir_all(&guest_home).unwrap();

    ensure_guest_keychain_link_from(&real_home, &guest_home).unwrap();
    let dst = guest_home.join("Library").join("Keychains");
    assert!(
        std::fs::symlink_metadata(&dst)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read_link(&dst).unwrap(), real_keychains);

    // Broken symlink gets repaired.
    std::fs::remove_file(&dst).unwrap();
    std::os::unix::fs::symlink(root.join("missing"), &dst).unwrap();
    ensure_guest_keychain_link_from(&real_home, &guest_home).unwrap();
    assert_eq!(std::fs::read_link(&dst).unwrap(), real_keychains);

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn guest_media_settings_allow_only_turn_dir_without_glob_and_deny_host() {
    let tools = test_tools();
    let json_str = build_guest_media_settings(Path::new("/tmp/madoka-media/turn-123"), &tools);
    let v: serde_json::Value = serde_json::from_str(&json_str).unwrap();
    assert_eq!(v["toolPermission"], "request-review");
    assert_eq!(v["agentMode"], "");
    let allow: Vec<&str> = v["permissions"]["allow"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    assert!(allow.contains(&"read_url(*)"));
    assert!(allow.contains(&"read_file(/tmp/madoka-media/turn-123)"));
    assert!(allow.contains(&"read_file(/private/tmp/madoka-media/turn-123)"));
    assert!(!allow.iter().any(|s| s.ends_with("/*)")));

    let deny: Vec<&str> = v["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    assert!(deny.contains(&"command(*)"));
    assert!(deny.contains(&"write_file(*)"));
    assert!(deny.contains(&"read_file(/Users)"));
}

#[test]
fn guest_scoped_settings_lock_command_regex_to_scope_and_dir() {
    let tools = test_tools();
    let json_str = build_guest_scoped_settings(
        Path::new("/tmp/madoka-media/turn-99"),
        Some(GuestScope::Group(100001)),
        &[],
        &tools,
    );
    let v: serde_json::Value = serde_json::from_str(&json_str).unwrap();
    assert_eq!(v["toolPermission"], "request-review");
    let allow: Vec<&str> = v["permissions"]["allow"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    let expected_rule = format!(
        "command(regex:^/opt/madoka/scripts/channels/qq/qqscope --scope group:100001 --media-dir /tmp/madoka-media/turn-99 (history|search|sync|msg|members|avatar|essence|files|file-get|forward|download|react|escalate){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_web_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/webscope (fetch|head){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_web_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_bili_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/biliscope --media-dir /tmp/madoka-media/turn-99 (video|frames|audio|search|user|user-videos|hot|rank){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_bili_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_html_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/htmlscope --media-dir /tmp/madoka-media/turn-99 render{SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_html_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_xhs_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/xhsscope --media-dir /tmp/madoka-media/turn-99 (info|download){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_xhs_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_dy_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/dyscope --media-dir /tmp/madoka-media/turn-99 (info|download){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_dy_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_x_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/xscope --media-dir /tmp/madoka-media/turn-99 (info|download){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_x_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_linuxdo_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/linuxdoscope feed (top|latest|develop|resource|gossip|general|welfare){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_linuxdo_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let expected_meme_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/memescope (search|detail|recent|hot){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_meme_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    assert!(allow.contains(&"read_file(/tmp/madoka-media/turn-99)"));
    assert!(allow.contains(&"write_file(/tmp/madoka-media/turn-99/work)"));
    assert!(allow.contains(&"edit_file(/tmp/madoka-media/turn-99/work)"));
    assert!(!allow.iter().any(|s| s.contains("reposcope")));

    let deny: Vec<&str> = v["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    assert!(!deny.contains(&"command(*)"));
    assert!(!deny.contains(&"write_file(*)"));
    assert!(deny.contains(&"write_file(/Users)"));
    assert!(deny.contains(&"edit_file(/Users)"));
    assert!(deny.contains(&"mcp(*)"));
    assert!(deny.contains(&"execute_url(*)"));
    assert!(deny.contains(&"download_url(*)"));
    assert!(deny.contains(&"read_file(/Users)"));
}

#[test]
fn guest_scoped_settings_include_reposcope_only_for_granted_repos() {
    let tools = test_tools();
    let json_str = build_guest_scoped_settings(
        Path::new("/tmp/madoka-media/turn-100"),
        Some(GuestScope::Group(100002)),
        &["sample-docs"],
        &tools,
    );
    let v: serde_json::Value = serde_json::from_str(&json_str).unwrap();
    let allow: Vec<&str> = v["permissions"]["allow"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    let expected_repo_rule = format!(
        "command(regex:^/opt/madoka/scripts/core/reposcope --repo sample-docs (find|search|read|tree|log|status){SAFE_GUEST_CMD_ARGS_RE})"
    );
    assert!(
        allow.contains(&expected_repo_rule.as_str()),
        "allow rules were: {allow:?}"
    );
    let deny: Vec<&str> = v["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    assert!(deny.contains(&"write_file(/Users)"));
    assert!(deny.contains(&"read_file(/Users)"));
}

#[test]
fn detects_guest_conversations_bound_to_ephemeral_media_dirs() {
    let tmp_home = std::env::temp_dir().join(format!(
        "madoka-guest-ws-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db_dir = tmp_home.join(".gemini/antigravity-cli");
    std::fs::create_dir_all(&db_dir).unwrap();
    let db_path = db_dir.join("conversation_summaries.db");

    let init_sql = r#"
        PRAGMA journal_mode = WAL;
        CREATE TABLE conversation_summaries (
            conversation_id TEXT PRIMARY KEY,
            workspace_uris TEXT NOT NULL
        );
        INSERT INTO conversation_summaries VALUES
            ('bad-conv-1', '["file:///private/tmp/madoka-media/turn-26183-109"]'),
            ('good-conv-2', '["file:///opt/workspace/madoka/empty_cwd"]');
    "#;
    let status = std::process::Command::new("/usr/bin/sqlite3")
        .arg(&db_path)
        .arg(init_sql)
        .status()
        .expect("sqlite3 should be available");
    assert!(status.success());
    // Simulate idle WAL database with no active -shm file (where sqlite3 -readonly fails with code 14).
    let _ = std::fs::remove_file(db_dir.join("conversation_summaries.db-shm"));
    let _ = std::fs::remove_file(db_dir.join("conversation_summaries.db-wal"));

    assert!(guest_conversation_has_ephemeral_workspace(
        &tmp_home,
        "bad-conv-1"
    ));
    assert!(!guest_conversation_has_ephemeral_workspace(
        &tmp_home,
        "good-conv-2"
    ));
    assert!(!guest_conversation_has_ephemeral_workspace(
        &tmp_home,
        "missing-conv"
    ));
    assert!(!guest_conversation_has_ephemeral_workspace(
        &tmp_home,
        "bad' OR '1'='1"
    ));

    let _ = std::fs::remove_dir_all(&tmp_home);
}

#[test]
fn sync_guest_skills_dir_materializes_sanitized_subset_and_cleans_stale() {
    let nanos = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "madoka-guest-skills-test-{}-{nanos}",
        std::process::id()
    ));
    let src = root.join("src_skills");
    let staging = root.join("staging");
    let guest_home = root.join("guest_home");

    // Skill A: has both GUEST_SKILL.md and SKILL.md + sensitive .env + scripts + safe references.
    let skill_a = src.join("demo-service");
    std::fs::create_dir_all(skill_a.join("scripts")).unwrap();
    std::fs::create_dir_all(skill_a.join("references")).unwrap();
    std::fs::write(skill_a.join("SKILL.md"), "owner version with /Users/secret").unwrap();
    std::fs::write(skill_a.join("GUEST_SKILL.md"), "guest sanitized version").unwrap();
    std::fs::write(skill_a.join(".env"), "API_KEY=secret").unwrap();
    std::fs::write(skill_a.join("scripts/run.py"), "print('host')").unwrap();
    std::fs::write(skill_a.join("references/guide.md"), "safe reference").unwrap();
    std::fs::write(skill_a.join("references/.secret.md"), "hidden").unwrap();
    std::fs::write(skill_a.join("references/leak.env"), "SECRET=1").unwrap();

    // Skill B: only SKILL.md.
    let skill_b = src.join("chuanzi-banter");
    std::fs::create_dir_all(&skill_b).unwrap();
    std::fs::write(skill_b.join("SKILL.md"), "banter guide").unwrap();

    // Skill C: sensitive owner-only skill (not whitelisted).
    let skill_c = src.join("bitwarden");
    std::fs::create_dir_all(&skill_c).unwrap();
    std::fs::write(skill_c.join("SKILL.md"), "vault").unwrap();

    let synced = sync_guest_skills_dir(
        &src,
        &staging,
        &guest_home,
        &[
            "demo-service".to_string(),
            "chuanzi-banter".to_string(),
            "../escape".to_string(),
            "missing-skill".to_string(),
        ],
    )
    .unwrap();
    assert_eq!(
        synced,
        vec!["demo-service".to_string(), "chuanzi-banter".to_string()]
    );

    // Prefers GUEST_SKILL.md and strips .env / scripts / hidden / non-md refs.
    assert_eq!(
        std::fs::read_to_string(staging.join("demo-service/SKILL.md")).unwrap(),
        "guest sanitized version"
    );
    assert!(!staging.join("demo-service/.env").exists());
    assert!(!staging.join("demo-service/scripts").exists());
    assert_eq!(
        std::fs::read_to_string(staging.join("demo-service/references/guide.md")).unwrap(),
        "safe reference"
    );
    assert!(!staging.join("demo-service/references/.secret.md").exists());
    assert!(!staging.join("demo-service/references/leak.env").exists());
    assert!(!staging.join("bitwarden").exists());
    assert_eq!(
        std::fs::read_to_string(staging.join("chuanzi-banter/SKILL.md")).unwrap(),
        "banter guide"
    );

    // Manifest points to staging dir with include_only.
    let manifest_raw =
        std::fs::read_to_string(guest_home.join(".gemini/config/skills.json")).unwrap();
    let manifest: Value = serde_json::from_str(&manifest_raw).unwrap();
    assert_eq!(
        manifest["entries"][0]["path"],
        staging.to_string_lossy().as_ref()
    );
    assert_eq!(
        manifest["entries"][0]["include_only"],
        serde_json::json!(["demo-service", "chuanzi-banter"])
    );

    // Hot-reload removal cleans stale directory and updates skills.json.
    let synced2 =
        sync_guest_skills_dir(&src, &staging, &guest_home, &["chuanzi-banter".to_string()])
            .unwrap();
    assert_eq!(synced2, vec!["chuanzi-banter".to_string()]);
    assert!(!staging.join("demo-service").exists());
    assert!(staging.join("chuanzi-banter/SKILL.md").is_file());

    // Empty whitelist empties staging and writes entries: [].
    let synced3 = sync_guest_skills_dir(&src, &staging, &guest_home, &[]).unwrap();
    assert!(synced3.is_empty());
    assert!(!staging.join("chuanzi-banter").exists());
    let manifest_empty: Value = serde_json::from_str(
        &std::fs::read_to_string(guest_home.join(".gemini/config/skills.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest_empty["entries"], serde_json::json!([]));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn guest_scoped_settings_allow_guest_skills_dir_and_content_scopes_while_denying_users() {
    let mut tools = test_tools();
    tools.guest_skills_dir = Some(std::path::PathBuf::from("/tmp/madoka-guest-skills"));
    let json_str = build_guest_scoped_settings(
        Path::new("/tmp/madoka-media/turn-99"),
        Some(GuestScope::Group(100001)),
        &[],
        &tools,
    );
    let v: Value = serde_json::from_str(&json_str).unwrap();
    let allow: Vec<&str> = v["permissions"]["allow"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();
    let deny: Vec<&str> = v["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x.as_str())
        .collect();

    assert!(allow.contains(&"read_file(/tmp/madoka-guest-skills)"));
    assert!(allow.contains(&"read_file(/private/tmp/madoka-guest-skills)"));
    assert!(
        allow
            .iter()
            .any(|r| r.contains("biliscope") && r.contains("frames"))
    );
    assert!(
        allow
            .iter()
            .any(|r| r.contains("xhsscope") && r.contains("(info|download)"))
    );
    assert!(
        allow
            .iter()
            .any(|r| r.contains("xscope") && r.contains("(info|download)"))
    );
    assert!(
        allow
            .iter()
            .any(|r| r.contains("linuxdoscope") && r.contains("feed"))
    );
    assert!(
        allow
            .iter()
            .any(|r| r.contains("memescope") && r.contains("(search|detail|recent|hot)"))
    );
    assert!(deny.contains(&"read_file(/Users)"));
}
