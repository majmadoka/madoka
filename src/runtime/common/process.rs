use super::{is_cancelled, wait_cancelled};
use crate::core::config::AppConfig;
use crate::runtime::{AgentError, AgentRequest};
use std::path::Path;
use std::process::{ExitStatus, Output, Stdio};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStderr, Command};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Always drain stderr so a noisy child cannot block, but retain only a diagnostic prefix.
pub fn drain_stderr(mut stderr: ChildStderr) -> JoinHandle<Vec<u8>> {
    tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = (&mut stderr).take(4096).read_to_end(&mut buf).await;
        let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
        buf
    })
}

pub async fn finish_stderr(task: Option<JoinHandle<Vec<u8>>>) -> Vec<u8> {
    let Some(mut task) = task else {
        return Vec::new();
    };
    match tokio::time::timeout(Duration::from_secs(2), &mut task).await {
        Ok(result) => result.unwrap_or_default(),
        Err(_) => {
            task.abort();
            Vec::new()
        }
    }
}

pub(crate) fn sanitize_cli_arg(s: &str) -> std::borrow::Cow<'_, str> {
    if s.as_bytes().contains(&0) {
        std::borrow::Cow::Owned(s.replace('\0', ""))
    } else {
        std::borrow::Cow::Borrowed(s)
    }
}

/// Always anchor guest sessions to the persistent read-only `guest_cwd` rather than a
/// per-turn ephemeral `media_dir` (which is deleted after the first turn finishes, causing
/// subsequent resumed turns to fail every `run_command` with "no such directory").
/// Access to the current turn's `media_dir` is granted via `--settings` `read_file(...)`
/// rules and `MADOKA_GUEST_MEDIA_DIR`.
pub(crate) fn resolve_ask_cwd<'a>(
    is_owner: bool,
    owner_cwd: &'a Path,
    guest_cwd: &'a Path,
) -> &'a Path {
    if is_owner { owner_cwd } else { guest_cwd }
}

pub fn apply_runtime_env(cmd: &mut Command, cfg: &AppConfig, req: Option<&AgentRequest<'_>>) {
    if !cfg.proxy_url.is_empty() {
        cmd.env("HTTP_PROXY", &cfg.proxy_url);
        cmd.env("HTTPS_PROXY", &cfg.proxy_url);
        cmd.env(
            "NO_PROXY",
            "localhost,127.0.0.1,100.64.0.0/10,192.168.0.0/16",
        );
    }
    cmd.env("MADOKA_STATE_DIR", &cfg.state_dir);
    cmd.env("MADOKA_SCRIPTS_DIR", &cfg.scripts_dir);
    cmd.env("MADOKA_OWNER_NAME", &cfg.owner_name);

    // Do not inherit turn-scoped values from a parent process.
    for key in [
        "MADOKA_OWNER_TURN",
        "MADOKA_PROGRESS_FILE",
        "MADOKA_GUEST_MEDIA_DIR",
        "MADOKA_GUEST_SCOPE",
        "MADOKA_GUEST_REPOS",
    ] {
        cmd.env_remove(key);
    }
    let Some(req) = req else { return };
    if req.is_owner {
        cmd.env("MADOKA_OWNER_TURN", "1");
        if let Some(pf) = req.progress_file {
            cmd.env("MADOKA_PROGRESS_FILE", pf);
        }
    } else {
        let tools = cfg.runtime_tool_paths();
        cmd.env("MADOKA_HTMLSCOPE_BIN", &tools.htmlscope_bin);
        cmd.env("MADOKA_XHSSCOPE_BIN", &tools.xhsscope_bin);
        cmd.env("MADOKA_DYSCOPE_BIN", &tools.dyscope_bin);
        cmd.env("MADOKA_XSCOPE_BIN", &tools.xscope_bin);
        cmd.env("MADOKA_LINUXDOSCOPE_BIN", &tools.linuxdoscope_bin);
        cmd.env("MADOKA_IMGSCOPE_BIN", &tools.imgscope_bin);
        cmd.env("MADOKA_MEMESCOPE_BIN", &tools.memescope_bin);

        if let Some(dir) = req.media_dir {
            cmd.env("MADOKA_GUEST_MEDIA_DIR", dir);
        }
        if let Some(scope) = req.guest_scope {
            cmd.env("MADOKA_GUEST_SCOPE", scope.as_arg());
        }
        if !req.repo_ids.is_empty() {
            cmd.env("MADOKA_GUEST_REPOS", req.repo_ids.join(","));
        }
    }
}
pub async fn terminate_child(child: &mut Child, pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pid {
        let _ = Command::new("/bin/kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        if tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .is_ok()
        {
            return;
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

pub async fn wait_child_status(
    child: &mut Child,
    timeout_secs: u64,
) -> Result<std::io::Result<ExitStatus>, ()> {
    if timeout_secs == 0 {
        Ok(child.wait().await)
    } else {
        tokio::time::timeout(Duration::from_secs(timeout_secs), child.wait())
            .await
            .map_err(|_| ())
    }
}

pub(crate) async fn run_command_cancellable(
    cmd: &mut Command,
    timeout_secs: u64,
    spawn_err_prefix: &str,
    timeout_msg: String,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Result<Output, AgentError> {
    if is_cancelled(cancel_rx) {
        return Err(AgentError::Cancelled);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| AgentError::Failed(format!("{spawn_err_prefix}: {e}")))?;
    let pid = child.id();

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let stdout_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(mut out) = stdout_pipe {
            let _ = out.read_to_end(&mut buf).await;
        }
        buf
    });
    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(mut err) = stderr_pipe {
            let _ = err.read_to_end(&mut buf).await;
        }
        buf
    });

    let status = tokio::select! {
        biased;
        _ = wait_cancelled(cancel_rx) => {
            terminate_child(&mut child, pid).await;
            stdout_task.abort();
            stderr_task.abort();
            return Err(AgentError::Cancelled);
        }
        res = wait_child_status(&mut child, timeout_secs) => {
            match res {
                Ok(Ok(status)) => status,
                Ok(Err(e)) => {
                    terminate_child(&mut child, pid).await;
                    stdout_task.abort();
                    stderr_task.abort();
                    return Err(AgentError::Failed(format!("{spawn_err_prefix}: {e}")));
                }
                Err(()) => {
                    terminate_child(&mut child, pid).await;
                    stdout_task.abort();
                    stderr_task.abort();
                    return Err(AgentError::Failed(timeout_msg));
                }
            }
        }
    };

    let stdout = stdout_task.await.unwrap_or_default();
    let stderr = stderr_task.await.unwrap_or_default();
    if is_cancelled(cancel_rx) {
        return Err(AgentError::Cancelled);
    }
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    #[tokio::test]
    async fn run_command_cancellable_terminates_running_child() {
        let (tx, mut rx) = watch::channel(false);
        let mut cmd = Command::new("/bin/sleep");
        cmd.arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let started = std::time::Instant::now();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            let _ = tx.send(true);
        });

        let res =
            run_command_cancellable(&mut cmd, 0, "sleep failed", "timeout".to_string(), &mut rx)
                .await;
        assert_eq!(res.unwrap_err(), AgentError::Cancelled);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn sanitize_cli_arg_strips_nul_bytes_without_allocating_for_clean_text() {
        let clean = sanitize_cli_arg("正常文本\n第二行");
        assert!(matches!(clean, std::borrow::Cow::Borrowed(_)));
        assert_eq!(clean.as_ref(), "正常文本\n第二行");

        let dirty = sanitize_cli_arg("第一段\n\0第二段\0结尾");
        assert!(matches!(dirty, std::borrow::Cow::Owned(_)));
        assert_eq!(dirty.as_ref(), "第一段\n第二段结尾");
        assert!(!dirty.as_bytes().contains(&0));
    }

    #[test]
    fn resolve_ask_cwd_always_uses_persistent_guest_cwd() {
        let owner_dir = Path::new("/opt/workspace");
        let guest_dir = Path::new("/opt/workspace/madoka/empty_cwd");
        assert_eq!(resolve_ask_cwd(true, owner_dir, guest_dir), owner_dir);
        assert_eq!(resolve_ask_cwd(false, owner_dir, guest_dir), guest_dir);
    }
}
