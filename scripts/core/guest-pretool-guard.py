#!/usr/bin/env python3
"""PreToolUse guard hook for madoka guest (read-only) sessions.

Instead of letting agy's headless request-review hard-abort the turn with an
empty response when a guest agent accidentally tries an out-of-policy tool
(e.g. curl, ls, reading files outside media_dir), this hook intercepts
disallowed calls early and returns a clear PreToolUse denial reason as a tool
error result. The agent stays alive in the same turn and can pivot to allowed
read-only tools (search_web, qqscope, reposcope) or answer honestly from what
it already found, while genuine write requests prompt the agent to decline
naturally in character.

Hard security enforcement remains in agy's --settings permissions allow/deny.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

_SCRIPTS_ROOT = Path(__file__).resolve().parents[1]
QQSCOPE_BIN = os.environ.get("MADOKA_QQSCOPE_BIN", str(_SCRIPTS_ROOT / "channels" / "qq" / "qqscope"))
REPOSCOPE_BIN = os.environ.get("MADOKA_REPOSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "reposcope"))
WEBSCOPE_BIN = os.environ.get("MADOKA_WEBSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "webscope"))
BILISCOPE_BIN = os.environ.get("MADOKA_BILISCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "biliscope"))
HTMLSCOPE_BIN = os.environ.get("MADOKA_HTMLSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "htmlscope"))
XHSSCOPE_BIN = os.environ.get("MADOKA_XHSSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "xhsscope"))
DYSCOPE_BIN = os.environ.get("MADOKA_DYSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "dyscope"))
XSCOPE_BIN = os.environ.get("MADOKA_XSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "xscope"))
LINUXDOSCOPE_BIN = os.environ.get("MADOKA_LINUXDOSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "linuxdoscope"))
IMGSCOPE_BIN = os.environ.get("MADOKA_IMGSCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "imgscope"))
MEMESCOPE_BIN = os.environ.get("MADOKA_MEMESCOPE_BIN", str(_SCRIPTS_ROOT / "core" / "memescope"))

ALLOWED_SKILL_DOC_EXTS = {".md", ".txt"}

SCOPED_HTML_WRITE_TOOLS = {
    "write_file",
    "edit_file",
}

ALLOWED_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
DEFAULT_IMAGE_GEN_COOLDOWN_SECS = 600
RECIPIENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,128}$")

ALWAYS_ALLOWED_TOOLS = {
    "search_web",
    "read_url",
    "read_url_content",
    "fetch_url",
}

READ_FILE_TOOLS = {
    "read_file",
    "view_file",
    "view_file_outline",
    "view_code_item",
}

WRITE_TOOLS = {
    "write_file",
    "edit_file",
    "write_to_file",
    "replace_file_content",
    "multi_replace_file_content",
    "delete_file",
    "schedule",
    "swarm",
    "run_workflow",
    "invoke_subagent",
    "define_subagent",
    "manage_subagents",
    "send_message",
}

MUTATING_CMD_PATTERNS = (
    r"\b(rm|rmdir|mv|cp|chmod|chown|touch|mkdir|tee|dd|truncate)\b",
    r"\bgit\s+(commit|push|reset|clean|checkout|rebase|merge|branch\s+-[dD])\b",
    r"\bsed\s+-i\b",
    r"\b(launchctl|kill|pkill|killall|reboot|shutdown)\b",
    r"\bqqcli\s+(send-group|send-private|approve-friend|approve-group)\b",
    r"(?:^|\s)>>?(?:\s|$)",
)


def _is_path_within(candidate: str, allowed_dir: str) -> bool:
    if not candidate or not allowed_dir:
        return False
    try:
        cand_real = os.path.realpath(os.path.abspath(candidate))
        dir_real = os.path.realpath(os.path.abspath(allowed_dir))
    except OSError:
        return False
    return cand_real == dir_real or cand_real.startswith(dir_real + os.sep)


# Allow `&` only inside balanced single/double quotes (e.g. multi-query URLs like XHS/Bili links).
# Backslash and all other shell metacharacters remain forbidden everywhere so quotes cannot be escaped.
_SAFE_ARGS_RE = r'''( (?:[^\r\n;|&`$><\\()'"]|"[^\r\n;|`$><\\()"]*"|'[^\r\n;|`$><\\()']*')*)?$'''


def _is_allowed_command(
    cmd: str,
    scope: str,
    media_dir: str,
    repo_ids: List[str],
) -> bool:
    cmd = cmd.strip()
    if not cmd:
        return False

    if scope and media_dir:
        pat = (
            r"^"
            + re.escape(QQSCOPE_BIN)
            + r" --scope "
            + re.escape(scope)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" (history|search|sync|msg|members|avatar|essence|files|file-get|forward|download|react|escalate)"
            + _SAFE_ARGS_RE
        )
        if re.match(pat, cmd):
            return True

        web_pat = (
            r"^"
            + re.escape(WEBSCOPE_BIN)
            + r" (fetch|head)"
            + _SAFE_ARGS_RE
        )
        if re.match(web_pat, cmd):
            return True

        bili_pat = (
            r"^"
            + re.escape(BILISCOPE_BIN)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" (video|frames|audio|search|user|user-videos|hot|rank)"
            + _SAFE_ARGS_RE
        )
        if re.match(bili_pat, cmd):
            return True

        html_pat = (
            r"^"
            + re.escape(HTMLSCOPE_BIN)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" render"
            + _SAFE_ARGS_RE
        )
        if re.match(html_pat, cmd):
            return True

        xhs_pat = (
            r"^"
            + re.escape(XHSSCOPE_BIN)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" (info|download)"
            + _SAFE_ARGS_RE
        )
        if re.match(xhs_pat, cmd):
            return True

        dy_pat = (
            r"^"
            + re.escape(DYSCOPE_BIN)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" (info|download)"
            + _SAFE_ARGS_RE
        )
        if re.match(dy_pat, cmd):
            return True

        x_pat = (
            r"^"
            + re.escape(XSCOPE_BIN)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" (info|download)"
            + _SAFE_ARGS_RE
        )
        if re.match(x_pat, cmd):
            return True

        linuxdo_pat = (
            r"^"
            + re.escape(LINUXDOSCOPE_BIN)
            + r" feed (top|latest|develop|resource|gossip|general|welfare)"
            + _SAFE_ARGS_RE
        )
        if re.match(linuxdo_pat, cmd):
            return True

        img_pat = (
            r"^"
            + re.escape(IMGSCOPE_BIN)
            + r" --media-dir "
            + re.escape(media_dir)
            + r" search"
            + _SAFE_ARGS_RE
        )
        if re.match(img_pat, cmd):
            return True

        meme_pat = (
            r"^"
            + re.escape(MEMESCOPE_BIN)
            + r" (search|detail|recent|hot)"
            + _SAFE_ARGS_RE
        )
        if re.match(meme_pat, cmd):
            return True

    for repo_id in repo_ids:
        rid = repo_id.strip()
        if not rid:
            continue
        pat = (
            r"^"
            + re.escape(REPOSCOPE_BIN)
            + r" --repo "
            + re.escape(rid)
            + r" (find|search|read|tree|log|status)"
            + _SAFE_ARGS_RE
        )
        if re.match(pat, cmd):
            return True

    return False


def _looks_mutating_command(cmd: str) -> bool:
    for pat in MUTATING_CMD_PATTERNS:
        if re.search(pat, cmd):
            return True
    return False


def _available_tools_hint(scope: str, media_dir: str, repo_ids: List[str]) -> str:
    parts = ["search_web"]
    if scope and media_dir:
        parts.append("本轮的 qqscope 命令（只读查询与往期历史拉取含 history/sync/search/members/avatar/essence/files/file-get/forward/download，群聊支持 react，遇到合理且未提过的能力/权限诉求可用 escalate 查重并提报管理员审核）")
        parts.append(f"{WEBSCOPE_BIN} fetch <公网URL>（只读网页/公众号抓取）")
        parts.append(f"{BILISCOPE_BIN} --media-dir {media_dir} <video|frames|audio|search|user|user-videos|hot|rank>（B站只读查询、雪碧图抽帧看画面与音频收听）")
        parts.append(f"{XHSSCOPE_BIN} --media-dir {media_dir} <info|download> <小红书链接>（小红书零登录直连读正文与无水印图）")
        parts.append(f"{DYSCOPE_BIN} --media-dir {media_dir} <info|download> <抖音链接>（抖音零登录直连读文案、视频抽帧/提音轨与图集无水印图）")
        parts.append(f"{XSCOPE_BIN} --media-dir {media_dir} <info|download> <X/Twitter链接>（X/Twitter零登录只读看推文与配图）")
        parts.append(f"{LINUXDOSCOPE_BIN} feed <top|latest|develop|resource|gossip|general|welfare>（LINUX DO 公开只读 RSS）")
        parts.append(f"{MEMESCOPE_BIN} <search|detail|recent|hot>（中文网络热梗/黑话零登录只读速查，cnmeme.wiki）")
        parts.append(f"{HTMLSCOPE_BIN} --media-dir {media_dir} render --file {media_dir}/work/<名称>.html（断网沙箱将HTML渲染成PNG）")
        parts.append("invoke_subagent(TypeName='image-generator')（原生生图）")
    if repo_ids:
        parts.append("本轮的 reposcope 仓库只读命令（" + "/".join(repo_ids) + "）")
    if media_dir:
        parts.append("read_file 读取本轮媒体目录")
    return "、".join(parts)


def _is_fresh_guest_brain_image(path: str, brain_dir: str, turn_start_raw: str) -> bool:
    if not path or not brain_dir:
        return False
    if not _is_path_within(path, brain_dir):
        return False
    try:
        real_path = Path(os.path.realpath(os.path.abspath(path)))
        real_root = Path(os.path.realpath(os.path.abspath(brain_dir)))
        rel = real_path.relative_to(real_root)
    except Exception:
        return False
    if any(part.startswith(".") for part in rel.parts):
        return False
    if real_path.suffix.lower() not in ALLOWED_IMAGE_EXTS:
        return False
    if not real_path.is_file():
        return False
    try:
        turn_start = float(turn_start_raw)
    except (TypeError, ValueError):
        return False
    try:
        return real_path.stat().st_mtime >= turn_start - 5.0
    except OSError:
        return False


def _is_allowed_guest_skill_doc(path: str, skills_dir: str) -> bool:
    if not path or not skills_dir:
        return False
    if not _is_path_within(path, skills_dir):
        return False
    try:
        real_path = Path(os.path.realpath(os.path.abspath(path)))
        real_root = Path(os.path.realpath(os.path.abspath(skills_dir)))
        rel = real_path.relative_to(real_root)
    except Exception:
        return False
    if not rel.parts or any(part.startswith(".") for part in rel.parts):
        return False
    if real_path.suffix.lower() not in ALLOWED_SKILL_DOC_EXTS:
        return False
    return real_path.is_file()


def _parse_cooldown_secs(env_map: Dict[str, str]) -> int:
    raw = (env_map.get("MADOKA_GUEST_IMAGE_COOLDOWN_SECS") or "").strip()
    if not raw:
        return DEFAULT_IMAGE_GEN_COOLDOWN_SECS
    try:
        val = int(raw)
    except ValueError:
        return DEFAULT_IMAGE_GEN_COOLDOWN_SECS
    return max(0, val)


def _rate_limit_file(env_map: Dict[str, str]) -> Optional[Path]:
    raw = (env_map.get("MADOKA_GUEST_IMAGE_RATE_FILE") or "").strip()
    if raw:
        return Path(raw)
    return Path("/tmp/madoka-guest-image-rate-limit.json")


def _format_duration_cn(secs: float) -> str:
    total = max(1, int(round(secs)))
    mins, rem = divmod(total, 60)
    if mins > 0 and rem > 0:
        return f"{mins}分{rem}秒"
    if mins > 0:
        return f"{mins}分钟"
    return f"{rem}秒"


def _check_or_consume_image_quota(
    scope: str,
    cooldown_secs: int,
    rate_file: Optional[Path],
    consume: bool,
    now: Optional[float] = None,
) -> Tuple[bool, float]:
    if cooldown_secs <= 0 or not scope or rate_file is None:
        return True, 0.0

    ts_now = time.time() if now is None else float(now)
    try:
        rate_file.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        return True, 0.0

    lock_path = rate_file.with_name(rate_file.name + ".lock")
    try:
        with open(lock_path, "a+", encoding="utf-8") as lock_f:
            fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
            try:
                scopes: Dict[str, float] = {}
                if rate_file.is_file():
                    try:
                        loaded = json.loads(rate_file.read_text(encoding="utf-8"))
                        raw_scopes = loaded.get("scopes") if isinstance(loaded, dict) else None
                        if isinstance(raw_scopes, dict):
                            for k, v in raw_scopes.items():
                                if isinstance(k, str) and isinstance(v, (int, float)):
                                    scopes[k] = float(v)
                    except Exception:
                        scopes = {}

                last_ts = scopes.get(scope)
                if last_ts is not None:
                    elapsed = ts_now - last_ts
                    if 0 <= elapsed < cooldown_secs:
                        return False, float(cooldown_secs) - elapsed

                if consume:
                    prune_before = ts_now - max(float(cooldown_secs) * 2.0, 3600.0)
                    cleaned = {
                        k: v for k, v in scopes.items() if v >= prune_before and v <= ts_now + 60.0
                    }
                    cleaned[scope] = ts_now
                    payload = json.dumps({"scopes": cleaned}, ensure_ascii=False, indent=2) + "\n"
                    tmp_path = rate_file.with_name(f"{rate_file.name}.tmp.{os.getpid()}")
                    tmp_path.write_text(payload, encoding="utf-8")
                    os.replace(tmp_path, rate_file)
                return True, 0.0
            finally:
                fcntl.flock(lock_f.fileno(), fcntl.LOCK_UN)
    except OSError:
        return True, 0.0


def _validate_generate_image_args(
    args: Dict[str, Any],
    media_dir: str,
    guest_brain_dir: str,
    turn_start_raw: str,
) -> Optional[str]:
    image_name = str(args.get("ImageName") or args.get("image_name") or "").strip()
    if image_name and ("/" in image_name or "\\" in image_name or ".." in image_name):
        return f"ImageName 不允许包含路径分隔符或相对穿越片段（{image_name}）"

    raw_paths = args.get("ImagePaths")
    if raw_paths is None:
        raw_paths = args.get("image_paths")
    if raw_paths is None:
        return None

    paths: List[str] = []
    if isinstance(raw_paths, str):
        stripped = raw_paths.strip()
        if stripped.startswith("["):
            try:
                parsed = json.loads(stripped)
                if isinstance(parsed, list):
                    paths = [str(p).strip() for p in parsed if str(p).strip()]
                else:
                    paths = [stripped]
            except Exception:
                paths = [stripped]
        elif stripped:
            paths = [stripped]
    elif isinstance(raw_paths, (list, tuple)):
        paths = [str(p).strip() for p in raw_paths if str(p).strip()]
    else:
        return "ImagePaths 参数格式无效"

    for p in paths:
        if media_dir and _is_path_within(p, media_dir):
            continue
        if _is_fresh_guest_brain_image(p, guest_brain_dir, turn_start_raw):
            continue
        return f"参考图路径不在本轮允许目录内（{p}）"
    return None


def _is_allowed_html_work_path(path: str, media_dir: str) -> bool:
    if not path or not media_dir:
        return False
    work_dir = os.path.join(media_dir, "work")
    if not _is_path_within(path, work_dir):
        return False
    ext = os.path.splitext(path)[1].lower()
    return ext in (".html", ".htm")


def evaluate_tool_call(
    payload: Dict[str, Any],
    env: Optional[Dict[str, str]] = None,
    now: Optional[float] = None,
) -> Tuple[str, Optional[str]]:
    env_map = env if env is not None else os.environ
    # Owner-invoked turns inside a shared group session run under guest_home so
    # owner and group members resume the same conversation; Rust madoka strips
    # MADOKA_OWNER_TURN on every non-owner turn and sets it to "1" only for owner turns.
    if (env_map.get("MADOKA_OWNER_TURN") or "").strip() == "1":
        return "allow", None
    media_dir = (env_map.get("MADOKA_GUEST_MEDIA_DIR") or "").strip()
    scope = (env_map.get("MADOKA_GUEST_SCOPE") or "").strip()
    guest_brain_dir = (env_map.get("MADOKA_GUEST_BRAIN_DIR") or "").strip()
    guest_skills_dir = (env_map.get("MADOKA_GUEST_SKILLS_DIR") or "").strip()
    turn_start_raw = (env_map.get("MADOKA_GUEST_TURN_START") or "").strip()
    cooldown_secs = _parse_cooldown_secs(env_map)
    rate_file = _rate_limit_file(env_map)
    repo_ids = [
        r.strip()
        for r in (env_map.get("MADOKA_GUEST_REPOS") or "").split(",")
        if r.strip()
    ]

    tool_call = payload.get("toolCall") or {}
    name = str(tool_call.get("name") or "").strip()
    args = tool_call.get("args") or {}
    if not isinstance(args, dict):
        args = {}

    if name in ALWAYS_ALLOWED_TOOLS:
        return "allow", None

    if name in READ_FILE_TOOLS:
        path = str(
            args.get("Path")
            or args.get("AbsolutePath")
            or args.get("file_path")
            or args.get("path")
            or ""
        ).strip()
        if media_dir and _is_path_within(path, media_dir):
            return "allow", None
        if _is_allowed_guest_skill_doc(path, guest_skills_dir):
            return "allow", None
        if _is_fresh_guest_brain_image(path, guest_brain_dir, turn_start_raw):
            return "allow", None
        hint = _available_tools_hint(scope, media_dir, repo_ids)
        return (
            "deny",
            f"当前为访客只读会话，read_file 仅允许读取本轮媒体目录（{media_dir or '未分配'}）或本轮刚生成的图片，"
            f"不能直接读取宿主其他文件（{path or '未指定路径'}）。"
            f"请不要因为本次拦截就放弃或直接回复「权限不足」，请换其他允许的方式继续完成回答（可用：{hint}），"
            f"或基于已有信息直接诚实回答。",
        )

    if name in SCOPED_HTML_WRITE_TOOLS:
        path = str(
            args.get("Path")
            or args.get("AbsolutePath")
            or args.get("file_path")
            or args.get("path")
            or ""
        ).strip()
        if scope and media_dir and _is_allowed_html_work_path(path, media_dir):
            return "allow", None
        hint = _available_tools_hint(scope, media_dir, repo_ids)
        return (
            "deny",
            f"当前为访客隔离会话，{name} 仅允许在当前轮临时工作目录 {media_dir}/work/ 下编写 .html/.htm 文件供 htmlscope 沙箱渲染，"
            f"禁止写入宿主其他路径（{path or '未指定路径'}）。若确实是在做卡片/海报，请把 HTML 写到 {media_dir}/work/card.html 后调用 htmlscope；"
            f"否则请改用允许的方式（{hint}）或礼貌说明无宿主机写权限。",
        )

    if name == "invoke_subagent":
        type_name = str(args.get("TypeName") or "").strip()
        workspace = str(args.get("Workspace") or "").strip()
        if scope and media_dir and type_name == "image-generator" and workspace in ("", "inherit"):
            allowed, remaining = _check_or_consume_image_quota(
                scope, cooldown_secs, rate_file, consume=False, now=now
            )
            if not allowed:
                cd_desc = _format_duration_cn(cooldown_secs)
                rem_desc = _format_duration_cn(remaining)
                return (
                    "deny",
                    f"原生 AI 绘图限流冷却中：同一群/私聊每 {cd_desc} 仅限生成 1 张图，当前还需等待约 {rem_desc}。"
                    f"请用自然温和的口语告诉对方刚画过图还在冷却中、过几分钟再来找你画，不要重复调用或发起 escalate 审批"
                    f"（如只是排版卡片/海报可改用 htmlscope 渲染）。",
                )
            return "allow", None
        hint = _available_tools_hint(scope, media_dir, repo_ids)
        return (
            "deny",
            f"当前为访客隔离会话，invoke_subagent 仅允许调用 image-generator 生成图片（禁止调用其他子代理或派生工作区）。"
            f"请按需改用 image-generator 或允许的工具（{hint}）。",
        )

    if name == "generate_image":
        if not (scope and media_dir):
            hint = _available_tools_hint(scope, media_dir, repo_ids)
            return (
                "deny",
                f"当前访客会话未启用生图隔离上下文，禁止调用 generate_image（可用：{hint}）。",
            )
        arg_err = _validate_generate_image_args(args, media_dir, guest_brain_dir, turn_start_raw)
        if arg_err:
            return (
                "deny",
                f"当前为访客隔离会话，generate_image 参数被拒绝：{arg_err}。"
                f"仅允许引用本轮媒体目录（{media_dir}）内的参考图，禁止访问宿主机其他路径。",
            )
        allowed, remaining = _check_or_consume_image_quota(
            scope, cooldown_secs, rate_file, consume=True, now=now
        )
        if not allowed:
            cd_desc = _format_duration_cn(cooldown_secs)
            rem_desc = _format_duration_cn(remaining)
            return (
                "deny",
                f"原生 AI 绘图限流冷却中：同一群/私聊每 {cd_desc} 仅限生成 1 张图，当前还需等待约 {rem_desc}。"
                f"请直接把冷却提示回报给父代理并自然告知群友过几分钟再试，切勿重复重试。",
            )
        return "allow", None

    if name == "send_message":
        recipient = str(args.get("Recipient") or args.get("recipient") or "").strip()
        if scope and media_dir and RECIPIENT_ID_RE.match(recipient):
            return "allow", None
        hint = _available_tools_hint(scope, media_dir, repo_ids)
        return (
            "deny",
            f"当前为访客隔离会话，send_message 仅允许在有效生图子代理会话内向合法父会话 ID 回传结果（可用：{hint}）。",
        )

    if name == "run_command":
        cmd = str(args.get("CommandLine") or args.get("command") or "").strip()
        if _is_allowed_command(cmd, scope, media_dir, repo_ids):
            return "allow", None
        hint = _available_tools_hint(scope, media_dir, repo_ids)
        if _looks_mutating_command(cmd):
            return (
                "deny",
                "当前为访客只读会话，禁止执行任何修改、写入或越权命令。"
                "如果用户确实是在要求你执行写操作/改文件/改系统，请用自然温和的口吻直接告诉对方当前会话没有写权限、没法代为操作；"
                f"如果只是你想借此辅助查询，请改用允许的只读工具（{hint}）继续完成回答。",
            )
        return (
            "deny",
            f"当前为访客只读会话，不允许执行任意 shell 命令（如 curl/python/cat/ls 等），"
            f"仅允许使用本轮白名单只读命令。请不要直接放弃或回复「权限不足」，"
            f"请换其他思路继续完成回答（例如改用 {hint}，或结合已经检索到的信息直接诚实回答）；"
            f"只有当用户本身确实在要求执行写操作或需要本机权限的操作时，才用自然口吻向对方说明当前没有对应权限。",
        )

    if name in WRITE_TOOLS:
        hint = _available_tools_hint(scope, media_dir, repo_ids)
        return (
            "deny",
            f"当前为访客只读会话，禁止使用写入或控制类工具（{name}）。"
            f"如果用户确实在要求你写文件、改配置或执行写操作，请用自然温和的口吻直接向对方说明当前会话没有写权限、没法代为操作；"
            f"否则请改用允许的只读方式（{hint}）继续回答。",
        )

    hint = _available_tools_hint(scope, media_dir, repo_ids)
    return (
        "deny",
        f"当前为访客只读会话，工具 {name or 'unknown'} 不在允许范围内。"
        f"请不要直接回复「权限不足」放弃回答，请换用允许的只读工具（{hint}）或已有信息继续完成回答；"
        f"除非用户确实要求执行写操作或越权操作，再由你用自然口吻礼貌说明。",
    )


def main() -> int:
    try:
        raw = sys.stdin.read()
        payload = json.loads(raw) if raw.strip() else {}
    except Exception:
        payload = {}

    decision, reason = evaluate_tool_call(payload)
    out: Dict[str, Any] = {"decision": decision}
    if reason:
        out["reason"] = reason
    sys.stdout.write(json.dumps(out, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
