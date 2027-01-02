#!/usr/bin/env python3
"""QQ / OneBot IM CLI for madoka with SQLite WAL + FTS5 incremental cache."""

from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import ipaddress
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
try:
    import pwd
except ImportError:
    pwd = None  # type: ignore[assignment]
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

_QQ_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _QQ_SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _QQ_SCRIPT_DIR)
import qq_reactions  # noqa: E402


def _detect_real_home() -> str:
    env_home = os.environ.get("MADOKA_REAL_HOME", "").strip()
    if env_home:
        return os.path.expanduser(env_home)
    if pwd is not None and hasattr(os, "getuid"):
        try:
            return pwd.getpwuid(os.getuid()).pw_dir
        except KeyError:
            pass
    return os.path.expanduser("~")


_REAL_HOME = _detect_real_home()
_PROJECT_ROOT = str(Path(__file__).resolve().parents[3])
_MADOKA_HOME = os.environ.get("MADOKA_HOME", os.path.join(_REAL_HOME, ".madoka"))
_STATE_DIR = os.environ.get("MADOKA_STATE_DIR", os.path.join(_REAL_HOME, ".local", "state", "madoka"))

KOVI_CONF = os.environ.get("KOVI_CONF_PATH", os.path.join(_PROJECT_ROOT, "kovi.conf.toml"))
DEFAULT_CACHE_DB = os.path.join(_STATE_DIR, "qq_cache.db")
DEFAULT_STICKERS_DIR = os.environ.get(
    "MADOKA_STICKERS_DIR", os.path.join(_MADOKA_HOME, "stickers")
)
ANIM_FRAMES_BIN = os.environ.get(
    "MADOKA_ANIM_FRAMES_BIN", os.path.join(_PROJECT_ROOT, "bin", "madoka-anim-frames")
)
VIDEO_FRAMES_BIN = os.environ.get(
    "MADOKA_VIDEO_FRAMES_BIN", os.path.join(_PROJECT_ROOT, "bin", "madoka-video-frames")
)
MEDIA_FRAMES_PY = os.path.join(_PROJECT_ROOT, "scripts", "core", "extract_media_frames.py")
DEFAULT_MAX_GROUP_FILE_BYTES = 20 * 1024 * 1024  # 20 MiB
DEFAULT_MAX_AVATAR_BYTES = 10 * 1024 * 1024  # 10 MiB
VALID_AVATAR_SIZES = (40, 100, 140, 640)
MAX_GROUP_FOLDERS_SCAN = 40
MAX_FORWARD_MEDIA_NODES = 80
DEFAULT_MAX_VIDEO_BYTES = 50 * 1024 * 1024
DEFAULT_MAX_VIDEO_AUDIO_SECS = 600
DEFAULT_MAX_VIDEO_AUDIO_BYTES = 20 * 1024 * 1024
# Synthetic message_id threshold for cached gray-tip/notice records (far below 32-bit OneBot IDs).
GRAY_TIP_ID_THRESHOLD = -10_000_000_000


def is_synthetic_gray_tip_id(message_id: int) -> bool:
    return int(message_id) <= GRAY_TIP_ID_THRESHOLD
TOKEN_PATTERN = re.compile(
    r"\[at:(\d+|all)\]|\[CQ:at,qq=(\d+|all)\]|\[sticker:([a-zA-Z0-9_-]{1,48})\]"
)
AT_PATTERN = re.compile(r"\[at:(\d+|all)\]|\[CQ:at,qq=(\d+|all)\]")

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 200
DEFAULT_MAX_PAGES = 10
DEFAULT_DELAY_SECS = 0.6
DEFAULT_REFRESH_TTL_SECS = 15

_LAST_HISTORY_API_MONO = 0.0


class OneBotApiError(RuntimeError):
    """Raised when OneBot HTTP or API returns a failure."""


def get_cache_db_path() -> str:
    return os.path.expanduser(os.environ.get("QQCLI_CACHE_DB", DEFAULT_CACHE_DB))


def load_onebot_conf() -> Tuple[str, str]:
    section = ""
    vals = {"server.host": "127.0.0.1", "server.port": "3011", "server.access_token": ""}
    if os.path.exists(KOVI_CONF):
        with open(KOVI_CONF, "r", encoding="utf-8") as f:
            for raw in f:
                line = raw.split("#", 1)[0].strip()
                if not line:
                    continue
                m = re.match(r"^\[([^\]]+)\]$", line)
                if m:
                    section = m.group(1).strip()
                    continue
                if "=" in line:
                    k, v = line.split("=", 1)
                    key = f"{section}.{k.strip()}"
                    if key in vals:
                        vals[key] = v.strip().strip('"').strip("'")
    host = vals["server.host"]
    http_port = int(os.environ.get("ONEBOT_HTTP_PORT", str(int(vals["server.port"]) - 1)))
    base_url = os.environ.get("ONEBOT_HTTP_URL", f"http://{host}:{http_port}").rstrip("/")
    return base_url, vals["server.access_token"]


def _http_post_json(endpoint: str, payload: dict, timeout: float = 15.0) -> dict:
    base_url, token = load_onebot_conf()
    if not endpoint.startswith("/"):
        endpoint = "/" + endpoint
    url = base_url + endpoint
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    last_err: Optional[Exception] = None
    for attempt in range(2):
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            },
        )
        try:
            with opener.open(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            if e.code >= 500 and attempt == 0:
                last_err = OneBotApiError(f"HTTP {e.code} on {endpoint}: {err_body}")
                time.sleep(1.5)
                continue
            raise OneBotApiError(f"HTTP {e.code} on {endpoint}: {err_body}") from e
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last_err = OneBotApiError(f"Request failed on {endpoint}: {e}")
            if attempt == 0:
                time.sleep(1.5)
                continue
            raise last_err from e
    raise last_err or OneBotApiError(f"Request failed on {endpoint}")


def call_onebot(endpoint: str, payload: dict) -> dict:
    """Backward-compatible OneBot HTTP POST helper."""
    try:
        return _http_post_json(endpoint, payload, timeout=15.0)
    except OneBotApiError as e:
        sys.stderr.write(f"{e}\n")
        sys.exit(1)


def api_post(endpoint: str, payload: dict) -> dict:
    """Internal OneBot call that routes through call_onebot and validates retcode."""
    res = call_onebot(endpoint, payload)
    if not isinstance(res, dict):
        raise OneBotApiError(f"Invalid response on {endpoint}: {res!r}")
    status = res.get("status")
    retcode = res.get("retcode", 0)
    if status == "failed" or (isinstance(retcode, int) and retcode != 0):
        msg = res.get("wording") or res.get("message") or f"retcode={retcode}"
        raise OneBotApiError(f"OneBot API error on {endpoint}: {msg}")
    return res


def _api_post_soft(endpoint: str, payload: dict, timeout: float = 15.0) -> dict:
    """OneBot POST helper that raises OneBotApiError instead of calling sys.exit(1)."""
    res = _http_post_json(endpoint, payload, timeout=timeout)
    if not isinstance(res, dict):
        raise OneBotApiError(f"Invalid response on {endpoint}: {res!r}")
    status = res.get("status")
    retcode = res.get("retcode", 0)
    if status == "failed" or (isinstance(retcode, int) and retcode != 0):
        msg = res.get("wording") or res.get("message") or f"retcode={retcode}"
        raise OneBotApiError(f"OneBot API error on {endpoint}: {msg}")
    return res


def throttle_history(delay_secs: float) -> None:
    global _LAST_HISTORY_API_MONO
    if delay_secs <= 0:
        _LAST_HISTORY_API_MONO = time.monotonic()
        return
    now_mono = time.monotonic()
    elapsed = now_mono - _LAST_HISTORY_API_MONO
    if _LAST_HISTORY_API_MONO > 0 and elapsed < delay_secs:
        time.sleep(delay_secs - elapsed)
    _LAST_HISTORY_API_MONO = time.monotonic()


def _resolve_sticker_segment(sticker_id: str) -> Optional[Dict[str, Any]]:
    sid = sticker_id.strip().lower()
    if not sid or not re.match(r"^[a-z0-9_-]{1,48}$", sid):
        return None
    stickers_dir = Path(os.environ.get("MADOKA_STICKERS_DIR", DEFAULT_STICKERS_DIR))
    manifest_path = stickers_dir / "manifest.json"
    if not manifest_path.is_file():
        return None
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
        for entry in data.get("stickers") or []:
            if str(entry.get("id", "")).strip().lower() != sid:
                continue
            fname = str(entry.get("file", "")).strip()
            if not fname or "/" in fname or "\\" in fname or ".." in fname:
                return None
            base_dir = stickers_dir.resolve()
            fpath = (stickers_dir / fname).resolve()
            if base_dir not in fpath.parents or not fpath.is_file():
                return None
            raw = fpath.read_bytes()
            if not raw or len(raw) > 5 * 1024 * 1024:
                return None
            b64 = base64.b64encode(raw).decode("ascii")
            return {
                "type": "image",
                "data": {
                    "file": f"base64://{b64}",
                    "sub_type": 1,
                    "summary": "[动画表情]",
                },
            }
    except Exception:
        return None
    return None


def build_segments(text: str, allow_at: bool) -> List[Dict[str, Any]]:
    has_sticker = "[sticker:" in text
    if not allow_at and not has_sticker:
        cleaned = re.sub(r"\s{2,}", " ", AT_PATTERN.sub("", text)).strip()
        return [{"type": "text", "data": {"text": cleaned}}]

    segments: List[Dict[str, Any]] = []
    pos = 0
    for m in TOKEN_PATTERN.finditer(text):
        start, end = m.span()
        if start > pos:
            piece = text[pos:start]
            if not (has_sticker and piece.strip() == ""):
                segments.append({"type": "text", "data": {"text": piece}})
        qq = m.group(1) or m.group(2)
        sticker_id = m.group(3)
        if qq is not None:
            if allow_at:
                segments.append({"type": "at", "data": {"qq": qq}})
                if end < len(text) and text[end] not in (
                    " ", "\n", "\t", "，", "。", "！", "？", ",", ".", "!", "?", "：", ":"
                ):
                    segments.append({"type": "text", "data": {"text": " "}})
        elif sticker_id is not None:
            seg = _resolve_sticker_segment(sticker_id)
            if seg is not None:
                segments.append(seg)
        pos = end
    if pos < len(text):
        piece = text[pos:]
        if not (has_sticker and piece.strip() == ""):
            segments.append({"type": "text", "data": {"text": piece}})
    if not segments:
        segments.append({"type": "text", "data": {"text": ""}})
    return segments


# ---------------------------------------------------------------------------
# SQLite WAL + FTS5 trigram cache
# ---------------------------------------------------------------------------


def open_cache_db(db_path: Optional[str] = None) -> sqlite3.Connection:
    path = db_path or get_cache_db_path()
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS messages (
            chat_type TEXT NOT NULL,
            chat_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            message_seq INTEGER NOT NULL DEFAULT 0,
            msg_time INTEGER NOT NULL,
            order_hint INTEGER NOT NULL DEFAULT 0,
            sender_id INTEGER NOT NULL DEFAULT 0,
            sender_name TEXT NOT NULL DEFAULT '',
            text_content TEXT NOT NULL DEFAULT '',
            has_media INTEGER NOT NULL DEFAULT 0,
            raw_json TEXT NOT NULL,
            cached_at INTEGER NOT NULL,
            PRIMARY KEY (chat_type, chat_id, message_id)
        );
        CREATE INDEX IF NOT EXISTS idx_messages_order
            ON messages (chat_type, chat_id, msg_time, order_hint, message_id);
        CREATE INDEX IF NOT EXISTS idx_messages_sender
            ON messages (chat_type, chat_id, sender_id, msg_time);
        CREATE INDEX IF NOT EXISTS idx_messages_id
            ON messages (message_id);

        CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
            chat_type UNINDEXED,
            chat_id UNINDEXED,
            message_id UNINDEXED,
            sender_name,
            text_content,
            tokenize='trigram'
        );

        CREATE TABLE IF NOT EXISTS sync_state (
            chat_type TEXT NOT NULL,
            chat_id INTEGER NOT NULL,
            newest_msg_id INTEGER,
            newest_time INTEGER,
            oldest_msg_id INTEGER,
            oldest_time INTEGER,
            reached_oldest INTEGER NOT NULL DEFAULT 0,
            last_sync_at INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (chat_type, chat_id)
        );

        CREATE TABLE IF NOT EXISTS forward_cache (
            forward_key TEXT PRIMARY KEY,
            raw_json TEXT NOT NULL,
            cached_at INTEGER NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def extract_sender_info(msg: Dict[str, Any]) -> Tuple[int, str]:
    sender = msg.get("sender")
    if not isinstance(sender, dict):
        sender = {}
    uid = msg.get("user_id") or sender.get("user_id") or 0
    try:
        uid_int = int(uid)
    except (TypeError, ValueError):
        uid_int = 0
    card = str(sender.get("card") or "").strip()
    nick = str(sender.get("nickname") or "").strip()
    name = card or nick or (str(uid_int) if uid_int else "unknown")
    return uid_int, name


def _summarize_json_card(raw_data: Any) -> str:
    obj: Optional[dict] = None
    if isinstance(raw_data, dict):
        obj = raw_data
    elif isinstance(raw_data, str):
        try:
            parsed = json.loads(raw_data)
            if isinstance(parsed, dict):
                obj = parsed
        except Exception:
            obj = None
    if not obj:
        return "[卡片消息]"
    prompt = str(obj.get("prompt") or "").strip()
    meta = obj.get("meta")
    title = ""
    desc = ""
    if isinstance(meta, dict):
        for v in meta.values():
            if isinstance(v, dict):
                title = str(v.get("title") or "").strip()
                desc = str(v.get("desc") or "").strip()
                if title or desc:
                    break
    summary = " / ".join([p for p in (prompt, title, desc) if p])
    if summary:
        return f"[卡片: {summary[:120]}]"
    return "[卡片消息]"


def _extract_xml_attr(xml: str, attr: str) -> str:
    m = re.search(rf'\b{re.escape(attr)}=(?:"([^"]*)"|\'([^\']*)\')', xml)
    if not m:
        return ""
    import html
    return html.unescape(m.group(1) if m.group(1) is not None else (m.group(2) or "")).strip()


def _summarize_xml_card(xml: str) -> str:
    if not xml:
        return "[XML卡片]"
    import html
    is_multi = "viewMultiMsg" in xml or 'serviceID="35"' in xml or "serviceID='35'" in xml
    if is_multi:
        titles = [
            html.unescape(m.group(1)).strip()
            for m in re.finditer(r"<title\b[^>]*>(.*?)</title>", xml, flags=re.DOTALL)
        ]
        titles = [t for t in titles if t]
        sm = re.search(r"<summary\b[^>]*>(.*?)</summary>", xml, flags=re.DOTALL)
        summary = html.unescape(sm.group(1)).strip() if sm else ""
        tsum = _extract_xml_attr(xml, "tSum")
        note = summary or (f"共{tsum}条" if tsum else "预览")
        if titles:
            return f"[嵌套合并转发({note}): {' | '.join(titles)}]"
        return f"[嵌套合并转发({note})]"
    brief = _extract_xml_attr(xml, "brief")
    if brief:
        return f"[XML卡片: {brief[:80]}]"
    return "[XML卡片]"


def _segment_has_media(seg_type: str) -> bool:
    return seg_type in ("image", "record", "video", "file")


def render_segments(
    segments: Any,
    raw_fallback: str = "",
    conn: Optional[sqlite3.Connection] = None,
    expand_reply: bool = False,
    expand_forward: bool = False,
    fetch_missing: bool = False,
    _depth: int = 0,
) -> Tuple[str, bool]:
    if isinstance(segments, str):
        return segments.strip(), False
    if not isinstance(segments, list) or not segments:
        return (raw_fallback or "").strip(), False

    # Deduplicate consecutive markdown + text segments with identical content (common in QQ bot cards).
    deduped: List[Dict[str, Any]] = []
    for idx, seg in enumerate(segments):
        if not isinstance(seg, dict):
            continue
        stype = str(seg.get("type") or "")
        sdata = seg.get("data") if isinstance(seg.get("data"), dict) else {}
        if stype == "markdown" and idx + 1 < len(segments):
            nxt = segments[idx + 1]
            if isinstance(nxt, dict) and nxt.get("type") == "text":
                md_text = str(sdata.get("content") or "").strip()
                nxt_text = str((nxt.get("data") or {}).get("text") or "").strip()
                if md_text and md_text == nxt_text:
                    continue
        deduped.append(seg)

    parts: List[str] = []
    has_media = False
    for seg in deduped:
        stype = str(seg.get("type") or "")
        sdata = seg.get("data") if isinstance(seg.get("data"), dict) else {}
        if _segment_has_media(stype):
            has_media = True

        if stype == "text":
            txt = str(sdata.get("text") or "")
            if txt:
                parts.append(txt)
        elif stype == "markdown":
            txt = str(sdata.get("content") or "")
            if txt:
                parts.append(txt)
        elif stype == "at":
            qq = str(sdata.get("qq") or "")
            name = str(sdata.get("name") or "").strip()
            if qq == "all":
                parts.append("@全体成员")
            elif name:
                parts.append(f"@{name}({qq})")
            else:
                parts.append(f"@{qq}")
        elif stype == "reply":
            rid = sdata.get("id")
            if expand_reply and rid is not None:
                q_text = resolve_reply_summary(rid, conn=conn, fetch_missing=fetch_missing)
                parts.append(f"[回复 {q_text}] ")
            else:
                parts.append(f"[回复#{rid}] ")
        elif stype == "image":
            summary = str(sdata.get("summary") or "").strip()
            if summary and summary != "[图片]":
                parts.append(f"[图片:{summary}]")
            else:
                parts.append("[图片]")
        elif stype == "face":
            ftext = str(
                sdata.get("text")
                or sdata.get("summary")
                or ((sdata.get("raw") or {}).get("faceText") if isinstance(sdata.get("raw"), dict) else "")
                or ""
            ).strip().lstrip("/").strip()
            label = "大表情" if "resultId" in sdata else "表情"
            fid = sdata.get("id")
            if ftext:
                parts.append(f"[{label}:{ftext}]")
            elif fid is not None:
                parts.append(f"[{label}:{fid}]")
            else:
                parts.append(f"[{label}]")
        elif stype == "mface":
            summary = str(sdata.get("summary") or sdata.get("text") or "").strip()
            parts.append(f"[表情:{summary}]" if summary else "[大表情]")
        elif stype == "record":
            parts.append("[语音]")
        elif stype == "video":
            parts.append("[视频]")
        elif stype == "file":
            fname = str(sdata.get("file") or sdata.get("name") or "").strip()
            parts.append(f"[文件:{fname}]" if fname else "[文件]")
        elif stype == "forward":
            fid = str(sdata.get("id") or sdata.get("res_id") or sdata.get("forward_id") or "")
            if expand_forward and fid and _depth < 3:
                nodes = fetch_forward_nodes(fid, conn=conn, use_cache=True)
                if nodes:
                    snippets = []
                    for n in nodes[:5]:
                        _, n_name = extract_sender_info(n)
                        n_txt, _ = render_segments(
                            n.get("message") or n.get("content"),
                            str(n.get("raw_message") or ""),
                            conn=conn,
                            expand_reply=False,
                            expand_forward=(_depth + 1 < 3),
                            _depth=_depth + 1,
                        )
                        snippets.append(f"{n_name}: {n_txt[:80]}")
                    more = f" 等{len(nodes)}条" if len(nodes) > 5 else ""
                    parts.append(f"[合并转发({len(nodes)}条): {' | '.join(snippets)}{more}]")
                else:
                    parts.append(f"[合并转发#{fid}]")
            else:
                parts.append(f"[合并转发#{fid}]" if fid else "[合并转发]")
        elif stype == "json":
            parts.append(_summarize_json_card(sdata.get("data")))
        elif stype == "xml":
            parts.append(_summarize_xml_card(str(sdata.get("data") or "")))
        elif stype == "poke":
            parts.append("[戳一戳]")
        else:
            parts.append(f"[{stype}]" if stype else "")

    rendered = "".join(parts).strip()
    if not rendered and raw_fallback:
        rendered = raw_fallback.strip()
    return rendered, has_media


def resolve_reply_summary(
    reply_id: Any,
    conn: Optional[sqlite3.Connection] = None,
    fetch_missing: bool = False,
) -> str:
    try:
        mid = int(str(reply_id).strip())
    except (TypeError, ValueError):
        return f"#{reply_id}"

    if conn is not None:
        row = conn.execute(
            "SELECT sender_name, text_content FROM messages WHERE message_id = ? LIMIT 1",
            (mid,),
        ).fetchone()
        if row:
            snippet = str(row["text_content"] or "").replace("\n", " ")[:60]
            return f"{row['sender_name']}: {snippet}"

    if fetch_missing:
        try:
            res = api_post("/get_msg", {"message_id": mid})
            data = res.get("data")
            if isinstance(data, dict):
                _, name = extract_sender_info(data)
                txt, _ = render_segments(data.get("message"), str(data.get("raw_message") or ""))
                return f"{name}: {txt.replace(chr(10), ' ')[:60]}"
        except OneBotApiError:
            pass
    return f"#{mid}"


def _extract_forward_refs(segments: Any) -> List[Tuple[str, Any]]:
    """Extract forward references (inline node lists or res_ids) from message segments."""
    refs: List[Tuple[str, Any]] = []
    if not isinstance(segments, list):
        return refs
    for seg in segments:
        if not isinstance(seg, dict):
            continue
        stype = str(seg.get("type") or "")
        sdata = seg.get("data") if isinstance(seg.get("data"), dict) else {}
        if stype == "forward":
            if isinstance(sdata.get("content"), list) and sdata["content"]:
                refs.append(("nodes", sdata["content"]))
            else:
                fid = str(sdata.get("id") or sdata.get("res_id") or sdata.get("forward_id") or "").strip()
                if fid:
                    refs.append(("id", fid))
        elif stype == "xml":
            xml_text = str(sdata.get("data") or "")
            if "viewMultiMsg" in xml_text or 'serviceID="35"' in xml_text or "serviceID='35'" in xml_text:
                for cand in (_extract_xml_attr(xml_text, "m_resid"), _extract_xml_attr(xml_text, "m_fileName")):
                    if cand:
                        refs.append(("id", cand))
        elif stype == "json":
            raw_card = sdata.get("data")
            card: Optional[Dict[str, Any]] = None
            if isinstance(raw_card, dict):
                card = raw_card
            elif isinstance(raw_card, str) and "multimsg" in raw_card.lower():
                try:
                    parsed = json.loads(raw_card)
                    if isinstance(parsed, dict):
                        card = parsed
                except Exception:
                    card = None
            if card and str(card.get("app") or "") == "com.tencent.multimsg":
                resid = str(((card.get("meta") or {}).get("detail") or {}).get("resid") or "").strip()
                if resid:
                    refs.append(("id", resid))
    return refs


def _resolve_forward_refs_from_msg_id(
    msg_id: int,
    conn: Optional[sqlite3.Connection] = None,
) -> List[Tuple[str, Any]]:
    """Resolve forward res_ids / inline nodes for a numeric message_id via cache or /get_msg."""
    if conn is not None:
        row = conn.execute(
            "SELECT raw_json FROM messages WHERE message_id = ? LIMIT 1",
            (msg_id,),
        ).fetchone()
        if row:
            try:
                data = json.loads(row["raw_json"])
                if isinstance(data, dict):
                    refs = _extract_forward_refs(data.get("message"))
                    if refs:
                        return refs
            except Exception:
                pass
    try:
        res = api_post("/get_msg", {"message_id": msg_id})
        data = res.get("data")
        if isinstance(data, dict):
            return _extract_forward_refs(data.get("message"))
    except OneBotApiError:
        pass
    return []


def _cache_forward_nodes(conn: Optional[sqlite3.Connection], key: str, nodes: List[Dict[str, Any]]) -> None:
    if conn is None or not nodes:
        return
    conn.execute(
        """
        INSERT INTO forward_cache (forward_key, raw_json, cached_at)
        VALUES (?, ?, ?)
        ON CONFLICT(forward_key) DO UPDATE SET
            raw_json = excluded.raw_json,
            cached_at = excluded.cached_at
        """,
        (key, json.dumps(nodes, ensure_ascii=False), int(time.time())),
    )
    conn.commit()


def fetch_forward_nodes(
    forward_id_or_msg_id: str,
    conn: Optional[sqlite3.Connection] = None,
    use_cache: bool = True,
) -> List[Dict[str, Any]]:
    key = str(forward_id_or_msg_id).strip()
    if not key:
        return []
    if conn is not None and use_cache:
        row = conn.execute(
            "SELECT raw_json FROM forward_cache WHERE forward_key = ?",
            (key,),
        ).fetchone()
        if row:
            try:
                data = json.loads(row["raw_json"])
                if isinstance(data, list):
                    return data
            except Exception:
                pass

    # OneBot backends like SnowLuma only accept the forward segment's string res_id
    # on /get_forward_msg and return empty payload for a numeric outer message_id.
    if re.fullmatch(r"-?\d+", key):
        refs = _resolve_forward_refs_from_msg_id(int(key), conn=conn)
        for kind, val in refs:
            if kind == "nodes" and isinstance(val, list) and val:
                _cache_forward_nodes(conn, key, val)
                return val
            if kind == "id" and isinstance(val, str) and val and val != key:
                nodes = fetch_forward_nodes(val, conn=conn, use_cache=use_cache)
                if nodes:
                    _cache_forward_nodes(conn, key, nodes)
                    return nodes

    payload = {"message_id": key} if re.fullmatch(r"-?\d+", key) else {"id": key}
    try:
        res = api_post("/get_forward_msg", payload)
    except OneBotApiError:
        return []
    nodes = (res.get("data") or {}).get("messages")
    if not isinstance(nodes, list):
        nodes = []
    _cache_forward_nodes(conn, key, nodes)
    return nodes


def _compute_order_hints(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    msgs: Sequence[Dict[str, Any]],
    direction: str,
) -> List[int]:
    if chat_type == "group":
        return [int(m.get("message_seq") or 0) for m in msgs]

    hints = [0] * len(msgs)
    by_sec: Dict[int, List[int]] = {}
    for idx, m in enumerate(msgs):
        t = int(m.get("time") or 0)
        by_sec.setdefault(t, []).append(idx)

    for sec, indices in by_sec.items():
        rows = conn.execute(
            "SELECT message_id, order_hint FROM messages WHERE chat_type=? AND chat_id=? AND msg_time=?",
            (chat_type, chat_id, sec),
        ).fetchall()
        existing = {int(r["message_id"]): int(r["order_hint"]) for r in rows}

        anchor_pos: Optional[int] = None
        anchor_hint: Optional[int] = None
        for pos, idx in enumerate(indices):
            mid = int(msgs[idx]["message_id"])
            if mid in existing:
                anchor_pos = pos
                anchor_hint = existing[mid]
                break

        if anchor_pos is not None and anchor_hint is not None:
            for pos, idx in enumerate(indices):
                mid = int(msgs[idx]["message_id"])
                hints[idx] = existing[mid] if mid in existing else anchor_hint + (pos - anchor_pos)
        elif existing:
            if direction == "older":
                base = min(existing.values()) - len(indices)
            else:
                base = max(existing.values()) + 1
            for pos, idx in enumerate(indices):
                hints[idx] = base + pos
        else:
            for pos, idx in enumerate(indices):
                hints[idx] = (pos + 1) * 100
    return hints


def upsert_messages(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    msgs: Sequence[Dict[str, Any]],
    direction: str = "newer",
) -> int:
    if not msgs:
        return 0
    now = int(time.time())
    hints = _compute_order_hints(conn, chat_type, chat_id, msgs, direction)
    inserted_new = 0

    for msg, order_hint in zip(msgs, hints):
        mid = int(msg.get("message_id") or 0)
        if mid == 0:
            continue
        mseq = int(msg.get("message_seq") or 0)
        mtime = int(msg.get("time") or 0)
        sender_id, sender_name = extract_sender_info(msg)
        text_content, has_media = render_segments(
            msg.get("message"),
            str(msg.get("raw_message") or ""),
        )
        raw_json = json.dumps(msg, ensure_ascii=False)

        existing = conn.execute(
            "SELECT rowid, sender_name, text_content FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
            (chat_type, chat_id, mid),
        ).fetchone()

        if existing is None:
            cur = conn.execute(
                """
                INSERT INTO messages (
                    chat_type, chat_id, message_id, message_seq, msg_time,
                    order_hint, sender_id, sender_name, text_content,
                    has_media, raw_json, cached_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    chat_type,
                    chat_id,
                    mid,
                    mseq,
                    mtime,
                    order_hint,
                    sender_id,
                    sender_name,
                    text_content,
                    1 if has_media else 0,
                    raw_json,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO messages_fts (rowid, chat_type, chat_id, message_id, sender_name, text_content)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (cur.lastrowid, chat_type, chat_id, mid, sender_name, text_content),
            )
            inserted_new += 1
        else:
            rowid = int(existing["rowid"])
            conn.execute(
                """
                UPDATE messages
                SET message_seq=?, msg_time=?, order_hint=?, sender_id=?,
                    sender_name=?, text_content=?, has_media=?, raw_json=?, cached_at=?
                WHERE rowid=?
                """,
                (
                    mseq,
                    mtime,
                    order_hint,
                    sender_id,
                    sender_name,
                    text_content,
                    1 if has_media else 0,
                    raw_json,
                    now,
                    rowid,
                ),
            )
            if existing["sender_name"] != sender_name or existing["text_content"] != text_content:
                conn.execute("DELETE FROM messages_fts WHERE rowid=?", (rowid,))
                conn.execute(
                    """
                    INSERT INTO messages_fts (rowid, chat_type, chat_id, message_id, sender_name, text_content)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (rowid, chat_type, chat_id, mid, sender_name, text_content),
                )

    conn.commit()
    return inserted_new


def get_sync_state(conn: sqlite3.Connection, chat_type: str, chat_id: int) -> Optional[Dict[str, Any]]:
    row = conn.execute(
        "SELECT * FROM sync_state WHERE chat_type=? AND chat_id=?",
        (chat_type, chat_id),
    ).fetchone()
    return dict(row) if row else None


def save_sync_state(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    newest_msg_id: Optional[int],
    newest_time: Optional[int],
    oldest_msg_id: Optional[int],
    oldest_time: Optional[int],
    reached_oldest: int,
    last_sync_at: int,
) -> None:
    conn.execute(
        """
        INSERT INTO sync_state (
            chat_type, chat_id, newest_msg_id, newest_time,
            oldest_msg_id, oldest_time, reached_oldest, last_sync_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(chat_type, chat_id) DO UPDATE SET
            newest_msg_id = excluded.newest_msg_id,
            newest_time = excluded.newest_time,
            oldest_msg_id = excluded.oldest_msg_id,
            oldest_time = excluded.oldest_time,
            reached_oldest = excluded.reached_oldest,
            last_sync_at = excluded.last_sync_at
        """,
        (
            chat_type,
            chat_id,
            newest_msg_id,
            newest_time,
            oldest_msg_id,
            oldest_time,
            reached_oldest,
            last_sync_at,
        ),
    )
    conn.commit()


def _get_existing_msg_ids(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    msg_ids: Sequence[int],
) -> set:
    if not msg_ids:
        return set()
    placeholders = ",".join("?" for _ in msg_ids)
    rows = conn.execute(
        f"SELECT message_id FROM messages WHERE chat_type=? AND chat_id=? AND message_id IN ({placeholders})",
        [chat_type, chat_id, *msg_ids],
    ).fetchall()
    return {int(r["message_id"]) for r in rows}


def _fetch_history_page(
    chat_type: str,
    chat_id: int,
    message_id: int,
    count: int,
    reverse_order: bool,
    delay_secs: float,
) -> List[Dict[str, Any]]:
    throttle_history(delay_secs)
    clamped = min(max(1, count), MAX_PAGE_SIZE)
    if chat_type == "group":
        endpoint = "/get_group_msg_history"
        payload: Dict[str, Any] = {"group_id": chat_id, "count": clamped, "reverse_order": reverse_order}
    else:
        endpoint = "/get_friend_msg_history"
        payload = {"user_id": chat_id, "count": clamped, "reverse_order": reverse_order}
    if message_id != 0:
        payload["message_id"] = message_id

    res = api_post(endpoint, payload)
    msgs = (res.get("data") or {}).get("messages")
    if not isinstance(msgs, list):
        return []
    return [m for m in msgs if isinstance(m, dict) and m.get("message_id") is not None]


def _db_extrema(conn: sqlite3.Connection, chat_type: str, chat_id: int) -> Tuple[Optional[sqlite3.Row], Optional[sqlite3.Row]]:
    newest = conn.execute(
        "SELECT message_id, msg_time FROM messages WHERE chat_type=? AND chat_id=? AND message_id > ? ORDER BY msg_time DESC, order_hint DESC, message_id DESC LIMIT 1",
        (chat_type, chat_id, GRAY_TIP_ID_THRESHOLD),
    ).fetchone()
    oldest = conn.execute(
        "SELECT message_id, msg_time FROM messages WHERE chat_type=? AND chat_id=? AND message_id > ? ORDER BY msg_time ASC, order_hint ASC, message_id ASC LIMIT 1",
        (chat_type, chat_id, GRAY_TIP_ID_THRESHOLD),
    ).fetchone()
    return oldest, newest


def _count_cached_matching(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    since_ts: Optional[int],
    until_ts: Optional[int],
    before_id: Optional[int],
    after_id: Optional[int],
    min_continuous_time: Optional[int],
) -> Tuple[int, Optional[int], Optional[int]]:
    clauses = ["chat_type=?", "chat_id=?"]
    params: List[Any] = [chat_type, chat_id]

    if min_continuous_time is not None:
        clauses.append("msg_time >= ?")
        params.append(min_continuous_time)
    if since_ts is not None:
        clauses.append("msg_time >= ?")
        params.append(since_ts)
    if until_ts is not None:
        clauses.append("msg_time <= ?")
        params.append(until_ts)

    if before_id is not None:
        anc = conn.execute(
            "SELECT msg_time, order_hint, message_id FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
            (chat_type, chat_id, before_id),
        ).fetchone()
        if anc is None:
            return 0, None, None
        clauses.append("(msg_time < ? OR (msg_time = ? AND (order_hint < ? OR (order_hint = ? AND message_id < ?))))")
        params.extend([anc["msg_time"], anc["msg_time"], anc["order_hint"], anc["order_hint"], anc["message_id"]])

    if after_id is not None:
        anc = conn.execute(
            "SELECT msg_time, order_hint, message_id FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
            (chat_type, chat_id, after_id),
        ).fetchone()
        if anc is not None:
            clauses.append("(msg_time > ? OR (msg_time = ? AND (order_hint > ? OR (order_hint = ? AND message_id > ?))))")
            params.extend([anc["msg_time"], anc["msg_time"], anc["order_hint"], anc["order_hint"], anc["message_id"]])

    where_sql = " AND ".join(clauses)
    row = conn.execute(
        f"SELECT COUNT(*) AS cnt, MIN(msg_time) AS min_t, MAX(msg_time) AS max_t FROM messages WHERE {where_sql}",
        params,
    ).fetchone()
    return int(row["cnt"]), row["min_t"], row["max_t"]


def sync_chat_history(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    need_count: Optional[int] = 50,
    since_ts: Optional[int] = None,
    until_ts: Optional[int] = None,
    before_id: Optional[int] = None,
    after_id: Optional[int] = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    delay_secs: float = DEFAULT_DELAY_SECS,
    cache_only: bool = False,
    force_refresh: bool = False,
    refresh_ttl: int = DEFAULT_REFRESH_TTL_SECS,
) -> Dict[str, Any]:
    now = int(time.time())
    state = get_sync_state(conn, chat_type, chat_id)
    api_calls = 0
    fetched_messages = 0
    capped_by_max_pages = False
    remaining_pages = max_pages if max_pages > 0 else 10**9

    # Phase 1: sync newer tail
    need_newer = (
        not cache_only
        and after_id is None
        and (
            force_refresh
            or state is None
            or (now - int(state["last_sync_at"] or 0)) >= refresh_ttl
        )
    )
    if need_newer and remaining_pages > 0:
        page = _fetch_history_page(chat_type, chat_id, 0, page_size, True, delay_secs)
        api_calls += 1
        remaining_pages -= 1

        if not page:
            if state is None:
                save_sync_state(conn, chat_type, chat_id, None, None, None, None, 1, now)
            else:
                save_sync_state(
                    conn,
                    chat_type,
                    chat_id,
                    state["newest_msg_id"],
                    state["newest_time"],
                    state["oldest_msg_id"],
                    state["oldest_time"],
                    state["reached_oldest"],
                    now,
                )
        elif state is None or state["newest_msg_id"] is None:
            upsert_messages(conn, chat_type, chat_id, page, direction="newer")
            fetched_messages += len(page)
            reached = 1 if len(page) < min(page_size, MAX_PAGE_SIZE) else 0
            save_sync_state(
                conn,
                chat_type,
                chat_id,
                int(page[-1]["message_id"]),
                int(page[-1]["time"]),
                int(page[0]["message_id"]),
                int(page[0]["time"]),
                reached,
                now,
            )
        else:
            page_ids = [int(m["message_id"]) for m in page]
            overlap = _get_existing_msg_ids(conn, chat_type, chat_id, page_ids)
            if overlap or int(page[0]["time"]) < int(state["oldest_time"] or 0):
                upsert_messages(conn, chat_type, chat_id, page, direction="newer")
                fetched_messages += len(page)
                _, newest_row = _db_extrema(conn, chat_type, chat_id)
                new_nid = int(newest_row["message_id"]) if newest_row else int(page[-1]["message_id"])
                new_nt = int(newest_row["msg_time"]) if newest_row else int(page[-1]["time"])
                save_sync_state(
                    conn,
                    chat_type,
                    chat_id,
                    new_nid,
                    new_nt,
                    state["oldest_msg_id"],
                    state["oldest_time"],
                    state["reached_oldest"],
                    now,
                )
            else:
                batches: List[List[Dict[str, Any]]] = [page]
                seen_ids = set(page_ids)
                bridged = False
                hit_server_end = False

                while remaining_pages > 0:
                    anchor = int(batches[-1][0]["message_id"])
                    prev_page = _fetch_history_page(chat_type, chat_id, anchor, page_size, True, delay_secs)
                    api_calls += 1
                    remaining_pages -= 1
                    fresh = [m for m in prev_page if int(m["message_id"]) not in seen_ids]
                    if not fresh:
                        hit_server_end = True
                        break
                    for m in fresh:
                        seen_ids.add(int(m["message_id"]))
                    batches.append(fresh)
                    if _get_existing_msg_ids(conn, chat_type, chat_id, [int(m["message_id"]) for m in fresh]):
                        bridged = True
                        break
                    if len(prev_page) < min(page_size, MAX_PAGE_SIZE):
                        hit_server_end = True
                        break

                for b in reversed(batches):
                    upsert_messages(conn, chat_type, chat_id, b, direction="older")
                    fetched_messages += len(b)

                if bridged:
                    _, newest_row = _db_extrema(conn, chat_type, chat_id)
                    new_nid = int(newest_row["message_id"]) if newest_row else int(page[-1]["message_id"])
                    new_nt = int(newest_row["msg_time"]) if newest_row else int(page[-1]["time"])
                    save_sync_state(
                        conn,
                        chat_type,
                        chat_id,
                        new_nid,
                        new_nt,
                        state["oldest_msg_id"],
                        state["oldest_time"],
                        state["reached_oldest"],
                        now,
                    )
                else:
                    if not hit_server_end and max_pages > 0 and remaining_pages == 0:
                        capped_by_max_pages = True
                    oldest_in_run = batches[-1][0]
                    save_sync_state(
                        conn,
                        chat_type,
                        chat_id,
                        int(page[-1]["message_id"]),
                        int(page[-1]["time"]),
                        int(oldest_in_run["message_id"]),
                        int(oldest_in_run["time"]),
                        1 if hit_server_end else 0,
                        now,
                    )

        state = get_sync_state(conn, chat_type, chat_id)

    # Phase 2: walk backward if needed for limit / since / before
    if not cache_only and state is not None and state["oldest_msg_id"] is not None and not state["reached_oldest"]:
        while True:
            state = get_sync_state(conn, chat_type, chat_id)
            if state is None or state["reached_oldest"] or state["oldest_msg_id"] is None:
                break

            min_cont = int(state["oldest_time"]) if state["oldest_time"] is not None else None
            cnt, _, _ = _count_cached_matching(
                conn, chat_type, chat_id, since_ts, until_ts, before_id, after_id, min_cont
            )

            need_more_for_count = need_count is not None and cnt < need_count
            need_more_for_since = since_ts is not None and (state["oldest_time"] is None or int(state["oldest_time"]) > since_ts)
            need_more_for_before = False
            if before_id is not None:
                anc_row = conn.execute(
                    "SELECT 1 FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
                    (chat_type, chat_id, before_id),
                ).fetchone()
                if anc_row is None:
                    need_more_for_before = True

            if not (need_more_for_count or need_more_for_since or need_more_for_before):
                break

            if remaining_pages <= 0:
                capped_by_max_pages = True
                break

            anchor_id = int(state["oldest_msg_id"])
            older_page = _fetch_history_page(chat_type, chat_id, anchor_id, page_size, True, delay_secs)
            api_calls += 1
            remaining_pages -= 1

            fresh_older = [m for m in older_page if int(m["message_id"]) != anchor_id]
            if not fresh_older:
                save_sync_state(
                    conn,
                    chat_type,
                    chat_id,
                    state["newest_msg_id"],
                    state["newest_time"],
                    state["oldest_msg_id"],
                    state["oldest_time"],
                    1,
                    int(state["last_sync_at"] or now),
                )
                break

            existing_in_batch = _get_existing_msg_ids(
                conn, chat_type, chat_id, [int(x["message_id"]) for x in fresh_older]
            )
            new_only = [
                m
                for m in fresh_older
                if int(m["time"]) < int(state["oldest_time"] or 0)
                or int(m["message_id"]) not in existing_in_batch
            ]
            if not new_only:
                save_sync_state(
                    conn,
                    chat_type,
                    chat_id,
                    state["newest_msg_id"],
                    state["newest_time"],
                    state["oldest_msg_id"],
                    state["oldest_time"],
                    1,
                    int(state["last_sync_at"] or now),
                )
                break

            upsert_messages(conn, chat_type, chat_id, fresh_older, direction="older")
            fetched_messages += len(new_only)
            new_oldest = fresh_older[0]
            reached = 1 if len(older_page) < min(page_size, MAX_PAGE_SIZE) else 0
            save_sync_state(
                conn,
                chat_type,
                chat_id,
                state["newest_msg_id"],
                state["newest_time"],
                int(new_oldest["message_id"]),
                int(new_oldest["time"]),
                reached,
                int(state["last_sync_at"] or now),
            )

    final_state = get_sync_state(conn, chat_type, chat_id)
    return {
        "api_calls": api_calls,
        "fetched_messages": fetched_messages,
        "from_cache": api_calls == 0,
        "reached_oldest": bool(final_state and final_state["reached_oldest"]),
        "capped_by_max_pages": capped_by_max_pages,
        "state": final_state,
    }


def query_cached_history(
    conn: sqlite3.Connection,
    chat_type: str,
    chat_id: int,
    limit: Optional[int] = 50,
    since_ts: Optional[int] = None,
    until_ts: Optional[int] = None,
    before_id: Optional[int] = None,
    after_id: Optional[int] = None,
    order: str = "asc",
) -> Tuple[List[sqlite3.Row], bool]:
    clauses = ["chat_type=?", "chat_id=?"]
    params: List[Any] = [chat_type, chat_id]

    if since_ts is not None:
        clauses.append("msg_time >= ?")
        params.append(since_ts)
    if until_ts is not None:
        clauses.append("msg_time <= ?")
        params.append(until_ts)

    if before_id is not None:
        anc = conn.execute(
            "SELECT msg_time, order_hint, message_id FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
            (chat_type, chat_id, before_id),
        ).fetchone()
        if anc is None:
            return [], False
        clauses.append("(msg_time < ? OR (msg_time = ? AND (order_hint < ? OR (order_hint = ? AND message_id < ?))))")
        params.extend([anc["msg_time"], anc["msg_time"], anc["order_hint"], anc["order_hint"], anc["message_id"]])

    if after_id is not None:
        anc = conn.execute(
            "SELECT msg_time, order_hint, message_id FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
            (chat_type, chat_id, after_id),
        ).fetchone()
        if anc is not None:
            clauses.append("(msg_time > ? OR (msg_time = ? AND (order_hint > ? OR (order_hint = ? AND message_id > ?))))")
            params.extend([anc["msg_time"], anc["msg_time"], anc["order_hint"], anc["order_hint"], anc["message_id"]])

    where_sql = " AND ".join(clauses)
    fetch_limit_sql = f"LIMIT {int(limit) + 1}" if limit is not None else ""

    if after_id is not None and before_id is None:
        sql = f"SELECT * FROM messages WHERE {where_sql} ORDER BY msg_time ASC, order_hint ASC, message_id ASC {fetch_limit_sql}"
        rows = conn.execute(sql, params).fetchall()
        has_more = limit is not None and len(rows) > limit
        if limit is not None:
            rows = rows[:limit]
        if order == "desc":
            rows = list(reversed(rows))
        return rows, has_more

    sql = f"SELECT * FROM messages WHERE {where_sql} ORDER BY msg_time DESC, order_hint DESC, message_id DESC {fetch_limit_sql}"
    rows = conn.execute(sql, params).fetchall()
    has_more = limit is not None and len(rows) > limit
    if limit is not None:
        rows = rows[:limit]
    if order == "asc":
        rows = list(reversed(rows))
    return rows, has_more


# ---------------------------------------------------------------------------
# Time parsing & formatting
# ---------------------------------------------------------------------------


def parse_time_spec(spec: Optional[str]) -> Optional[int]:
    if spec is None:
        return None
    s = spec.strip()
    if not s:
        return None

    low = s.lower()
    now_dt = dt.datetime.now()
    if low == "today":
        return int(now_dt.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    if low == "yesterday":
        y = now_dt.replace(hour=0, minute=0, second=0, microsecond=0) - dt.timedelta(days=1)
        return int(y.timestamp())

    rel = re.fullmatch(r"(\d+)\s*([smhdw])", low)
    if rel:
        val = int(rel.group(1))
        unit = rel.group(2)
        mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[unit]
        return int(time.time()) - val * mult

    if re.fullmatch(r"\d{9,11}", s):
        return int(s)

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return int(dt.datetime.strptime(s, fmt).timestamp())
        except ValueError:
            continue

    try:
        iso = s.replace("Z", "+00:00")
        return int(dt.datetime.fromisoformat(iso).timestamp())
    except ValueError as e:
        raise ValueError(f"无法解析时间格式: {spec!r}（支持如 30m / 2h / 3d / 1w / today / yesterday / YYYY-MM-DD HH:MM）") from e


def fmt_ts(ts: int, include_year: bool = False) -> str:
    d = dt.datetime.fromtimestamp(ts)
    return d.strftime("%Y-%m-%d %H:%M:%S" if include_year else "%m-%d %H:%M")


def format_message_line(
    row: sqlite3.Row,
    conn: sqlite3.Connection,
    expand_reply: bool = False,
    expand_forward: bool = False,
    show_chat: bool = False,
) -> str:
    tstr = fmt_ts(int(row["msg_time"]))
    if expand_reply or expand_forward:
        raw_obj = json.loads(row["raw_json"])
        text, _ = render_segments(
            raw_obj.get("message"),
            str(raw_obj.get("raw_message") or ""),
            conn=conn,
            expand_reply=expand_reply,
            expand_forward=expand_forward,
            fetch_missing=True,
        )
    else:
        text = str(row["text_content"] or "")
    text_single = text.replace("\r\n", "\n").replace("\n", " ↵ ")
    prefix = f"[{row['chat_type']}:{row['chat_id']}] " if show_chat else ""
    if is_synthetic_gray_tip_id(int(row["message_id"])):
        return f"{prefix}[{tstr}] [灰字]: {text_single}"
    return f"{prefix}[{tstr}] {row['sender_name']}({row['sender_id']}) #{row['message_id']}: {text_single}"


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def cmd_groups(args: argparse.Namespace) -> None:
    res = api_post("/get_group_list", {})
    groups = res.get("data") or []
    if args.query:
        q = args.query.lower()
        groups = [
            g for g in groups
            if q in str(g.get("group_name") or "").lower() or q in str(g.get("group_id") or "")
        ]
    if args.json:
        print(json.dumps(groups, ensure_ascii=False, indent=2))
        return
    if not groups:
        print("无匹配群聊。")
        return
    for g in groups:
        cnt = g.get("member_count")
        cnt_str = f" ({cnt}人)" if cnt else ""
        print(f"{g.get('group_id')} | {g.get('group_name')}{cnt_str}")


def cmd_friends(args: argparse.Namespace) -> None:
    res = api_post("/get_friend_list", {})
    friends = res.get("data") or []
    if args.query:
        q = args.query.lower()
        friends = [
            f for f in friends
            if q in str(f.get("nickname") or "").lower()
            or q in str(f.get("remark") or "").lower()
            or q in str(f.get("user_id") or "")
        ]
    if args.json:
        print(json.dumps(friends, ensure_ascii=False, indent=2))
        return
    if not friends:
        print("无匹配好友。")
        return
    for f in friends:
        remark = f" (备注:{f['remark']})" if f.get("remark") else ""
        print(f"{f.get('user_id')} | {f.get('nickname')}{remark}")


def cmd_members(args: argparse.Namespace) -> None:
    res = api_post("/get_group_member_list", {"group_id": args.group_id})
    members = res.get("data") or []
    if args.query:
        q = args.query.lower()
        members = [
            m for m in members
            if q in str(m.get("nickname") or "").lower()
            or q in str(m.get("card") or "").lower()
            or q in str(m.get("title") or "").lower()
            or q in str(m.get("user_id") or "")
        ]
    if args.json:
        print(json.dumps(members, ensure_ascii=False, indent=2))
        return
    if not members:
        print("无匹配群成员。")
        return
    for m in members:
        card = f" (群名片:{m['card']})" if m.get("card") else ""
        title_val = str(m.get("title") or "").strip()
        title = f" [头衔:{title_val}]" if title_val else ""
        print(f"{m.get('user_id')} | {m.get('nickname')}{card}{title} | {m.get('role')}")


def cmd_user(args: argparse.Namespace) -> None:
    res = api_post("/get_stranger_info", {"user_id": args.user_id})
    data = res.get("data") or {}
    print(json.dumps(data, ensure_ascii=False, indent=2))


def _detect_image_magic(head: bytes) -> Tuple[Optional[str], Optional[str]]:
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png", "image/png"
    if head.startswith(b"\xff\xd8\xff"):
        return ".jpg", "image/jpeg"
    if head.startswith((b"GIF87a", b"GIF89a")):
        return ".gif", "image/gif"
    if len(head) >= 12 and head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return ".webp", "image/webp"
    if head.startswith(b"BM"):
        return ".bmp", "image/bmp"
    return None, None


def build_avatar_url(kind: str, target_id: int, size: int = 640) -> str:
    if target_id <= 0:
        raise ValueError("QQ 号或群号必须为正整数")
    if size not in VALID_AVATAR_SIZES:
        raise ValueError(f"不支持的头像尺寸 {size}，可选：{', '.join(str(s) for s in VALID_AVATAR_SIZES)}")
    if kind == "user":
        return f"https://q1.qlogo.cn/g?b=qq&nk={target_id}&s={size}"
    if kind == "group":
        return f"https://p.qlogo.cn/gh/{target_id}/{target_id}/{size}"
    raise ValueError(f"不支持的头像类型: {kind}")


def cmd_avatar(args: argparse.Namespace) -> None:
    if args.group is not None and args.user_id is not None:
        raise ValueError("不能同时指定用户 QQ 与 --group")
    if args.group is not None:
        kind = "group"
        target_id = int(args.group)
        label = "群"
    elif args.user_id is not None:
        kind = "user"
        target_id = int(args.user_id)
        label = "用户"
    else:
        raise ValueError("请指定用户 QQ 号，或使用 --group <群号>")

    size = int(args.size or 640)
    url = build_avatar_url(kind, target_id, size=size)
    out_dir = os.path.expanduser(args.out or "/tmp/qqcli-media/avatars")
    os.makedirs(out_dir, mode=0o755, exist_ok=True)
    tmp_path = os.path.join(out_dir, f".raw_{kind}_{target_id}_{os.getpid()}.tmp")
    opener = urllib.request.build_opener()
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        written = _stream_download_with_limit(
            opener,
            req,
            tmp_path,
            timeout=20.0,
            max_bytes=DEFAULT_MAX_AVATAR_BYTES,
        )
        if written <= 0:
            raise OneBotApiError(f"下载{label}头像 ({target_id}) 返回空内容")
        with open(tmp_path, "rb") as fr:
            head = fr.read(16)
        ext, mime = _detect_image_magic(head)
        if not ext or not mime:
            raise OneBotApiError(f"下载的{label}头像 ({target_id}) 不是有效图片")
        final_path = os.path.join(out_dir, f"{kind}_{target_id}{ext}")
        os.replace(tmp_path, final_path)
        try:
            os.chmod(final_path, 0o644)
        except OSError:
            pass
    except Exception as e:
        try:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
        except OSError:
            pass
        if isinstance(e, (OneBotApiError, ValueError)):
            raise
        raise OneBotApiError(f"下载{label}头像 ({target_id}) 失败: {e}") from e

    item = {
        "kind": kind,
        "id": target_id,
        "size": size,
        "path": final_path,
        "bytes": written,
        "mime": mime,
    }
    if args.json:
        print(json.dumps(item, ensure_ascii=False, indent=2))
        return
    print(f"{final_path} ({label}头像 {target_id}，{_human_bytes(written)}，请调用 read_file 查看)")


def fetch_essence_messages(group_id: int) -> List[Dict[str, Any]]:
    res = api_post("/get_essence_msg_list", {"group_id": group_id})
    items = res.get("data") or []
    if not isinstance(items, list):
        return []
    return [it for it in items if isinstance(it, dict)]


def _fmt_essence_ts(ts: int) -> str:
    if ts <= 0:
        return "--"
    return dt.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M")


def format_essence_line(index: int, item: Dict[str, Any], rendered_text: Optional[str] = None) -> str:
    sender_id = int(item.get("sender_id") or 0)
    sender_nick = str(item.get("sender_nick") or sender_id or "unknown").strip()
    sender_t = _fmt_essence_ts(int(item.get("sender_time") or 0))
    operator_id = int(item.get("operator_id") or 0)
    operator_nick = str(item.get("operator_nick") or operator_id or "unknown").strip()
    operator_t = _fmt_essence_ts(int(item.get("operator_time") or 0))
    msg_id = item.get("message_id")
    if rendered_text is None:
        rendered_text, _ = render_segments(item.get("content"), "")
    text_single = rendered_text.replace("\r\n", "\n").replace("\n", " ↵ ")
    return f"{index}. [{sender_t}] {sender_nick}({sender_id}) #{msg_id} [加精:{operator_nick} @ {operator_t}]: {text_single}"


def filter_essence_messages(
    items: Sequence[Dict[str, Any]],
    query: Optional[str] = None,
    sender_id: Optional[int] = None,
    operator_id: Optional[int] = None,
    since_ts: Optional[int] = None,
    until_ts: Optional[int] = None,
    order: str = "desc",
) -> List[Tuple[Dict[str, Any], str]]:
    ordered = list(items)
    if order == "asc":
        ordered.reverse()

    q_low = query.lower() if query else None
    matched: List[Tuple[Dict[str, Any], str]] = []
    for item in ordered:
        sid = int(item.get("sender_id") or 0)
        oid = int(item.get("operator_id") or 0)
        ts = int(item.get("sender_time") or 0) or int(item.get("operator_time") or 0)
        if sender_id is not None and sid != sender_id:
            continue
        if operator_id is not None and oid != operator_id:
            continue
        if since_ts is not None and ts < since_ts:
            continue
        if until_ts is not None and ts > until_ts:
            continue

        rendered, _ = render_segments(item.get("content"), "")
        if q_low is not None:
            haystack = "\n".join(
                [
                    rendered,
                    str(item.get("sender_nick") or ""),
                    str(sid),
                    str(item.get("operator_nick") or ""),
                    str(oid),
                    str(item.get("message_id") or ""),
                ]
            ).lower()
            if q_low not in haystack:
                continue
        matched.append((item, rendered))
    return matched


def cmd_essence(args: argparse.Namespace) -> None:
    since_ts = parse_time_spec(args.since)
    until_ts = parse_time_spec(args.until)
    all_items = fetch_essence_messages(args.group_id)
    matched = filter_essence_messages(
        all_items,
        query=args.query,
        sender_id=args.sender,
        operator_id=args.operator,
        since_ts=since_ts,
        until_ts=until_ts,
        order=args.order,
    )

    offset = max(0, int(args.offset or 0))
    limit = int(args.limit) if args.limit is not None else 30
    sliced = matched[offset : offset + limit] if limit > 0 else matched[offset:]
    has_more = (offset + len(sliced)) < len(matched)

    if args.json:
        out = {
            "group_id": args.group_id,
            "total": len(all_items),
            "matched": len(matched),
            "offset": offset,
            "count": len(sliced),
            "has_more": has_more,
            "messages": [item for item, _ in sliced],
        }
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return

    if not sliced:
        if not all_items:
            print(f"[group:{args.group_id}] 暂无精华消息。")
        else:
            print(f"[group:{args.group_id}] 精华消息共 {len(all_items)} 条，无匹配结果。")
        return

    start_no = offset + 1
    end_no = offset + len(sliced)
    if len(matched) != len(all_items):
        print(
            f"[group:{args.group_id}] 精华消息 命中 {len(matched)}/{len(all_items)} 条 | 显示第 {start_no}~{end_no} 条 | order={args.order}"
        )
    else:
        print(
            f"[group:{args.group_id}] 精华消息 共 {len(all_items)} 条 | 显示第 {start_no}~{end_no} 条 | order={args.order}"
        )
    for idx, (item, rendered) in enumerate(sliced, start=start_no):
        print(format_essence_line(idx, item, rendered_text=rendered))

    if has_more:
        next_offset = offset + len(sliced)
        extra: List[str] = []
        if args.query:
            extra.extend(["-q", args.query])
        if args.sender is not None:
            extra.extend(["--sender", str(args.sender)])
        if args.operator is not None:
            extra.extend(["--operator", str(args.operator)])
        if args.order != "desc":
            extra.extend(["--order", args.order])
        extra_str = (" " + " ".join(extra)) if extra else ""
        print(
            f"--- 更多精华消息: qqcli essence {args.group_id} --offset {next_offset} --limit {limit}{extra_str}"
        )


def _resolve_chat_target(args: argparse.Namespace) -> Tuple[str, int]:
    if getattr(args, "group", None):
        return "group", int(args.group)
    if getattr(args, "user", None):
        return "private", int(args.user)
    raise ValueError("必须指定 --group <群号> 或 --user <QQ号>")


def cmd_history(args: argparse.Namespace) -> None:
    chat_type, chat_id = _resolve_chat_target(args)
    since_ts = parse_time_spec(args.since)
    until_ts = parse_time_spec(args.until)

    limit: Optional[int]
    if args.limit is not None:
        limit = args.limit
    elif since_ts is not None:
        limit = None
    else:
        limit = 50

    conn = open_cache_db()
    try:
        sync_info = sync_chat_history(
            conn,
            chat_type,
            chat_id,
            need_count=limit,
            since_ts=since_ts,
            until_ts=until_ts,
            before_id=args.before,
            after_id=args.after,
            page_size=args.page_size,
            max_pages=args.max_pages,
            delay_secs=args.delay,
            cache_only=args.cache_only,
            force_refresh=args.refresh,
        )
        rows, has_more_local = query_cached_history(
            conn,
            chat_type,
            chat_id,
            limit=limit,
            since_ts=since_ts,
            until_ts=until_ts,
            before_id=args.before,
            after_id=args.after,
            order=args.order,
        )
        has_more = has_more_local or (not sync_info["reached_oldest"] and not args.cache_only)

        if args.json:
            items = [json.loads(r["raw_json"]) for r in rows]
            ordered = rows if args.order == "asc" else list(reversed(rows))
            out = {
                "chat_type": chat_type,
                "chat_id": chat_id,
                "count": len(items),
                "oldest_message_id": int(ordered[0]["message_id"]) if ordered else None,
                "newest_message_id": int(ordered[-1]["message_id"]) if ordered else None,
                "has_more": has_more,
                "sync": {
                    "api_calls": sync_info["api_calls"],
                    "fetched_messages": sync_info["fetched_messages"],
                    "from_cache": sync_info["from_cache"],
                    "reached_oldest": sync_info["reached_oldest"],
                    "capped_by_max_pages": sync_info["capped_by_max_pages"],
                },
                "messages": items,
            }
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return

        if not rows:
            print(
                f"[{chat_type}:{chat_id}] 暂无匹配消息 (api_calls={sync_info['api_calls']}, reached_oldest={sync_info['reached_oldest']})"
            )
            return

        ordered_by_time = rows if args.order == "asc" else list(reversed(rows))
        oldest_id = int(ordered_by_time[0]["message_id"])
        newest_id = int(ordered_by_time[-1]["message_id"])
        t_range = f"{fmt_ts(int(ordered_by_time[0]['msg_time']))} ~ {fmt_ts(int(ordered_by_time[-1]['msg_time']))}"
        print(
            f"[{chat_type}:{chat_id}] 共 {len(rows)} 条 | {t_range} | oldest_id={oldest_id} | newest_id={newest_id} | has_more={has_more} | api_calls={sync_info['api_calls']}"
        )
        for r in rows:
            print(
                format_message_line(
                    r,
                    conn,
                    expand_reply=args.expand_reply,
                    expand_forward=args.expand_forward,
                )
            )
        if has_more and args.after is None:
            flag = f"--group {chat_id}" if chat_type == "group" else f"--user {chat_id}"
            hint = "（本次已达 max_pages 上限，可继续向旧翻页）" if sync_info["capped_by_max_pages"] else ""
            print(f"--- 继续向旧翻页: qqcli history {flag} --before {oldest_id} --limit {limit or 50} {hint}".rstrip())
    finally:
        conn.close()


def _escape_fts_trigram(query: str) -> str:
    escaped = query.replace('"', '""')
    return f'"{escaped}"'


def search_cached_messages(
    conn: sqlite3.Connection,
    query: str,
    chat_type: Optional[str] = None,
    chat_id: Optional[int] = None,
    sender_id: Optional[int] = None,
    since_ts: Optional[int] = None,
    until_ts: Optional[int] = None,
    limit: int = 30,
    regex: bool = False,
) -> List[sqlite3.Row]:
    clauses = ["1=1"]
    params: List[Any] = []

    if chat_type is not None and chat_id is not None:
        clauses.append("m.chat_type = ? AND m.chat_id = ?")
        params.extend([chat_type, chat_id])
    if sender_id is not None:
        clauses.append("m.sender_id = ?")
        params.append(sender_id)
    if since_ts is not None:
        clauses.append("m.msg_time >= ?")
        params.append(since_ts)
    if until_ts is not None:
        clauses.append("m.msg_time <= ?")
        params.append(until_ts)

    use_fts = (not regex) and len(query) >= 3
    if use_fts:
        sql = f"""
            SELECT m.*
            FROM messages_fts f
            JOIN messages m ON m.rowid = f.rowid
            WHERE messages_fts MATCH ? AND {' AND '.join(clauses)}
            ORDER BY m.msg_time DESC, m.order_hint DESC, m.message_id DESC
            LIMIT ?
        """
        rows = conn.execute(sql, [_escape_fts_trigram(query), *params, max(limit * 4, 200)]).fetchall()
        q_low = query.lower()
        filtered = [
            r for r in rows
            if q_low in str(r["text_content"]).lower() or q_low in str(r["sender_name"]).lower()
        ]
        return filtered[:limit]

    if regex:
        pattern = re.compile(query, re.IGNORECASE)
        sql = f"""
            SELECT m.* FROM messages m
            WHERE {' AND '.join(clauses)}
            ORDER BY m.msg_time DESC, m.order_hint DESC, m.message_id DESC
            LIMIT 5000
        """
        rows = conn.execute(sql, params).fetchall()
        out = [
            r for r in rows
            if pattern.search(str(r["text_content"])) or pattern.search(str(r["sender_name"]))
        ]
        return out[:limit]

    like_pat = f"%{query}%"
    clauses.append("(m.text_content LIKE ? OR m.sender_name LIKE ?)")
    params.extend([like_pat, like_pat])
    sql = f"""
        SELECT m.* FROM messages m
        WHERE {' AND '.join(clauses)}
        ORDER BY m.msg_time DESC, m.order_hint DESC, m.message_id DESC
        LIMIT ?
    """
    return conn.execute(sql, [*params, limit]).fetchall()


def _fetch_context_around(conn: sqlite3.Connection, row: sqlite3.Row, ctx_n: int) -> List[sqlite3.Row]:
    if ctx_n <= 0:
        return [row]
    ct = row["chat_type"]
    cid = row["chat_id"]
    mt = row["msg_time"]
    oh = row["order_hint"]
    mid = row["message_id"]

    before_rows = conn.execute(
        """
        SELECT * FROM messages
        WHERE chat_type=? AND chat_id=?
          AND (msg_time < ? OR (msg_time = ? AND (order_hint < ? OR (order_hint = ? AND message_id < ?))))
        ORDER BY msg_time DESC, order_hint DESC, message_id DESC
        LIMIT ?
        """,
        (ct, cid, mt, mt, oh, oh, mid, ctx_n),
    ).fetchall()

    after_rows = conn.execute(
        """
        SELECT * FROM messages
        WHERE chat_type=? AND chat_id=?
          AND (msg_time > ? OR (msg_time = ? AND (order_hint > ? OR (order_hint = ? AND message_id > ?))))
        ORDER BY msg_time ASC, order_hint ASC, message_id ASC
        LIMIT ?
        """,
        (ct, cid, mt, mt, oh, oh, mid, ctx_n),
    ).fetchall()

    return list(reversed(before_rows)) + [row] + list(after_rows)


def cmd_search(args: argparse.Namespace) -> None:
    since_ts = parse_time_spec(args.since)
    until_ts = parse_time_spec(args.until)
    chat_type: Optional[str] = None
    chat_id: Optional[int] = None
    if args.group or args.user:
        chat_type, chat_id = _resolve_chat_target(args)

    conn = open_cache_db()
    try:
        sync_info = None
        if chat_type is not None and chat_id is not None:
            st = get_sync_state(conn, chat_type, chat_id)
            if args.sync or st is None:
                sync_need = (
                    None
                    if since_ts is not None
                    else max(
                        args.limit * 5,
                        (args.max_pages * DEFAULT_PAGE_SIZE) if args.max_pages > 0 else 5000,
                    )
                )
                sync_info = sync_chat_history(
                    conn,
                    chat_type,
                    chat_id,
                    need_count=sync_need,
                    since_ts=since_ts,
                    until_ts=until_ts,
                    page_size=DEFAULT_PAGE_SIZE,
                    max_pages=args.max_pages,
                    delay_secs=args.delay,
                    cache_only=False,
                    force_refresh=bool(args.sync),
                )

        hits = search_cached_messages(
            conn,
            query=args.query,
            chat_type=chat_type,
            chat_id=chat_id,
            sender_id=args.sender,
            since_ts=since_ts,
            until_ts=until_ts,
            limit=args.limit,
            regex=args.regex,
        )

        if args.json:
            payload = {
                "query": args.query,
                "count": len(hits),
                "sync": {k: v for k, v in sync_info.items() if k != "state"} if sync_info else None,
                "results": [
                    {
                        "message": json.loads(h["raw_json"]),
                        "context": [json.loads(c["raw_json"]) for c in _fetch_context_around(conn, h, args.context)]
                        if args.context > 0
                        else None,
                    }
                    for h in hits
                ],
            }
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return

        scope = f"{chat_type}:{chat_id}" if chat_id is not None else "all_cached"
        sync_note = f" | api_calls={sync_info['api_calls']}" if sync_info else " | local_cache"
        print(f"搜索 {args.query!r} [{scope}] 命中 {len(hits)} 条{sync_note}")
        show_chat = chat_id is None
        for idx, h in enumerate(hits):
            if args.context > 0:
                if idx > 0:
                    print("---")
                for c in _fetch_context_around(conn, h, args.context):
                    mark = ">>> " if int(c["message_id"]) == int(h["message_id"]) else "    "
                    print(mark + format_message_line(c, conn, show_chat=show_chat))
            else:
                print(format_message_line(h, conn, show_chat=show_chat))
    finally:
        conn.close()


def cmd_msg(args: argparse.Namespace) -> None:
    conn = open_cache_db()
    try:
        if args.no_refresh or is_synthetic_gray_tip_id(args.message_id):
            row = conn.execute("SELECT raw_json FROM messages WHERE message_id=? LIMIT 1", (args.message_id,)).fetchone()
            if not row:
                sys.stderr.write(f"本地缓存未找到消息 #{args.message_id}\n")
                sys.exit(1)
            data = json.loads(row["raw_json"])
        else:
            res = api_post("/get_msg", {"message_id": args.message_id})
            data = res.get("data") or {}

        if args.json:
            print(json.dumps(data, ensure_ascii=False, indent=2))
            return

        _, name = extract_sender_info(data)
        uid = data.get("user_id") or 0
        tstr = fmt_ts(int(data.get("time") or 0), include_year=True)
        txt, _ = render_segments(
            data.get("message"),
            str(data.get("raw_message") or ""),
            conn=conn,
            expand_reply=True,
            expand_forward=True,
            fetch_missing=True,
        )
        print(f"[{tstr}] {name}({uid}) #{data.get('message_id', args.message_id)}")
        print(txt)
    finally:
        conn.close()


def _print_forward_tree(nodes: List[Dict[str, Any]], conn: sqlite3.Connection, depth: int, indent: int = 0) -> None:
    pad = "  " * indent
    for n in nodes:
        _, name = extract_sender_info(n)
        uid = n.get("user_id") or (n.get("sender") or {}).get("user_id") or ""
        t = int(n.get("time") or 0)
        tstr = fmt_ts(t) if t > 0 else "--:--"
        segs = n.get("message") or n.get("content")
        txt, _ = render_segments(segs, str(n.get("raw_message") or ""), conn=conn)
        print(f"{pad}[{tstr}] {name}({uid}): {txt}")
        if depth > 1 and isinstance(segs, list):
            for seg in segs:
                if not isinstance(seg, dict):
                    continue
                stype = seg.get("type")
                sdata = seg.get("data") if isinstance(seg.get("data"), dict) else {}
                if stype == "forward":
                    if isinstance(sdata.get("content"), list):
                        _print_forward_tree(sdata["content"], conn, depth - 1, indent + 1)
                    else:
                        fid = str(sdata.get("id") or sdata.get("res_id") or "")
                        if fid:
                            sub = fetch_forward_nodes(fid, conn=conn, use_cache=True)
                            if sub:
                                _print_forward_tree(sub, conn, depth - 1, indent + 1)
                elif stype == "xml":
                    xml_text = str(sdata.get("data") or "")
                    if "viewMultiMsg" in xml_text or 'serviceID="35"' in xml_text or "serviceID='35'" in xml_text:
                        for cand in (_extract_xml_attr(xml_text, "m_resid"), _extract_xml_attr(xml_text, "m_fileName")):
                            if cand:
                                sub = fetch_forward_nodes(cand, conn=conn, use_cache=True)
                                if sub:
                                    _print_forward_tree(sub, conn, depth - 1, indent + 1)
                                    break


def cmd_forward(args: argparse.Namespace) -> None:
    conn = open_cache_db()
    try:
        nodes = fetch_forward_nodes(args.id_or_msg_id, conn=conn, use_cache=not args.no_cache)
        if args.json:
            print(json.dumps(nodes, ensure_ascii=False, indent=2))
            return
        if not nodes:
            print("未获取到合并转发内容。")
            return
        print(f"合并转发共 {len(nodes)} 条节点：")
        _print_forward_tree(nodes, conn, depth=max(1, args.depth))
    finally:
        conn.close()


def _guess_ext(url: str, stype: str) -> str:
    path = urllib.parse.urlparse(url).path
    ext = os.path.splitext(path)[1]
    if ext and len(ext) <= 8:
        return ext
    return {"image": ".jpg", "record": ".amr", "video": ".mp4", "file": ".bin"}.get(stype, ".bin")


def _maybe_extract_anim_frames(image_path: str, max_frames: int = 6) -> Optional[Dict[str, Any]]:
    p = Path(image_path)
    grid_path = str(p.with_name(f"{p.stem}_frames.png"))
    if os.path.isfile(ANIM_FRAMES_BIN) and os.access(ANIM_FRAMES_BIN, os.X_OK):
        cmd = [ANIM_FRAMES_BIN, image_path, grid_path, str(max_frames)]
    elif os.path.isfile(MEDIA_FRAMES_PY):
        cmd = [sys.executable, MEDIA_FRAMES_PY, "anim", image_path, grid_path, str(max_frames)]
    else:
        return None
    try:
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        if res.returncode != 0 or not res.stdout.strip():
            return None
        info = json.loads(res.stdout)
        if info.get("animated") and info.get("grid_path") and os.path.isfile(info["grid_path"]):
            return info
    except Exception:
        return None
    return None


def _maybe_extract_video_frames(
    video_path: str,
    max_frames: int = 9,
    audio_out: Optional[str] = None,
    max_audio_secs: float = DEFAULT_MAX_VIDEO_AUDIO_SECS,
    max_audio_bytes: int = DEFAULT_MAX_VIDEO_AUDIO_BYTES,
) -> Optional[Dict[str, Any]]:
    p = Path(video_path)
    grid_path = str(p.with_name(f"{p.stem}_video_frames.png"))
    clamped = max(1, min(12, int(max_frames)))
    if os.path.isfile(VIDEO_FRAMES_BIN) and os.access(VIDEO_FRAMES_BIN, os.X_OK):
        cmd = [VIDEO_FRAMES_BIN, video_path, grid_path, str(clamped)]
    elif os.path.isfile(MEDIA_FRAMES_PY):
        cmd = [sys.executable, MEDIA_FRAMES_PY, "video", video_path, grid_path, str(clamped)]
    else:
        return None
    if audio_out:
        cmd.extend(
            [
                "--audio-out",
                audio_out,
                "--max-audio-secs",
                str(max(0.0, float(max_audio_secs))),
                "--max-audio-bytes",
                str(max(0, int(max_audio_bytes))),
            ]
        )
    try:
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=35.0 if audio_out else 25.0,
        )
        if res.returncode != 0 or not res.stdout.strip():
            return None
        info = json.loads(res.stdout)
        if info.get("ok") and info.get("grid_path") and os.path.isfile(info["grid_path"]):
            return info
    except Exception:
        return None
    return None


def _stream_download_with_limit(
    opener: urllib.request.OpenerDirector,
    req: urllib.request.Request,
    dest: str,
    timeout: float = 60.0,
    max_bytes: int = 0,
) -> int:
    written = 0
    with opener.open(req, timeout=timeout) as resp:
        if max_bytes > 0:
            cl_raw = resp.headers.get("Content-Length")
            if cl_raw:
                try:
                    if int(cl_raw) > max_bytes:
                        raise ValueError(f"媒体体积超限 ({int(cl_raw)} > {max_bytes} bytes)")
                except ValueError as e:
                    if "体积超限" in str(e):
                        raise
        with open(dest, "wb") as fw:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                written += len(chunk)
                if max_bytes > 0 and written > max_bytes:
                    raise ValueError(f"媒体体积超限 (> {max_bytes} bytes)")
                fw.write(chunk)
    return written


def _is_safe_media_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlparse(url)
    except Exception:
        return False
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False
    host = parsed.hostname.strip().lower().rstrip(".")
    if not host or host == "localhost" or host.endswith((".localhost", ".local", ".internal", ".ts.net")):
        return False
    try:
        ip = ipaddress.ip_address(host)
        if (
            ip.is_private
            or ip.is_loopback
            or ip.is_link_local
            or ip.is_multicast
            or ip.is_reserved
            or ip.is_unspecified
        ):
            return False
        if isinstance(ip, ipaddress.IPv4Address) and ip in ipaddress.ip_network("100.64.0.0/10"):
            return False
    except ValueError:
        pass
    return True


def _collect_downloadable_segments(
    segs: Any,
    conn: Optional[sqlite3.Connection] = None,
    max_depth: int = 3,
    _depth: int = 0,
    _seen_fids: Optional[set] = None,
    _budget: Optional[Dict[str, int]] = None,
) -> List[Dict[str, Any]]:
    """Collect media segments from a message and recursively from nested merged forwards."""
    if not isinstance(segs, list):
        return []
    if _seen_fids is None:
        _seen_fids = set()
    if _budget is None:
        _budget = {"nodes": 0}
    collected: List[Dict[str, Any]] = []
    for seg in segs:
        if not isinstance(seg, dict):
            continue
        stype = str(seg.get("type") or "")
        if _segment_has_media(stype):
            collected.append(seg)
            continue
        if _depth < max_depth and _budget["nodes"] < MAX_FORWARD_MEDIA_NODES:
            for kind, val in _extract_forward_refs([seg]):
                sub_nodes: List[Dict[str, Any]] = []
                if kind == "nodes" and isinstance(val, list):
                    sub_nodes = val
                elif kind == "id" and isinstance(val, str) and val and val not in _seen_fids:
                    _seen_fids.add(val)
                    sub_nodes = fetch_forward_nodes(val, conn=conn, use_cache=True)
                for raw_node in sub_nodes:
                    if _budget["nodes"] >= MAX_FORWARD_MEDIA_NODES:
                        break
                    if not isinstance(raw_node, dict):
                        continue
                    _budget["nodes"] += 1
                    node = (
                        raw_node["data"]
                        if raw_node.get("type") == "node" and isinstance(raw_node.get("data"), dict)
                        else raw_node
                    )
                    node_segs = node.get("message") or node.get("content")
                    collected.extend(
                        _collect_downloadable_segments(
                            node_segs,
                            conn=conn,
                            max_depth=max_depth,
                            _depth=_depth + 1,
                            _seen_fids=_seen_fids,
                            _budget=_budget,
                        )
                    )
    return collected


DEFAULT_VOICE_TRANSCRIPT_MAX_CHARS = 2000


def _sanitize_voice_transcript(raw: Any, max_chars: int = DEFAULT_VOICE_TRANSCRIPT_MAX_CHARS) -> Optional[str]:
    if not isinstance(raw, str):
        return None
    cleaned = raw.replace("\x00", "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not cleaned:
        return None
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    if len(cleaned) > max_chars:
        cleaned = cleaned[:max_chars].rstrip() + "..."
    return cleaned


def _fetch_record_ptt_text(message_id: int, timeout: float = 12.0) -> Optional[str]:
    try:
        res = _api_post_soft("/fetch_ptt_text", {"message_id": int(message_id)}, timeout=timeout)
    except OneBotApiError as e:
        sys.stderr.write(f"获取语音官方转文字失败 (msg #{message_id}): {e}\n")
        return None
    data = res.get("data")
    if isinstance(data, dict):
        return _sanitize_voice_transcript(data.get("text"))
    return None


def _fetch_record_audio_sandboxed(
    sdata: Dict[str, Any],
    out_dir: str,
    idx: int,
    max_bytes: int,
) -> Optional[Dict[str, Any]]:
    file_ref = str(sdata.get("file") or "").strip()
    file_id = str(sdata.get("file_id") or "").strip()
    payload: Dict[str, Any] = {"out_format": "mp3"}
    if file_ref:
        payload["file"] = file_ref
    elif file_id:
        payload["file_id"] = file_id
    else:
        sys.stderr.write(f"跳过缺少 file/file_id 的语音条 #{idx}\n")
        return None

    try:
        res = _api_post_soft("/get_record", payload, timeout=25.0)
    except OneBotApiError as e:
        sys.stderr.write(f"转码语音条 #{idx} 为 mp3 失败: {e}\n")
        return None

    data = res.get("data") if isinstance(res.get("data"), dict) else {}
    b64_data = str(data.get("base64") or "").strip()
    if not b64_data:
        sys.stderr.write(f"语音条 #{idx} 转码未返回 base64 音频数据\n")
        return None
    if len(b64_data) > (max_bytes * 4 // 3) + 64:
        sys.stderr.write(f"跳过超限语音条 #{idx} (base64 长度超限)\n")
        return None
    try:
        raw_bytes = base64.b64decode(b64_data, validate=False)
    except Exception as e:
        sys.stderr.write(f"解码语音条 #{idx} base64 失败: {e}\n")
        return None
    if not raw_bytes or len(raw_bytes) > max_bytes:
        sys.stderr.write(f"跳过大小异常或超限的语音条 #{idx} ({len(raw_bytes)} bytes)\n")
        return None

    rec_out_dir = os.path.join(out_dir, f"rec_{idx}")
    os.makedirs(rec_out_dir, mode=0o755, exist_ok=True)
    raw_dest = os.path.join(rec_out_dir, f".raw_voice_{idx}_{os.getpid()}.mp3")
    try:
        with open(raw_dest, "wb") as fw:
            fw.write(raw_bytes)
        sandbox = _load_doc_sandbox()
        ares = sandbox.inspect_and_extract(
            raw_dest,
            rec_out_dir,
            f"voice_{idx}.mp3",
            max_bytes=max_bytes,
            delete_raw=True,
        )
    except Exception as e:
        try:
            if os.path.exists(raw_dest):
                os.unlink(raw_dest)
        except OSError:
            pass
        sys.stderr.write(f"语音条 #{idx} 沙箱校验失败: {e}\n")
        return None

    if ares.get("kind") != "audio" or not ares.get("path"):
        return None
    return {
        "type": "record_audio",
        "kind": "audio",
        "format": str(ares.get("format") or "mp3"),
        "duration_secs": ares.get("duration_secs"),
        "path": str(ares["path"]),
        "bytes": int(ares.get("bytes") or len(raw_bytes)),
        "sandboxed": True,
        "warnings": ares.get("warnings") or [],
    }


def _process_record_segment(
    sdata: Dict[str, Any],
    *,
    message_id: int,
    is_top_level: bool,
    out_dir: str,
    idx: int,
    max_bytes: int,
    allow_audio: bool,
    record_mode: str = "dual",
) -> Optional[Dict[str, Any]]:
    mode = (record_mode or "dual").strip().lower()
    if mode not in ("dual", "native_only", "text_only"):
        mode = "dual"

    audio_item: Optional[Dict[str, Any]] = None
    transcript: Optional[str] = None

    if mode == "native_only":
        if allow_audio:
            audio_item = _fetch_record_audio_sandboxed(sdata, out_dir, idx, max_bytes)
    elif mode == "text_only":
        if is_top_level:
            transcript = _fetch_record_ptt_text(message_id)
    elif allow_audio and is_top_level:
        with ThreadPoolExecutor(max_workers=2) as pool:
            fut_audio = pool.submit(_fetch_record_audio_sandboxed, sdata, out_dir, idx, max_bytes)
            fut_text = pool.submit(_fetch_record_ptt_text, message_id)
            audio_item = fut_audio.result()
            transcript = fut_text.result()
    elif allow_audio:
        audio_item = _fetch_record_audio_sandboxed(sdata, out_dir, idx, max_bytes)
    elif is_top_level:
        transcript = _fetch_record_ptt_text(message_id)

    if audio_item is not None:
        if transcript:
            audio_item["transcript"] = transcript
        return audio_item
    if transcript:
        return {
            "type": "record_text",
            "kind": "text",
            "sandboxed": True,
            "path": None,
            "transcript": transcript,
        }
    return None


def cmd_download(args: argparse.Namespace) -> None:
    segs: List[Any] = []
    get_msg_err: Optional[OneBotApiError] = None
    try:
        res = api_post("/get_msg", {"message_id": args.message_id})
        data = res.get("data") or {}
        segs = data.get("message") or []
    except OneBotApiError as e:
        get_msg_err = e

    max_depth = max(0, int(getattr(args, "depth", 3)))
    images_only = bool(getattr(args, "images_only", False))
    visual_only = bool(getattr(args, "visual_only", False))
    sandbox_files = bool(getattr(args, "sandbox_files", False))
    include_records = bool(getattr(args, "include_records", False))
    record_mode = str(getattr(args, "record_mode", "dual") or "dual").strip().lower()
    if record_mode not in ("dual", "native_only", "text_only"):
        record_mode = "dual"
    delete_raw_video = bool(getattr(args, "delete_raw_video", False))
    max_files = max(0, int(getattr(args, "max_files", 0)))
    max_videos = max(0, int(getattr(args, "max_videos", 0)))
    max_video_bytes = max(0, int(getattr(args, "max_video_bytes", DEFAULT_MAX_VIDEO_BYTES)))
    max_docs = max(0, int(getattr(args, "max_docs", 0)))
    max_doc_bytes = max(1, int(getattr(args, "max_doc_bytes", DEFAULT_MAX_GROUP_FILE_BYTES)))
    max_audios = int(getattr(args, "max_audios", -1))
    extract_video_audio = bool(getattr(args, "extract_video_audio", False))
    max_video_audio_secs = max(0.0, float(getattr(args, "max_video_audio_secs", DEFAULT_MAX_VIDEO_AUDIO_SECS)))
    max_video_audio_bytes = max(0, int(getattr(args, "max_video_audio_bytes", DEFAULT_MAX_VIDEO_AUDIO_BYTES)))
    video_frames = max(1, min(12, int(getattr(args, "video_frames", 9))))

    conn = open_cache_db()
    try:
        media_segs = _collect_downloadable_segments(segs, conn=conn, max_depth=max_depth)
        if (get_msg_err is not None or not media_segs) and getattr(args, "group", None) is not None:
            for item in fetch_essence_messages(int(args.group)):
                if int(item.get("message_id") or 0) == args.message_id:
                    segs = item.get("content") or []
                    get_msg_err = None
                    media_segs = _collect_downloadable_segments(segs, conn=conn, max_depth=max_depth)
                    break

        if get_msg_err is not None:
            raise get_msg_err

        top_level_record_ids = {
            id(s) for s in segs if isinstance(s, dict) and str(s.get("type") or "") == "record"
        }

        out_dir = args.out or f"/tmp/qqcli-media/{args.message_id}"
        os.makedirs(out_dir, exist_ok=True)

        downloaded: List[Dict[str, Any]] = []
        videos_done = 0
        docs_done = 0
        audios_done = 0
        # QQ media CDNs (multimedia.nt.qq.com.cn / qpic.cn) are domestic; bypass HTTP(S)_PROXY
        # so large original images/videos are not throttled through an overseas proxy node.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for idx, seg in enumerate(media_segs):
            if max_files > 0 and len(downloaded) >= max_files:
                break
            stype = str(seg.get("type") or "")
            if images_only and stype != "image":
                continue
            if visual_only:
                allowed = ["image", "video"]
                if sandbox_files:
                    allowed.extend(["file", "record"])
                elif include_records:
                    allowed.append("record")
                if stype not in allowed:
                    continue
            if stype == "video" and max_videos > 0 and videos_done >= max_videos:
                continue
            sdata = seg.get("data") if isinstance(seg.get("data"), dict) else {}
            if stype == "record":
                allow_audio = record_mode != "text_only" and (max_audios < 0 or audios_done < max_audios)
                if record_mode != "text_only" and not allow_audio:
                    if record_mode == "native_only":
                        sys.stderr.write(
                            f"语音条 #{idx} 超出本轮音频上限（最多 {max_audios} 个音频），已跳过\n"
                        )
                    else:
                        sys.stderr.write(
                            f"语音条 #{idx} 超出本轮音频上限（最多 {max_audios} 个音频），仅尝试拉取官方转文字\n"
                        )
                rec_item = _process_record_segment(
                    sdata,
                    message_id=args.message_id,
                    is_top_level=(id(seg) in top_level_record_ids),
                    out_dir=out_dir,
                    idx=idx,
                    max_bytes=max_doc_bytes,
                    allow_audio=allow_audio,
                    record_mode=record_mode,
                )
                if rec_item is not None:
                    downloaded.append(rec_item)
                    if rec_item.get("type") == "record_audio":
                        audios_done += 1
                continue
            if stype == "file" and sandbox_files:
                if max_docs > 0 and docs_done >= max_docs:
                    continue
                fname = str(sdata.get("name") or sdata.get("file") or "").strip()
                fname = os.path.basename(fname) if fname else f"file_{idx}"
                sandbox = _load_doc_sandbox()
                supported, ext, cat = sandbox.classify_extension(fname)
                if not supported:
                    sys.stderr.write(
                        f"跳过不支持安全解析的文件 #{idx} ({fname}，支持 PDF / Office 文档 / 常见纯文本代码 / 常见图片 / 常见音频)\n"
                    )
                    continue
                if cat == "audio" and max_audios >= 0 and audios_done >= max_audios:
                    sys.stderr.write(
                        f"跳过超出本轮音频上限的附件 #{idx} ({fname}，最多 {max_audios} 个音频)\n"
                    )
                    continue
                declared_size = 0
                for size_key in ("file_size", "size"):
                    raw_sz = sdata.get(size_key)
                    if raw_sz is not None:
                        try:
                            declared_size = max(declared_size, int(raw_sz))
                        except (TypeError, ValueError):
                            pass
                if declared_size > max_doc_bytes:
                    sys.stderr.write(
                        f"跳过超限文件 #{idx} ({fname}，{_human_bytes(declared_size)} > {_human_bytes(max_doc_bytes)})\n"
                    )
                    continue
                url = str(sdata.get("url") or "").strip()
                if not url:
                    file_ref = sdata.get("file_id") or sdata.get("id") or sdata.get("file")
                    if file_ref:
                        try:
                            fres = api_post("/get_file", {"file": str(file_ref)})
                            url = str((fres.get("data") or {}).get("url") or "").strip()
                        except OneBotApiError:
                            pass
                if not url or not _is_safe_media_url(url):
                    sys.stderr.write(f"跳过无有效安全下载链接的文件 #{idx} ({fname})\n")
                    continue
                doc_out_dir = os.path.join(out_dir, f"doc_{idx}")
                os.makedirs(doc_out_dir, mode=0o755, exist_ok=True)
                safe_stem = sandbox.sanitize_stem(fname)
                raw_dest = os.path.join(doc_out_dir, f".raw_{safe_stem}_{os.getpid()}{ext}")
                req = urllib.request.Request(url, headers={"User-Agent": "qqcli/1.0"})
                try:
                    written = _stream_download_with_limit(
                        opener, req, raw_dest, timeout=60.0, max_bytes=max_doc_bytes
                    )
                except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
                    try:
                        if os.path.exists(raw_dest):
                            os.unlink(raw_dest)
                    except OSError:
                        pass
                    sys.stderr.write(f"下载文件 #{idx} ({fname}) 失败: {e}\n")
                    continue
                try:
                    res = sandbox.inspect_and_extract(
                        raw_dest,
                        doc_out_dir,
                        fname,
                        max_bytes=max_doc_bytes,
                        keep_pdf_if_safe=True,
                        delete_raw=True,
                    )
                except Exception as e:
                    sys.stderr.write(f"沙箱解析文件 #{idx} ({fname}) 失败: {e}\n")
                    continue
                if res.get("kind") == "image" and res.get("path"):
                    item = {
                        "type": "file_image",
                        "file_name": fname,
                        "kind": "image",
                        "path": res["path"],
                        "bytes": int(res.get("bytes") or 0),
                        "downloaded_bytes": written,
                        "sandboxed": True,
                        "warnings": res.get("warnings") or [],
                    }
                elif res.get("kind") == "audio" and res.get("path"):
                    item = {
                        "type": "file_audio",
                        "file_name": fname,
                        "kind": "audio",
                        "format": str(res.get("format") or ext.lstrip(".")),
                        "duration_secs": res.get("duration_secs"),
                        "path": res["path"],
                        "bytes": int(res.get("bytes") or 0),
                        "downloaded_bytes": written,
                        "sandboxed": True,
                        "warnings": res.get("warnings") or [],
                    }
                    audios_done += 1
                else:
                    item = {
                        "type": "file",
                        "file_name": fname,
                        "kind": str(res.get("kind") or "doc"),
                        "sandboxed": True,
                        "path": res.get("text_path") or res.get("pdf_path") or "",
                        "text_path": res.get("text_path"),
                        "pdf_path": res.get("pdf_path"),
                        "chars": int(res.get("chars") or 0),
                        "pages": res.get("pages"),
                        "sheets": res.get("sheets"),
                        "slides": res.get("slides"),
                        "likely_scanned": bool(res.get("likely_scanned")),
                        "downloaded_bytes": written,
                        "warnings": res.get("warnings") or [],
                    }
                downloaded.append(item)
                docs_done += 1
                continue
            url = str(sdata.get("url") or "").strip()
            if not url and stype == "image" and sdata.get("file"):
                try:
                    img_res = api_post("/get_image", {"file": sdata["file"]})
                    url = str((img_res.get("data") or {}).get("url") or "").strip()
                except OneBotApiError:
                    pass
            if not url and stype == "video" and sdata.get("file"):
                try:
                    vid_res = api_post("/get_file", {"file": sdata["file"]})
                    url = str((vid_res.get("data") or {}).get("url") or "").strip()
                except OneBotApiError:
                    pass
            if not url or not _is_safe_media_url(url):
                continue
            fname = str(sdata.get("name") or sdata.get("file") or "").strip()
            fname = os.path.basename(fname) if fname else f"{stype}_{idx}{_guess_ext(url, stype)}"
            if "." not in fname:
                fname += _guess_ext(url, stype)
            dest = os.path.join(out_dir, f"{idx}_{fname}")
            req = urllib.request.Request(url, headers={"User-Agent": "qqcli/1.0"})
            byte_limit = max_video_bytes if stype == "video" else 0
            try:
                _stream_download_with_limit(opener, req, dest, timeout=60.0, max_bytes=byte_limit)
            except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
                try:
                    if os.path.exists(dest):
                        os.unlink(dest)
                except OSError:
                    pass
                sys.stderr.write(f"下载媒体 #{idx} 失败: {e}\n")
                continue
            item: Dict[str, Any] = {"type": stype, "path": dest, "url": url}
            if stype == "image":
                anim = _maybe_extract_anim_frames(dest)
                if anim:
                    item["animated"] = True
                    item["frame_count"] = int(anim.get("frame_count") or 0)
                    item["sampled_frames"] = len(anim.get("sampled_indices") or [])
                    item["frames_path"] = str(anim["grid_path"])
            elif stype == "video":
                want_audio = extract_video_audio and (max_audios < 0 or audios_done < max_audios)
                raw_audio_out: Optional[str] = None
                if want_audio:
                    vp = Path(dest)
                    raw_audio_out = str(vp.with_name(f".raw_{vp.stem[:48]}_video_audio_{os.getpid()}.m4a"))
                    vinfo = _maybe_extract_video_frames(
                        dest,
                        max_frames=video_frames,
                        audio_out=raw_audio_out,
                        max_audio_secs=max_video_audio_secs,
                        max_audio_bytes=max_video_audio_bytes,
                    )
                else:
                    vinfo = _maybe_extract_video_frames(dest, max_frames=video_frames)
                if vinfo:
                    item["video_sliced"] = True
                    item["frames_path"] = str(vinfo["grid_path"])
                    item["sampled_frames"] = int(vinfo.get("sampled_frames") or 0)
                    item["duration_secs"] = float(vinfo.get("duration_secs") or 0.0)
                    item["width"] = int(vinfo.get("width") or 0)
                    item["height"] = int(vinfo.get("height") or 0)
                    item["has_audio"] = bool(vinfo.get("has_audio"))
                    if vinfo.get("audio_skipped_reason"):
                        item["audio_skipped_reason"] = str(vinfo["audio_skipped_reason"])
                    extracted_audio = str(vinfo.get("audio_path") or "")
                    if want_audio and extracted_audio and os.path.isfile(extracted_audio):
                        try:
                            sandbox = _load_doc_sandbox()
                            audio_display_name = f"{Path(dest).stem[:48]}_video_audio.m4a"
                            ares = sandbox.inspect_and_extract(
                                extracted_audio,
                                out_dir,
                                audio_display_name,
                                max_bytes=max_video_audio_bytes,
                                delete_raw=True,
                            )
                            if ares.get("kind") == "audio" and ares.get("path"):
                                item["audio_path"] = str(ares["path"])
                                item["audio_format"] = str(ares.get("format") or "m4a")
                                item["audio_duration_secs"] = (
                                    ares.get("duration_secs")
                                    if ares.get("duration_secs") is not None
                                    else vinfo.get("audio_duration_secs")
                                )
                                item["audio_bytes"] = int(ares.get("bytes") or 0)
                                item["audio_sandboxed"] = True
                                audios_done += 1
                        except Exception as e:
                            item["audio_skipped_reason"] = f"sandbox_failed: {e}"
                            sys.stderr.write(f"视频 #{idx} 音轨沙箱校验失败: {e}\n")
                if raw_audio_out and os.path.exists(raw_audio_out):
                    try:
                        os.unlink(raw_audio_out)
                    except OSError:
                        pass
                if delete_raw_video:
                    try:
                        if os.path.exists(dest):
                            os.unlink(dest)
                    except OSError:
                        pass
                    if not vinfo:
                        sys.stderr.write(f"视频 #{idx} 切片失败，已删除原视频\n")
                        continue
                    item["raw_deleted"] = True
                    item["path"] = item["frames_path"]
                videos_done += 1
            downloaded.append(item)
    finally:
        conn.close()

    if args.json:
        print(json.dumps(downloaded, ensure_ascii=False, indent=2))
        return
    if not downloaded:
        print(f"消息 #{args.message_id} 中没有可下载的媒体 URL。")
        return
    for item in downloaded:
        if item.get("animated") and item.get("frames_path"):
            print(
                f"{item['type']} | {item['frames_path']} "
                f"(动图共{item['frame_count']}帧，已自动按时间序抽{item['sampled_frames']}帧拼图，直接 read_file 查看即可)"
            )
        elif item.get("video_sliced") and item.get("frames_path"):
            dur = float(item.get("duration_secs") or 0.0)
            sampled = int(item.get("sampled_frames") or 0)
            print(
                f"{item['type']} | {item['frames_path']} "
                f"(视频时长约{dur:.1f}秒，已自动按时间序抽{sampled}帧拼图，直接 read_file 查看即可)"
            )
            if item.get("audio_path"):
                afmt = item.get("audio_format") or "m4a"
                adur = item.get("audio_duration_secs")
                adur_str = f"，时长约{_fmt_audio_duration(adur)}" if adur else ""
                print(
                    f"video_audio | {item['audio_path']} "
                    f"(视频音轨，格式={afmt}{adur_str}，已通过隔离沙箱安全校验，直接 read_file 收听即可)"
                )
        elif item.get("type") == "file" and item.get("sandboxed"):
            fname = item.get("file_name") or "文档"
            meta = f"格式={item.get('kind')}，约{item.get('chars', 0)}字"
            if item.get("pages") is not None:
                meta += f"，共{item['pages']}页"
            if item.get("text_path"):
                print(
                    f"file | {item['text_path']} "
                    f"(文档「{fname}」隔离沙箱提取文本，{meta}，直接 read_file 查看即可)"
                )
            if item.get("pdf_path"):
                hint = (
                    "文本极少疑似扫描件，建议直接 read_file 查看此原 PDF"
                    if item.get("likely_scanned")
                    else "如需查看图表/排版也可直接 read_file 查看此安全校验后的 PDF"
                )
                print(f"pdf | {item['pdf_path']} ({hint})")
        elif item.get("type") == "file_image" and item.get("path"):
            fname = item.get("file_name") or "图片文件"
            print(f"file_image | {item['path']} (文档图片「{fname}」，已通过安全魔数校验，直接 read_file 查看即可)")
        elif item.get("type") == "file_audio" and item.get("path"):
            fname = item.get("file_name") or "音频文件"
            fmt = item.get("format") or "audio"
            dur = item.get("duration_secs")
            dur_str = f"，时长约{_fmt_audio_duration(dur)}" if dur else ""
            print(
                f"file_audio | {item['path']} (音频文件「{fname}」，格式={fmt}{dur_str}，已通过隔离沙箱安全校验，直接 read_file 收听即可)"
            )
        elif item.get("type") == "record_audio" and item.get("path"):
            fmt = item.get("format") or "mp3"
            dur = item.get("duration_secs")
            dur_str = f"，时长约{_fmt_audio_duration(dur)}" if dur else ""
            print(
                f"record_audio | {item['path']} (QQ语音条，格式={fmt}{dur_str}，已通过隔离沙箱安全校验，直接 read_file 收听即可)"
            )
            if item.get("transcript"):
                print(f"  QQ官方语音转文字参考: {item['transcript']}")
        elif item.get("type") == "record_text" and item.get("transcript"):
            print(f"record_text | QQ官方语音转文字参考: {item['transcript']}")
        else:
            print(f"{item['type']} | {item['path']}")


def _load_doc_sandbox():
    core_scripts_dir = str(Path(__file__).resolve().parents[2] / "core")
    if core_scripts_dir not in sys.path:
        sys.path.insert(0, core_scripts_dir)
    import doc_sandbox  # type: ignore

    return doc_sandbox


def _human_bytes(n: int) -> str:
    val = float(max(0, n))
    for unit in ("B", "KB", "MB", "GB"):
        if val < 1024.0 or unit == "GB":
            return f"{int(val)} B" if unit == "B" else f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{n} B"


def _fmt_audio_duration(secs: Any) -> str:
    try:
        val = float(secs)
    except (TypeError, ValueError):
        return ""
    if val <= 0:
        return ""
    total = int(round(val))
    mins, rem = divmod(total, 60)
    if mins > 0:
        return f"{mins}分{rem:02d}秒"
    return f"{val:.1f}秒"


def _normalize_group_file(
    raw: Dict[str, Any],
    folder_id: str,
    folder_path: str,
    max_bytes: int = DEFAULT_MAX_GROUP_FILE_BYTES,
) -> Dict[str, Any]:
    sandbox = _load_doc_sandbox()
    fname = str(raw.get("file_name") or "").strip()
    fsize = int(raw.get("file_size") or 0)
    supported, ext, category = sandbox.classify_extension(fname)
    display_path = f"{folder_path}/{fname}" if folder_path else fname
    return {
        "group_id": int(raw.get("group_id") or 0),
        "file_id": str(raw.get("file_id") or "").strip(),
        "busid": int(raw.get("busid") or 102),
        "file_name": fname,
        "folder_id": folder_id,
        "folder_path": folder_path,
        "display_path": display_path,
        "file_size": fsize,
        "upload_time": int(raw.get("upload_time") or 0),
        "modify_time": int(raw.get("modify_time") or raw.get("upload_time") or 0),
        "uploader": int(raw.get("uploader") or 0),
        "uploader_name": str(raw.get("uploader_name") or "").strip(),
        "download_times": int(raw.get("download_times") or 0),
        "ext": ext,
        "category": category,
        "supported": supported,
        "within_limit": 0 < fsize <= max_bytes,
    }


def _fetch_group_files_tree(
    group_id: int,
    *,
    folder_filter: Optional[str] = None,
    recursive: bool = False,
    max_bytes: int = DEFAULT_MAX_GROUP_FILE_BYTES,
    max_folders: int = MAX_GROUP_FOLDERS_SCAN,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Fetch group folders and files via OneBot /get_group_root_files & /get_group_files_by_folder."""
    root_res = api_post("/get_group_root_files", {"group_id": group_id})
    root_data = root_res.get("data") if isinstance(root_res.get("data"), dict) else {}
    root_folders_raw = root_data.get("folders") or []
    root_files_raw = root_data.get("files") or []

    folders: List[Dict[str, Any]] = []
    for rf in root_folders_raw:
        if not isinstance(rf, dict):
            continue
        fid = str(rf.get("folder_id") or "").strip()
        fname = str(rf.get("folder_name") or "").strip()
        if not fid:
            continue
        folders.append(
            {
                "folder_id": fid,
                "folder_name": fname,
                "folder_path": fname,
                "total_file_count": int(rf.get("total_file_count") or 0),
                "creator_name": str(rf.get("create_name") or "").strip(),
                "last_upload_time": int(rf.get("last_upload_time") or 0),
            }
        )

    if folder_filter:
        key = folder_filter.strip()
        key_nol = key.lstrip("/")
        matched_folder: Optional[Dict[str, Any]] = None
        for fol in folders:
            if fol["folder_id"] == key or fol["folder_id"].lstrip("/") == key_nol:
                matched_folder = fol
                break
        if matched_folder is None:
            for fol in folders:
                if fol["folder_name"] == key or fol["folder_name"].lower() == key.lower():
                    matched_folder = fol
                    break
        if matched_folder is None:
            target_fid = key if key.startswith("/") else f"/{key}"
            target_path = key
        else:
            target_fid = matched_folder["folder_id"]
            target_path = matched_folder["folder_path"]

        sub_res = api_post(
            "/get_group_files_by_folder",
            {"group_id": group_id, "folder_id": target_fid},
        )
        sub_data = sub_res.get("data") if isinstance(sub_res.get("data"), dict) else {}
        sub_files = [
            _normalize_group_file(f, target_fid, target_path, max_bytes=max_bytes)
            for f in (sub_data.get("files") or [])
            if isinstance(f, dict) and str(f.get("file_id") or "").strip()
        ]
        sub_folders = [
            {
                "folder_id": str(sf.get("folder_id") or "").strip(),
                "folder_name": str(sf.get("folder_name") or "").strip(),
                "folder_path": f"{target_path}/{str(sf.get('folder_name') or '').strip()}",
                "total_file_count": int(sf.get("total_file_count") or 0),
            }
            for sf in (sub_data.get("folders") or [])
            if isinstance(sf, dict) and str(sf.get("folder_id") or "").strip()
        ]
        return sub_folders, sub_files

    files: List[Dict[str, Any]] = [
        _normalize_group_file(f, "", "", max_bytes=max_bytes)
        for f in root_files_raw
        if isinstance(f, dict) and str(f.get("file_id") or "").strip()
    ]

    if recursive:
        queue: List[Tuple[str, str, int]] = [
            (fol["folder_id"], fol["folder_path"], 1) for fol in folders
        ]
        visited = set()
        scanned = 0
        while queue and scanned < max_folders:
            fid, fpath, depth = queue.pop(0)
            if not fid or fid in visited:
                continue
            visited.add(fid)
            scanned += 1
            try:
                sub_res = api_post(
                    "/get_group_files_by_folder",
                    {"group_id": group_id, "folder_id": fid},
                )
            except OneBotApiError:
                continue
            sub_data = sub_res.get("data") if isinstance(sub_res.get("data"), dict) else {}
            for raw_f in sub_data.get("files") or []:
                if isinstance(raw_f, dict) and str(raw_f.get("file_id") or "").strip():
                    files.append(
                        _normalize_group_file(raw_f, fid, fpath, max_bytes=max_bytes)
                    )
            if depth < 2:
                for raw_sf in sub_data.get("folders") or []:
                    if not isinstance(raw_sf, dict):
                        continue
                    sfid = str(raw_sf.get("folder_id") or "").strip()
                    sfname = str(raw_sf.get("folder_name") or "").strip()
                    if sfid and sfid not in visited:
                        queue.append((sfid, f"{fpath}/{sfname}" if sfname else fpath, depth + 1))

    return folders, files


def _find_group_file(
    group_id: int,
    file_ref: str,
    *,
    folder_filter: Optional[str] = None,
    max_bytes: int = DEFAULT_MAX_GROUP_FILE_BYTES,
) -> Dict[str, Any]:
    ref = (file_ref or "").strip()
    if not ref:
        raise ValueError("file_id 或文件名不能为空")
    ref_nol = ref.lstrip("/")

    def _match_in(items: Sequence[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        for item in items:
            fid = item["file_id"]
            if fid == ref or fid.lstrip("/") == ref_nol:
                return item, []
        exact_path = [i for i in items if i["display_path"] == ref or i["display_path"].lower() == ref.lower()]
        if len(exact_path) == 1:
            return exact_path[0], []
        if len(exact_path) > 1:
            return None, exact_path
        exact_name = [i for i in items if i["file_name"] == ref or i["file_name"].lower() == ref.lower()]
        if len(exact_name) == 1:
            return exact_name[0], []
        if len(exact_name) > 1:
            return None, exact_name
        return None, []

    if folder_filter:
        _, files = _fetch_group_files_tree(group_id, folder_filter=folder_filter, max_bytes=max_bytes)
        hit, ambig = _match_in(files)
    else:
        _, root_files = _fetch_group_files_tree(group_id, recursive=False, max_bytes=max_bytes)
        hit, ambig = _match_in(root_files)
        if hit is None and not ambig:
            _, all_files = _fetch_group_files_tree(group_id, recursive=True, max_bytes=max_bytes)
            hit, ambig = _match_in(all_files)

    if hit is not None:
        return hit
    if ambig:
        hints = "；".join(f"{x['display_path']} (file_id={x['file_id']})" for x in ambig[:5])
        raise ValueError(f"匹配到多个同名群文件，请改用精确 file_id：{hints}")
    raise ValueError(f"在群 {group_id} 中未找到群文件：{ref}")


def cmd_files(args: argparse.Namespace) -> None:
    max_bytes = max(1, int(getattr(args, "max_bytes", DEFAULT_MAX_GROUP_FILE_BYTES)))
    query = (getattr(args, "query", None) or "").strip()
    folder = (getattr(args, "folder", None) or "").strip() or None
    recursive = bool(getattr(args, "all_folders", False) or (query and not folder))
    limit = max(0, int(getattr(args, "limit", 40)))
    order = str(getattr(args, "order", "desc") or "desc")

    folders, files = _fetch_group_files_tree(
        args.group_id,
        folder_filter=folder,
        recursive=recursive,
        max_bytes=max_bytes,
    )

    if query:
        q_low = query.lower()
        files = [
            f for f in files
            if q_low in f["file_name"].lower()
            or q_low in f["folder_path"].lower()
            or q_low in f["uploader_name"].lower()
            or q_low in f["file_id"].lower()
        ]

    if order == "name":
        files.sort(key=lambda x: x["display_path"].lower())
    elif order == "size":
        files.sort(key=lambda x: x["file_size"], reverse=True)
    else:
        files.sort(key=lambda x: (x["modify_time"], x["upload_time"]), reverse=True)

    total_matched = len(files)
    shown = files[:limit] if limit > 0 else files

    if args.json:
        print(
            json.dumps(
                {
                    "group_id": args.group_id,
                    "folder": folder,
                    "query": query or None,
                    "max_bytes": max_bytes,
                    "folders": folders,
                    "total_matched": total_matched,
                    "files": shown,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return

    header = f"[group:{args.group_id} 群文件]"
    if folder:
        header += f" 目录={folder}"
    if query:
        header += f" 关键词={query!r}"
    header += f" 共匹配 {total_matched} 个文件"
    if len(shown) < total_matched:
        header += f"（展示前 {len(shown)} 个）"
    if folders and not query:
        header += f" | 文件夹 {len(folders)} 个"
    print(header)

    if folders and not query:
        print("文件夹列表（可用 --folder \"<文件夹名或folder_id>\" 查看）：")
        for fol in folders:
            print(
                f"  [目录] {fol['folder_name']} ({fol['total_file_count']}个文件) | folder_id={fol['folder_id']}"
            )

    if not shown:
        print("（没有匹配的群文件）")
        return

    for f in shown:
        ts = f["modify_time"] or f["upload_time"]
        tstr = dt.datetime.fromtimestamp(ts).strftime("%Y-%m-%d") if ts > 0 else "未知日期"
        if not f["supported"]:
            tag = "[格式不支持]"
        elif not f["within_limit"]:
            tag = f"[超{max_bytes // (1024 * 1024)}MB]"
        else:
            tag = "[可读]"
        who = f["uploader_name"] or str(f["uploader"])
        print(
            f"- {tag} {f['display_path']} | {_human_bytes(f['file_size'])} | {tstr} | {who} | file_id={f['file_id']}"
        )


def cmd_file_get(args: argparse.Namespace) -> None:
    max_bytes = max(1, int(getattr(args, "max_bytes", DEFAULT_MAX_GROUP_FILE_BYTES)))
    use_sandbox = bool(getattr(args, "sandbox", False))
    folder = (getattr(args, "folder", None) or "").strip() or None
    out_dir = args.out or f"/tmp/qqcli-media/gfiles/{args.group_id}"

    matched = _find_group_file(
        args.group_id,
        args.file_ref,
        folder_filter=folder,
        max_bytes=max_bytes,
    )
    fname = matched["file_name"]
    fsize = matched["file_size"]
    fid = matched["file_id"]
    busid = int(getattr(args, "busid", None) or matched["busid"] or 102)

    if fsize <= 0:
        raise ValueError(f"群文件 {fname} 大小异常 ({fsize} bytes)")
    if fsize > max_bytes:
        raise ValueError(
            f"群文件 {fname} 体积为 {_human_bytes(fsize)}，超过上限 {_human_bytes(max_bytes)}，已拒绝下载"
        )
    if use_sandbox and not matched["supported"]:
        raise ValueError(
            f"群文件 {fname} 格式（{matched['ext'] or '无扩展名'}）不在安全可读白名单内（支持 PDF / Office 文档 docx·xlsx·pptx·doc·rtf·odt·epub / 常见文本与代码 / 常见图片 / 常见音频 mp3·m4a·wav·ogg·flac·aac·opus）"
        )

    url_res = api_post(
        "/get_group_file_url",
        {"group_id": args.group_id, "file_id": fid, "busid": busid},
    )
    url = str((url_res.get("data") or {}).get("url") or "").strip()
    if not url or not _is_safe_media_url(url):
        raise OneBotApiError(f"获取群文件下载链接失败或链接不安全: {fname}")

    os.makedirs(out_dir, mode=0o755, exist_ok=True)
    sandbox = _load_doc_sandbox()
    safe_stem = sandbox.sanitize_stem(fname)
    ext = matched["ext"] or ""
    raw_dest = os.path.join(out_dir, f".raw_{safe_stem}_{os.getpid()}{ext}")

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(url, headers={"User-Agent": "qqcli/1.0"})
    try:
        written = _stream_download_with_limit(
            opener, req, raw_dest, timeout=60.0, max_bytes=max_bytes
        )
    except Exception:
        try:
            if os.path.exists(raw_dest):
                os.unlink(raw_dest)
        except OSError:
            pass
        raise

    if use_sandbox:
        res = sandbox.inspect_and_extract(
            raw_dest,
            out_dir,
            fname,
            max_bytes=max_bytes,
            keep_pdf_if_safe=not bool(getattr(args, "no_keep_pdf", False)),
            delete_raw=True,
        )
        res["file_id"] = fid
        res["file_name"] = fname
        res["display_path"] = matched["display_path"]
        res["downloaded_bytes"] = written
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return
        if res.get("kind") == "image" and res.get("path"):
            print(f"{res['path']} (群文件图片，已通过魔数安全校验，对话结束后自动删除，请用 read_file 查看)")
            return
        if res.get("kind") == "audio" and res.get("path"):
            fmt = res.get("format") or "audio"
            dur = _fmt_audio_duration(res.get("duration_secs"))
            dur_part = f"，时长约{dur}" if dur else ""
            print(
                f"{res['path']} (群文件音频「{matched['display_path']}」，格式={fmt}{dur_part}，已通过隔离沙箱安全校验，对话结束后自动删除，请用 read_file 直接收听)"
            )
            return
        if res.get("text_path"):
            meta = f"格式={res.get('kind')}，约{res.get('chars', 0)}字"
            if res.get("pages") is not None:
                meta += f"，共{res['pages']}页"
            print(f"{res['text_path']} (群文件「{matched['display_path']}」隔离沙箱提取文本，{meta}，对话结束后自动删除，请用 read_file 查看)")
        if res.get("pdf_path"):
            hint = "文本极少疑似扫描件，建议直接 read_file 查看此原 PDF" if res.get("likely_scanned") else "如需查看图表/排版也可直接 read_file 查看此安全校验后的 PDF"
            print(f"{res['pdf_path']} ({hint})")
        return

    final_dest = os.path.join(out_dir, f"{safe_stem}{ext}")
    os.replace(raw_dest, final_dest)
    out_obj = {
        "ok": True,
        "file_id": fid,
        "file_name": fname,
        "display_path": matched["display_path"],
        "path": final_dest,
        "bytes": written,
    }
    if args.json:
        print(json.dumps(out_obj, ensure_ascii=False, indent=2))
    else:
        print(f"{final_dest} ({_human_bytes(written)})")


def cmd_cache_status(args: argparse.Namespace) -> None:
    db_path = get_cache_db_path()
    conn = open_cache_db(db_path)
    try:
        total_row = conn.execute("SELECT COUNT(*) AS cnt FROM messages").fetchone()
        fwd_row = conn.execute("SELECT COUNT(*) AS cnt FROM forward_cache").fetchone()
        states = conn.execute(
            """
            SELECT s.*, COUNT(m.message_id) AS cached_count
            FROM sync_state s
            LEFT JOIN messages m ON m.chat_type = s.chat_type AND m.chat_id = s.chat_id
            GROUP BY s.chat_type, s.chat_id
            ORDER BY s.last_sync_at DESC
            """
        ).fetchall()
        size_bytes = os.path.getsize(db_path) if os.path.exists(db_path) else 0
        if args.json:
            print(
                json.dumps(
                    {
                        "db_path": db_path,
                        "size_bytes": size_bytes,
                        "total_messages": int(total_row["cnt"]),
                        "forward_cache_count": int(fwd_row["cnt"]),
                        "sessions": [dict(s) for s in states],
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return

        print(
            f"Cache DB: {db_path} ({size_bytes / 1024:.1f} KB) | 总消息: {total_row['cnt']} | 合并转发缓存: {fwd_row['cnt']}"
        )
        for s in states:
            ot = fmt_ts(int(s["oldest_time"]), include_year=True) if s["oldest_time"] else "-"
            nt = fmt_ts(int(s["newest_time"]), include_year=True) if s["newest_time"] else "-"
            ls = fmt_ts(int(s["last_sync_at"]), include_year=True) if s["last_sync_at"] else "-"
            print(
                f"  {s['chat_type']}:{s['chat_id']} | 条数={s['cached_count']} | {ot} ~ {nt} | 到顶={bool(s['reached_oldest'])} | 上次同步={ls}"
            )
    finally:
        conn.close()


def cmd_cache_sync(args: argparse.Namespace) -> None:
    since_ts = parse_time_spec(args.since)
    conn = open_cache_db()
    try:
        targets: List[Tuple[str, int]] = []
        if args.all_groups:
            res = api_post("/get_group_list", {})
            for g in res.get("data") or []:
                targets.append(("group", int(g["group_id"])))
        else:
            targets.append(_resolve_chat_target(args))

        for ct, cid in targets:
            info = sync_chat_history(
                conn,
                ct,
                cid,
                need_count=args.limit if since_ts is None else None,
                since_ts=since_ts,
                page_size=args.page_size,
                max_pages=args.max_pages,
                delay_secs=args.delay,
                cache_only=False,
                force_refresh=True,
            )
            print(
                f"同步 [{ct}:{cid}] 完成: api_calls={info['api_calls']}, fetched={info['fetched_messages']}, reached_oldest={info['reached_oldest']}"
            )
    finally:
        conn.close()


def cmd_cache_clear(args: argparse.Namespace) -> None:
    conn = open_cache_db()
    try:
        if args.group or args.user:
            ct, cid = _resolve_chat_target(args)
            rows = conn.execute(
                "SELECT rowid FROM messages WHERE chat_type=? AND chat_id=?",
                (ct, cid),
            ).fetchall()
            for r in rows:
                conn.execute("DELETE FROM messages_fts WHERE rowid=?", (r["rowid"],))
            conn.execute("DELETE FROM messages WHERE chat_type=? AND chat_id=?", (ct, cid))
            conn.execute("DELETE FROM sync_state WHERE chat_type=? AND chat_id=?", (ct, cid))
            conn.commit()
            print(f"已清空 [{ct}:{cid}] 缓存（{len(rows)} 条）。")
        else:
            conn.execute("DELETE FROM messages_fts")
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM sync_state")
            conn.execute("DELETE FROM forward_cache")
            conn.commit()
            print("已清空全部 QQ 消息缓存。")
    finally:
        conn.close()


def resolve_emoji_like_id(raw: str, *, allow_raw_numeric: bool = False) -> Tuple[str, str]:
    resolved = qq_reactions.resolve_reaction(raw, allow_raw_numeric=allow_raw_numeric)
    return resolved.emoji_id, resolved.label


def cmd_react(args: argparse.Namespace) -> None:
    if getattr(args, "list", False):
        print(
            qq_reactions.format_reaction_catalog(
                pack=getattr(args, "pack", "all") or "all",
                query=getattr(args, "query", None),
                as_json=bool(args.json),
            )
        )
        return

    if args.message_id is None or not args.emoji:
        raise ValueError(
            "请提供 <message_id> 和 <emoji>（或加 --list 查看全部可贴表情对照表）"
        )

    is_set = not args.unset
    resolved = qq_reactions.resolve_reaction(args.emoji, allow_raw_numeric=args.unset)
    res = call_onebot(
        "/set_msg_emoji_like",
        {
            "message_id": args.message_id,
            "emoji_id": resolved.emoji_id,
            "set": is_set,
        },
    )
    ok = isinstance(res, dict) and res.get("status") == "ok" and res.get("retcode") in (0, None)
    if not ok:
        err_msg = ""
        if isinstance(res, dict):
            err_msg = str(res.get("wording") or res.get("message") or res.get("retcode") or res)
        else:
            err_msg = str(res)
        if args.json:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "message_id": args.message_id,
                        "emoji_id": resolved.emoji_id,
                        "label": resolved.label,
                        "name": resolved.name,
                        "pack": resolved.pack,
                        "note": resolved.note,
                        "fallback_from": resolved.fallback_from,
                        "fallback_note": resolved.fallback_note,
                        "set": is_set,
                        "error": err_msg,
                        "response": res,
                    },
                    ensure_ascii=False,
                )
            )
            sys.exit(1)
        raise OneBotApiError(f"贴表情失败（消息 #{args.message_id}, {resolved.label}）：{err_msg}")

    if args.json:
        print(
            json.dumps(
                {
                    "ok": True,
                    "message_id": args.message_id,
                    "emoji_id": resolved.emoji_id,
                    "label": resolved.label,
                    "name": resolved.name,
                    "pack": resolved.pack,
                    "note": resolved.note,
                    "fallback_from": resolved.fallback_from,
                    "fallback_note": resolved.fallback_note,
                    "set": is_set,
                    "response": res,
                },
                ensure_ascii=False,
            )
        )
        return
    fb_suffix = ""
    if resolved.fallback_from:
        reason = f"：{resolved.fallback_note}" if resolved.fallback_note else ""
        fb_suffix = f"（由 {resolved.fallback_from} 自动降挡{reason}）"
    if is_set:
        print(f"已给消息 #{args.message_id} 贴上表情 {resolved.label}{fb_suffix}")
    else:
        print(f"已取消消息 #{args.message_id} 的表情 {resolved.label}{fb_suffix}")


def cmd_send_group(args: argparse.Namespace) -> None:
    segs = build_segments(args.message, allow_at=True)
    if args.reply is not None:
        segs = [{"type": "reply", "data": {"id": str(args.reply)}}] + segs
    res = call_onebot("/send_group_msg", {"group_id": args.group_id, "message": segs})
    print(json.dumps(res, ensure_ascii=False))


def cmd_send_private(args: argparse.Namespace) -> None:
    segs = build_segments(args.message, allow_at=False)
    if args.reply is not None:
        segs = [{"type": "reply", "data": {"id": str(args.reply)}}] + segs
    res = call_onebot("/send_private_msg", {"user_id": args.user_id, "message": segs})
    print(json.dumps(res, ensure_ascii=False))


def cmd_approve_friend(args: argparse.Namespace) -> None:
    res = call_onebot(
        "/set_friend_add_request",
        {"flag": args.flag, "approve": not args.reject, "remark": args.remark or ""},
    )
    print(json.dumps(res, ensure_ascii=False))


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        if val is None or isinstance(val, bool):
            return default
        return int(val)
    except (TypeError, ValueError):
        return default


def _lookup_cached_qq_label(
    conn: Optional[sqlite3.Connection],
    chat_type: str,
    chat_id: int,
    qq_id: int,
) -> str:
    if qq_id <= 0:
        return ""
    if conn is not None:
        row = conn.execute(
            """
            SELECT sender_name FROM messages
            WHERE chat_type=? AND chat_id=? AND sender_id=? AND message_id > ? AND sender_name != ''
            ORDER BY msg_time DESC LIMIT 1
            """,
            (chat_type, chat_id, qq_id, GRAY_TIP_ID_THRESHOLD),
        ).fetchone()
        if row:
            name = str(row["sender_name"] or "").strip()
            if name and name != str(qq_id):
                return f"{name}({qq_id})"
    return str(qq_id)


def _render_raw_info_gray_tip(
    raw_info: Any,
    conn: Optional[sqlite3.Connection],
    chat_type: str,
    chat_id: int,
    qq_fallbacks: Sequence[int],
) -> Tuple[str, bool]:
    """Render OneBot/NapCat/SnowLuma raw_info array into readable gray-tip text.

    Returns (rendered_text, has_text_segment).
    """
    if not isinstance(raw_info, list) or not raw_info:
        return "", False
    parts: List[str] = []
    has_text_seg = False
    qq_idx = 0
    for item in raw_info:
        if not isinstance(item, dict):
            continue
        itype = str(item.get("type") or "").strip().lower()
        if itype == "qq":
            nm = str(item.get("nm") or "").strip()
            uin = _safe_int(item.get("uin") or item.get("qq"))
            if uin <= 0 and qq_idx < len(qq_fallbacks):
                uin = _safe_int(qq_fallbacks[qq_idx])
            qq_idx += 1
            if nm:
                parts.append(f"{nm}({uin})" if uin > 0 and nm != str(uin) else nm)
            elif uin > 0:
                parts.append(_lookup_cached_qq_label(conn, chat_type, chat_id, uin))
        elif itype == "nor" or "txt" in item:
            txt = str(item.get("txt") or "")
            if txt.strip():
                has_text_seg = True
            parts.append(txt)
        elif itype in ("text", "url") and "text" in item:
            txt = str(item.get("text") or "")
            if txt.strip():
                has_text_seg = True
            parts.append(txt)
    joined = re.sub(r"[ \t]+", " ", "".join(parts)).strip()
    return joined, has_text_seg


def parse_gray_tip_notice(
    event: Dict[str, Any],
    conn: Optional[sqlite3.Connection] = None,
) -> Optional[Dict[str, Any]]:
    """Parse a OneBot/SnowLuma/NapCat gray-tip notice event into a cacheable record."""
    if not isinstance(event, dict):
        return None
    notice_type = str(event.get("notice_type") or "").strip().lower()
    sub_type = str(event.get("sub_type") or "").strip().lower()
    if notice_type != "notify" and notice_type != "gray_tip":
        return None
    if sub_type == "input_status":
        return None
    supported_sub_types = {"poke", "title", "honor", "lucky_king", "gray_tip"}
    has_raw_info = isinstance(event.get("raw_info"), list) and len(event.get("raw_info") or []) > 0
    if notice_type == "notify" and sub_type not in supported_sub_types and not has_raw_info:
        return None

    self_id = _safe_int(event.get("self_id"))
    group_id = _safe_int(event.get("group_id"))
    user_id = _safe_int(event.get("user_id"))
    sender_id = _safe_int(event.get("sender_id"))
    target_id = _safe_int(event.get("target_id"))

    if group_id > 0:
        chat_type = "group"
        chat_id = group_id
        actor_id = user_id or sender_id
    else:
        chat_type = "private"
        actor_id = sender_id or user_id
        peer_candidates = [user_id, sender_id, target_id]
        chat_id = next((c for c in peer_candidates if c > 0 and c != self_id), 0)
        if chat_id <= 0:
            chat_id = next((c for c in peer_candidates if c > 0), 0)
        if chat_id <= 0:
            return None

    msg_time = _safe_int(event.get("time")) or int(time.time())
    qq_fallbacks = [actor_id, target_id] if actor_id > 0 or target_id > 0 else []
    text_content = ""

    raw_text, has_text_seg = _render_raw_info_gray_tip(
        event.get("raw_info"), conn, chat_type, chat_id, qq_fallbacks
    )
    if raw_text and has_text_seg:
        text_content = raw_text
    elif sub_type == "poke":
        actor_lbl = _lookup_cached_qq_label(conn, chat_type, chat_id, actor_id) or "有人"
        target_lbl = _lookup_cached_qq_label(conn, chat_type, chat_id, target_id) or "某人"
        action = str(event.get("action") or "").strip() or "戳了戳"
        suffix = str(event.get("suffix") or "").strip()
        if suffix:
            sep = "" if suffix[0] in ("的", "，", ",", "。", ".", "！", "!", "？", "?", "、", "：", ":") else " "
            text_content = f"{actor_lbl} {action} {target_lbl}{sep}{suffix}"
        else:
            text_content = f"{actor_lbl} {action} {target_lbl}"
    elif sub_type == "title":
        uid = user_id or target_id
        who = _lookup_cached_qq_label(conn, chat_type, chat_id, uid) or "成员"
        title = str(event.get("title") or "").strip()
        text_content = f"{who} 获得群头衔「{title}」" if title else f"{who} 的群头衔已变更"
    elif sub_type == "honor":
        uid = user_id or target_id
        who = _lookup_cached_qq_label(conn, chat_type, chat_id, uid) or "成员"
        honor_map = {"talkative": "龙王", "performer": "群聊之火", "emotion": "快乐源泉"}
        honor = str(event.get("honor_type") or "").strip()
        honor_zh = honor_map.get(honor, honor or "群荣誉")
        text_content = f"{who} 获得群荣誉「{honor_zh}」"
    elif sub_type == "lucky_king":
        uid = target_id or user_id
        who = _lookup_cached_qq_label(conn, chat_type, chat_id, uid) or "成员"
        text_content = f"{who} 成为红包运气王"
    else:
        for key in ("text", "content", "raw_message"):
            v = str(event.get(key) or "").strip()
            if v:
                text_content = v
                break

    text_content = text_content.strip()
    if not text_content:
        return None

    canonical = json.dumps(
        {
            "chat_type": chat_type,
            "chat_id": chat_id,
            "notice_type": notice_type,
            "sub_type": sub_type,
            "time": msg_time,
            "actor_id": actor_id,
            "target_id": target_id,
            "text": text_content,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    sub_hash = int.from_bytes(hashlib.sha1(canonical.encode("utf-8")).digest()[:4], "big") % 1_000_000
    synthetic_id = -(msg_time * 1_000_000 + sub_hash)

    return {
        "chat_type": chat_type,
        "chat_id": chat_id,
        "message_id": synthetic_id,
        "msg_time": msg_time,
        "sender_id": actor_id,
        "sender_name": "[灰字]",
        "text_content": text_content,
        "raw_obj": {
            "post_type": "notice",
            "synthetic_gray_tip": True,
            "notice_type": notice_type,
            "sub_type": sub_type,
            "time": msg_time,
            "message_id": synthetic_id,
            "user_id": actor_id,
            "target_id": target_id,
            "sender": {"user_id": actor_id, "nickname": "[灰字]"},
            "message": [{"type": "text", "data": {"text": text_content}}],
            "raw_message": text_content,
            "raw_event": event,
        },
    }


def record_gray_tip_notice(
    conn: sqlite3.Connection,
    event: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    rec = parse_gray_tip_notice(event, conn=conn)
    if rec is None:
        return None
    now = int(time.time())
    chat_type = rec["chat_type"]
    chat_id = rec["chat_id"]
    mid = rec["message_id"]
    mtime = rec["msg_time"]
    sender_id = rec["sender_id"]
    sender_name = rec["sender_name"]
    text_content = rec["text_content"]
    raw_json = json.dumps(rec["raw_obj"], ensure_ascii=False)

    existing = conn.execute(
        "SELECT rowid, sender_name, text_content FROM messages WHERE chat_type=? AND chat_id=? AND message_id=?",
        (chat_type, chat_id, mid),
    ).fetchone()
    if existing is not None:
        return rec

    row_max = conn.execute(
        "SELECT MAX(order_hint) AS m FROM messages WHERE chat_type=? AND chat_id=? AND msg_time=?",
        (chat_type, chat_id, mtime),
    ).fetchone()
    order_hint = (int(row_max["m"]) + 1) if (row_max and row_max["m"] is not None) else 0

    cur = conn.execute(
        """
        INSERT INTO messages (
            chat_type, chat_id, message_id, message_seq, msg_time,
            order_hint, sender_id, sender_name, text_content,
            has_media, raw_json, cached_at
        ) VALUES (?, ?, ?, -1, ?, ?, ?, ?, ?, 0, ?, ?)
        """,
        (
            chat_type,
            chat_id,
            mid,
            mtime,
            order_hint,
            sender_id,
            sender_name,
            text_content,
            raw_json,
            now,
        ),
    )
    conn.execute(
        """
        INSERT INTO messages_fts (rowid, chat_type, chat_id, message_id, sender_name, text_content)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (cur.lastrowid, chat_type, chat_id, mid, sender_name, text_content),
    )
    conn.commit()
    return rec


def cmd_record_notice(args: argparse.Namespace) -> None:
    raw = sys.stdin.read() if args.stdin else (args.payload or "")
    raw = raw.strip()
    if not raw:
        return
    try:
        event = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"无效的 notice JSON: {e}") from e
    conn = open_cache_db()
    try:
        rec = record_gray_tip_notice(conn, event)
    finally:
        conn.close()
    if args.json:
        print(json.dumps({"recorded": rec is not None, "record": rec}, ensure_ascii=False))
    elif rec is not None:
        print(f"已记录灰字 [{rec['chat_type']}:{rec['chat_id']}] {rec['text_content']}")


def cmd_approve_group(args: argparse.Namespace) -> None:
    res = call_onebot(
        "/set_group_add_request",
        {
            "flag": args.flag,
            "sub_type": args.sub_type,
            "approve": not args.reject,
            "reason": args.reason or "",
        },
    )
    print(json.dumps(res, ensure_ascii=False))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="QQ OneBot IM CLI (qqcli)")
    sub = p.add_subparsers(dest="cmd", required=True)

    pg = sub.add_parser("groups", help="List joined QQ groups")
    pg.add_argument("--query", "-q", help="Filter by group name or group_id")
    pg.add_argument("--json", action="store_true")
    pg.set_defaults(func=cmd_groups)

    pf = sub.add_parser("friends", help="List QQ friends")
    pf.add_argument("--query", "-q", help="Filter by nickname, remark or user_id")
    pf.add_argument("--json", action="store_true")
    pf.set_defaults(func=cmd_friends)

    pm = sub.add_parser("members", help="List members of a QQ group")
    pm.add_argument("group_id", type=int)
    pm.add_argument("--query", "-q", help="Filter by nickname, card or user_id")
    pm.add_argument("--json", action="store_true")
    pm.set_defaults(func=cmd_members)

    pu = sub.add_parser("user", help="Get user/stranger info")
    pu.add_argument("user_id", type=int)
    pu.add_argument("--json", action="store_true")
    pu.set_defaults(func=cmd_user)

    pav = sub.add_parser("avatar", help="Download a QQ user or group avatar on demand")
    pav.add_argument("user_id", nargs="?", type=int, help="Target QQ user_id")
    pav.add_argument("--group", type=int, help="Download group avatar for group_id instead of a user")
    pav.add_argument("--size", type=int, choices=list(VALID_AVATAR_SIZES), default=640)
    pav.add_argument("--out", help="Output directory (default /tmp/qqcli-media/avatars)")
    pav.add_argument("--json", action="store_true")
    pav.set_defaults(func=cmd_avatar)

    pe = sub.add_parser("essence", help="List or search group essence messages")
    pe.add_argument("group_id", type=int)
    pe.add_argument("--query", "-q", help="Filter by keyword in content, sender, operator or message_id")
    pe.add_argument("--sender", type=int, help="Filter by original sender QQ")
    pe.add_argument("--operator", type=int, help="Filter by operator QQ who pinned the message")
    pe.add_argument("--since", help="Start time (30m, 2h, 3d, 1w, today, yesterday, YYYY-MM-DD HH:MM)")
    pe.add_argument("--until", help="End time")
    pe.add_argument("--limit", type=int, default=30, help="Max items to display (default 30, 0 = all)")
    pe.add_argument("--offset", type=int, default=0, help="Skip first N matching items")
    pe.add_argument("--order", choices=["desc", "asc"], default="desc", help="Sort order (default desc = newest pinned first)")
    pe.add_argument("--json", action="store_true")
    pe.set_defaults(func=cmd_essence)

    pfiles = sub.add_parser("files", help="List or search group files (read-only)")
    pfiles.add_argument("group_id", type=int)
    pfiles.add_argument("--folder", help="Folder name or folder_id to inspect")
    pfiles.add_argument("--query", "-q", help="Search keyword across filename, folder path, uploader or file_id")
    pfiles.add_argument("--all-folders", action="store_true", help="Recursively include files inside subfolders")
    pfiles.add_argument("--limit", type=int, default=40, help="Max files to display (default 40, 0 = all)")
    pfiles.add_argument("--order", choices=["desc", "name", "size"], default="desc")
    pfiles.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_GROUP_FILE_BYTES)
    pfiles.add_argument("--json", action="store_true")
    pfiles.set_defaults(func=cmd_files)

    pfget = sub.add_parser("file-get", help="Download (and optionally sandbox-extract) a group file (<=20MB)")
    pfget.add_argument("group_id", type=int)
    pfget.add_argument("file_ref", help="Group file_id or exact filename/path")
    pfget.add_argument("--folder", help="Optional folder name or folder_id hint")
    pfget.add_argument("--busid", type=int, default=0)
    pfget.add_argument("--out", help="Output directory")
    pfget.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_GROUP_FILE_BYTES)
    pfget.add_argument("--sandbox", action="store_true", help="Validate and extract inside isolated Docker sandbox")
    pfget.add_argument("--no-keep-pdf", action="store_true", help="Delete raw PDF after text extraction in sandbox mode")
    pfget.add_argument("--json", action="store_true")
    pfget.set_defaults(func=cmd_file_get)

    ph = sub.add_parser("history", help="Read group or private chat history with incremental cache")
    ph_target = ph.add_mutually_exclusive_group(required=True)
    ph_target.add_argument("--group", type=int, help="Group ID")
    ph_target.add_argument("--user", type=int, help="Friend QQ ID")
    ph.add_argument("--limit", type=int, default=None, help="Max messages to return (default 50 unless --since is set)")
    ph.add_argument("--since", help="Start time (30m, 2h, 3d, 1w, today, yesterday, YYYY-MM-DD HH:MM)")
    ph.add_argument("--until", help="End time")
    ph.add_argument("--before", type=int, help="Fetch messages older than this message_id")
    ph.add_argument("--after", type=int, help="Fetch messages newer than this message_id")
    ph.add_argument("--order", choices=["asc", "desc"], default="asc")
    ph.add_argument("--expand-reply", action="store_true", help="Resolve quoted message content")
    ph.add_argument("--expand-forward", action="store_true", help="Expand nested forward messages")
    ph.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    ph.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES, help="Max OneBot API pages per call (0 = unlimited)")
    ph.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECS, help="Min seconds between history API calls")
    ph.add_argument("--cache-only", action="store_true", help="Read local SQLite cache only")
    ph.add_argument("--refresh", action="store_true", help="Bypass 15s TTL and sync latest messages")
    ph.add_argument("--json", action="store_true")
    ph.set_defaults(func=cmd_history)

    ps = sub.add_parser("search", help="Search chat history (SQLite FTS5 trigram + optional sync)")
    ps.add_argument("--query", "-q", required=True, help="Keyword or regex pattern")
    ps_target = ps.add_mutually_exclusive_group()
    ps_target.add_argument("--group", type=int)
    ps_target.add_argument("--user", type=int)
    ps.add_argument("--sender", type=int, help="Filter by sender QQ")
    ps.add_argument("--since", help="Start time")
    ps.add_argument("--until", help="End time")
    ps.add_argument("--limit", type=int, default=30)
    ps.add_argument("--context", type=int, default=0, help="Show N messages before/after each hit")
    ps.add_argument("--regex", action="store_true", help="Treat --query as regex")
    ps.add_argument("--sync", action="store_true", help="Sync history from QQ server before searching (requires --group or --user)")
    ps.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    ps.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECS)
    ps.add_argument("--json", action="store_true")
    ps.set_defaults(func=cmd_search)

    pmsg = sub.add_parser("msg", help="Get single message by message_id")
    pmsg.add_argument("message_id", type=int)
    pmsg.add_argument("--no-refresh", action="store_true", help="Read from local cache without calling get_msg")
    pmsg.add_argument("--json", action="store_true")
    pmsg.set_defaults(func=cmd_msg)

    pfwd = sub.add_parser("forward", help="Inspect merged forward message")
    pfwd.add_argument("id_or_msg_id")
    pfwd.add_argument("--depth", type=int, default=3)
    pfwd.add_argument("--no-cache", action="store_true")
    pfwd.add_argument("--json", action="store_true")
    pfwd.set_defaults(func=cmd_forward)

    pdl = sub.add_parser("download", help="Download images/files/audio/video from a message (including nested forwards)")
    pdl.add_argument("message_id", type=int)
    pdl.add_argument("--group", type=int, help="Optional group_id fallback to look up media in essence messages when get_msg fails")
    pdl.add_argument("--out", help="Output directory (default /tmp/qqcli-media/<message_id>)")
    pdl.add_argument("--depth", type=int, default=3, help="Max nested forward recursion depth (default 3)")
    pdl.add_argument("--images-only", action="store_true", help="Only download image segments")
    pdl.add_argument("--visual-only", action="store_true", help="Only download image and video segments (plus file/record segments when --sandbox-files/--include-records is set)")
    pdl.add_argument("--sandbox-files", action="store_true", help="Download and extract document/file/record segments inside isolated Docker sandbox (deletes raw binary)")
    pdl.add_argument("--include-records", action="store_true", help="Include QQ voice record segments (transcoded sandboxed mp3 + official STT transcript) even in --visual-only mode")
    pdl.add_argument(
        "--record-mode",
        choices=["dual", "native_only", "text_only"],
        default="dual",
        help="Voice record mode: dual (sandboxed mp3 + QQ STT), native_only (sandboxed mp3 only, skip QQ STT latency), text_only (QQ STT only)",
    )
    pdl.add_argument("--delete-raw-video", action="store_true", help="Delete raw video file immediately after frame slicing")
    pdl.add_argument("--max-files", type=int, default=0, help="Max files to download (0 = unlimited)")
    pdl.add_argument("--max-videos", type=int, default=0, help="Max videos to download and slice (0 = unlimited)")
    pdl.add_argument("--max-video-bytes", type=int, default=DEFAULT_MAX_VIDEO_BYTES, help="Max single video download size in bytes")
    pdl.add_argument("--max-docs", type=int, default=0, help="Max document/file segments to sandbox-extract (0 = unlimited)")
    pdl.add_argument("--max-doc-bytes", type=int, default=DEFAULT_MAX_GROUP_FILE_BYTES, help="Max single document/file download size in bytes")
    pdl.add_argument("--max-audios", type=int, default=-1, help="Max sandboxed audio file segments to download (-1 = unlimited, 0 = disallow)")
    pdl.add_argument("--extract-video-audio", action="store_true", help="Also extract and sandbox-validate an M4A audio track for short videos")
    pdl.add_argument("--max-video-audio-secs", type=float, default=DEFAULT_MAX_VIDEO_AUDIO_SECS, help="Max video duration in seconds for audio track extraction (default 600)")
    pdl.add_argument("--max-video-audio-bytes", type=int, default=DEFAULT_MAX_VIDEO_AUDIO_BYTES, help="Max extracted video audio size in bytes (default 20 MiB)")
    pdl.add_argument("--video-frames", type=int, default=9, help="Max sampled frames per video grid (1..12, default 9)")
    pdl.add_argument("--json", action="store_true")
    pdl.set_defaults(func=cmd_download)

    pc = sub.add_parser("cache", help="Manage local SQLite message cache")
    pc_sub = pc.add_subparsers(dest="cache_cmd", required=True)
    pcs = pc_sub.add_parser("status", help="Show cache status")
    pcs.add_argument("--json", action="store_true")
    pcs.set_defaults(func=cmd_cache_status)

    pcsy = pc_sub.add_parser("sync", help="Pre-warm / sync cache")
    pcsy_target = pcsy.add_mutually_exclusive_group(required=True)
    pcsy_target.add_argument("--group", type=int)
    pcsy_target.add_argument("--user", type=int)
    pcsy_target.add_argument("--all-groups", action="store_true")
    pcsy.add_argument("--limit", type=int, default=200)
    pcsy.add_argument("--since")
    pcsy.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    pcsy.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    pcsy.add_argument("--delay", type=float, default=DEFAULT_DELAY_SECS)
    pcsy.set_defaults(func=cmd_cache_sync)

    pcc = pc_sub.add_parser("clear", help="Clear cache")
    pcc_target = pcc.add_mutually_exclusive_group()
    pcc_target.add_argument("--group", type=int)
    pcc_target.add_argument("--user", type=int)
    pcc.set_defaults(func=cmd_cache_clear)

    preact = sub.add_parser("react", help="Add/remove a group message reaction, or list supported reactions")
    preact.add_argument("message_id", nargs="?", type=int, help="Target group message ID (omit when using --list)")
    preact.add_argument(
        "emoji",
        nargs="?",
        help="Verified Unicode emoji, QQ face ID, or Chinese face name (e.g. 👍 / 387 / 太好笑 / 🤣)",
    )
    preact.add_argument("--unset", action="store_true", help="Remove the reaction instead of adding it")
    preact.add_argument("--list", action="store_true", help="Show annotated catalog of supported QQ faces, Unicode emojis, and auto-fallbacks")
    preact.add_argument("-q", "--query", help="Filter --list results by keyword, ID, name, or emoji")
    preact.add_argument(
        "--pack",
        choices=list(qq_reactions.VALID_PACK_FILTERS),
        default="all",
        help="Filter --list by pack (default: all)",
    )
    preact.add_argument("--json", action="store_true")
    preact.set_defaults(func=cmd_react)

    psg = sub.add_parser("send-group", help="Send a group message (supports [at:QQ] tags)")
    psg.add_argument("group_id", type=int)
    psg.add_argument("message")
    psg.add_argument("--reply", type=int, help="Reply to message_id")
    psg.set_defaults(func=cmd_send_group)

    psp = sub.add_parser("send-private", help="Send a private QQ message")
    psp.add_argument("user_id", type=int)
    psp.add_argument("message")
    psp.add_argument("--reply", type=int, help="Reply to message_id")
    psp.set_defaults(func=cmd_send_private)

    paf = sub.add_parser("approve-friend", help="Approve or reject a friend request by flag")
    paf.add_argument("flag")
    paf.add_argument("--reject", action="store_true")
    paf.add_argument("--remark", default="")
    paf.set_defaults(func=cmd_approve_friend)

    pag = sub.add_parser("approve-group", help="Approve or reject a group invite/add request by flag")
    pag.add_argument("flag")
    pag.add_argument("--sub-type", choices=["invite", "add"], default="invite")
    pag.add_argument("--reject", action="store_true")
    pag.add_argument("--reason", default="")
    pag.set_defaults(func=cmd_approve_group)

    prn = sub.add_parser("record-notice", help="Record a real-time OneBot gray-tip/poke notice into local cache")
    prn.add_argument("payload", nargs="?", help="Raw OneBot notice JSON string")
    prn.add_argument("--stdin", action="store_true", help="Read raw OneBot notice JSON from stdin")
    prn.add_argument("--json", action="store_true")
    prn.set_defaults(func=cmd_record_notice)

    return p


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    try:
        args.func(args)
    except ValueError as e:
        sys.stderr.write(f"参数错误: {e}\n")
        sys.exit(2)
    except OneBotApiError as e:
        sys.stderr.write(f"{e}\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
