#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="${MADOKA_PROJECT_DIR:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
_resolve_real_home() {
  if [ -n "${MADOKA_REAL_HOME:-}" ] && [ -d "$MADOKA_REAL_HOME" ]; then
    printf '%s' "$MADOKA_REAL_HOME"
    return
  fi
  local pw_home=""
  if command -v python3 >/dev/null 2>&1; then
    pw_home="$(python3 -c 'import os, pwd; print(pwd.getpwuid(os.getuid()).pw_dir)' 2>/dev/null || true)"
  fi
  if [ -z "$pw_home" ]; then
    pw_home="$(eval echo ~"$(id -un)" 2>/dev/null || true)"
  fi
  if [ -n "$pw_home" ] && [ -d "$pw_home" ]; then
    printf '%s' "$pw_home"
    return
  fi
  printf '%s' "${HOME:-}"
}

USER_HOME="$(_resolve_real_home)"
export HOME="$USER_HOME"
export MADOKA_REAL_HOME="$USER_HOME"
STATE_DIR="${MADOKA_STATE_DIR:-$USER_HOME/.local/state/madoka}"
JOB_FILE="${1:-$STATE_DIR/reincarnate-job.json}"
RELEASES_DIR="$STATE_DIR/releases"
BACKUPS_DIR="$STATE_DIR/backups"
BIN_DIR="$PROJECT_DIR/bin"
LIVE_BIN="$BIN_DIR/madoka"
LOCK_DIR="$STATE_DIR/reincarnate.lock"
PID_FILE="${MADOKA_PID_FILE:-$STATE_DIR/madoka.pid}"
SECRET_GUARD="$SCRIPT_DIR/secret-guard.py"
OS_NAME="$(uname -s 2>/dev/null || echo Unknown)"

_build_portable_path() {
  local extra="$USER_HOME/.local/bin:$USER_HOME/.cargo/bin"
  if [ -d "/opt/homebrew/bin" ]; then
    extra="$extra:/opt/homebrew/bin"
  fi
  extra="$extra:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
  local combined="${extra}:${PATH:-}"
  local out=""
  local IFS=':'
  local dir
  for dir in $combined; do
    [ -z "$dir" ] && continue
    case ":$out:" in
      *":$dir:"*) ;;
      *) out="${out:+${out}:}${dir}" ;;
    esac
  done
  printf '%s' "$out"
}

export PATH="$(_build_portable_path)"

_detect_service_label() {
  if [ -n "${MADOKA_SERVICE_LABEL:-}" ]; then
    printf '%s' "$MADOKA_SERVICE_LABEL"
    return
  fi
  if [ "$OS_NAME" = "Darwin" ]; then
    local p
    for p in "$USER_HOME"/Library/LaunchAgents/*.madoka.plist "$USER_HOME"/Library/LaunchAgents/com.madoka.bot.plist; do
      if [ -f "$p" ]; then
        basename "$p" .plist
        return
      fi
    done
  fi
  printf '%s' "com.madoka.bot"
}

SERVICE_LABEL="$(_detect_service_label)"
SERVICE_PLIST="${MADOKA_SERVICE_PLIST:-$USER_HOME/Library/LaunchAgents/${SERVICE_LABEL}.plist}"
SYSTEMD_UNIT="${MADOKA_SYSTEMD_UNIT:-madoka.service}"
STDERR_LOG="$STATE_DIR/stderr.log"
STDOUT_LOG="$STATE_DIR/stdout.log"
UID_NUM="$(id -u)"

log() {
  printf '[%s] [reincarnate-worker] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

cleanup() {
  rm -rf "$LOCK_DIR"
}

# Acquire atomic lock
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  existing_pid="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
  if [ -n "$existing_pid" ] && kill -0 "$existing_pid" 2>/dev/null; then
    log "Another worker is already running (PID $existing_pid), exiting."
    exit 1
  fi
  rm -rf "$LOCK_DIR"
  mkdir "$LOCK_DIR"
fi
echo "$$" > "$LOCK_DIR/pid"
trap cleanup EXIT

if [ ! -f "$JOB_FILE" ]; then
  log "ERROR: Job file not found: $JOB_FILE"
  exit 1
fi

read_job_field() {
  local key="$1"
  local fallback="${2:-}"
  python3 - "$JOB_FILE" "$key" "$fallback" <<'PY'
import json, sys
job_file, key, fallback = sys.argv[1:4]
with open(job_file, "r", encoding="utf-8") as f:
    data = json.load(f)
val = data.get(key)
if val is None:
    print(fallback)
elif isinstance(val, bool):
    print("true" if val else "false")
else:
    print(str(val))
PY
}

ACTION="$(read_job_field action upgrade)"
RELEASE_ID="$(read_job_field release_id "")"
STAGED_BIN="$(read_job_field staged_bin "")"
BACKUP_BIN="$(read_job_field backup_bin "")"
OLD_PID="$(read_job_field old_pid "")"
TRIGGER_AGY_PID="$(read_job_field trigger_agy_pid "")"
REASON="$(read_job_field reason "常规更新")"
NOTIFY_TYPE="$(read_job_field notify_type private)"
NOTIFY_TARGET="$(read_job_field notify_target "")"
RESUME_PROMPT="$(read_job_field resume_prompt "")"
COMMIT_MSG="$(read_job_field commit_msg "")"
AUTO_GIT_PUSH="$(read_job_field auto_git_push false)"
DRAIN_SECS="$(read_job_field drain_secs 0)"
STARTED_AT="$(read_job_field started_at 0)"
SERVICE_MANAGER="$(read_job_field service_manager "")"
RESOLVED_SYSTEMD_SCOPE="$(read_job_field systemd_scope user)"

if [ -z "$SERVICE_MANAGER" ]; then
  if [ -n "${MADOKA_SERVICE_MANAGER:-}" ]; then
    SERVICE_MANAGER="$MADOKA_SERVICE_MANAGER"
  elif [ "$OS_NAME" = "Darwin" ] && command -v launchctl >/dev/null 2>&1 && [ -f "$SERVICE_PLIST" ]; then
    SERVICE_MANAGER="launchd"
  elif [ "$OS_NAME" = "Linux" ] && command -v systemctl >/dev/null 2>&1; then
    SERVICE_MANAGER="systemd"
  else
    SERVICE_MANAGER="pidfile"
  fi
fi

log "Starting job: platform=$OS_NAME manager=$SERVICE_MANAGER action=$ACTION release=$RELEASE_ID notify=${NOTIFY_TYPE}:${NOTIFY_TARGET} auto_git_push=$AUTO_GIT_PUSH old_pid=$OLD_PID trigger_agy_pid=$TRIGGER_AGY_PID"

file_size_bytes() {
  local path="$1"
  python3 - "$path" <<'PY'
import os, sys
p = sys.argv[1]
try:
    print(os.path.getsize(p) if os.path.isfile(p) else 0)
except OSError:
    print(0)
PY
}

list_child_pids() {
  local ppid="$1"
  [ -z "$ppid" ] && return 0
  if command -v pgrep >/dev/null 2>&1; then
    pgrep -P "$ppid" 2>/dev/null || true
  else
    ps -eo pid=,ppid= 2>/dev/null | awk -v p="$ppid" '$2 == p {print $1}' || true
  fi
}

port_is_connected() {
  local pid="$1"
  local port="$2"
  [ -z "$pid" ] || [ -z "$port" ] && return 1
  if command -v lsof >/dev/null 2>&1; then
    lsof -nP -a -p "$pid" -iTCP:"$port" -sTCP:ESTABLISHED >/dev/null 2>&1
    return $?
  fi
  if command -v ss >/dev/null 2>&1; then
    ss -Htnp state established "( dport = :$port or sport = :$port )" 2>/dev/null | grep -q "pid=${pid},"
    return $?
  fi
  python3 - "$pid" "$port" <<'PY'
import glob, os, sys

pid, target_port = sys.argv[1], int(sys.argv[2])
inodes = set()
for fd_path in glob.glob(f"/proc/{pid}/fd/*"):
    try:
        link = os.readlink(fd_path)
    except OSError:
        continue
    if link.startswith("socket:[") and link.endswith("]"):
        inodes.add(link[8:-1])

if not inodes:
    sys.exit(1)

for proc_net in ("/proc/net/tcp", "/proc/net/tcp6"):
    if not os.path.isfile(proc_net):
        continue
    try:
        with open(proc_net, "r", encoding="utf-8") as f:
            next(f, None)
            for line in f:
                parts = line.split()
                if len(parts) < 10:
                    continue
                state = parts[3]
                inode = parts[9]
                if state != "01" or inode not in inodes:
                    continue
                local_port = int(parts[1].split(":")[1], 16)
                rem_port = int(parts[2].split(":")[1], 16)
                if local_port == target_port or rem_port == target_port:
                    sys.exit(0)
    except OSError:
        continue
sys.exit(1)
PY
}

read_kovi_conf() {
  python3 - "$PROJECT_DIR/kovi.conf.toml" <<'PY'
import os, re, sys
path = sys.argv[1]
section = ""
vals = {"config.main_admin": "", "server.host": "127.0.0.1", "server.port": "3011", "server.access_token": ""}
if os.path.isfile(path):
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            m_sec = re.match(r'^\[([^\]]+)\]$', line)
            if m_sec:
                section = m_sec.group(1).strip()
                continue
            if "=" in line:
                k, v = line.split("=", 1)
                key = f"{section}.{k.strip()}"
                val = v.strip().strip('"').strip("'")
                if key in vals:
                    vals[key] = val
print(vals["config.main_admin"])
print(vals["server.host"])
print(vals["server.port"])
print(vals["server.access_token"])
PY
}

read_channel_flags() {
  python3 - "$PROJECT_DIR/madoka.toml" <<'PY'
import os, pathlib, re, sys

def strip_comment(line: str) -> str:
    in_sq = in_dq = False
    out = []
    for ch in line:
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq:
            in_dq = not in_dq
        elif ch == "#" and not in_sq and not in_dq:
            break
        out.append(ch)
    return "".join(out).strip()

def unquote(val: str) -> str:
    val = val.strip()
    if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
        return val[1:-1]
    return val

need_qq, need_tg, tg_owner = 1, 0, ""
candidates = []
if os.environ.get("MADOKA_CONFIG"):
    candidates.append(pathlib.Path(os.environ["MADOKA_CONFIG"]).expanduser())
candidates.append(pathlib.Path(sys.argv[1]))
candidates.append(pathlib.Path.home() / ".madoka" / "madoka.toml")
for cand in candidates:
    if not cand.is_file():
        continue
    section = ""
    backend = "qq_onebot"
    tg_enabled = False
    for raw in cand.read_text(encoding="utf-8").splitlines():
        line = strip_comment(raw)
        if not line:
            continue
        m_sec = re.match(r'^\[([^\]]+)\]$', line)
        if m_sec:
            section = m_sec.group(1).strip()
            continue
        if "=" not in line:
            continue
        k, v = [x.strip() for x in line.split("=", 1)]
        if section == "" and k == "channel_backend":
            backend = unquote(v).strip().lower()
        elif section == "telegram":
            if k == "enabled":
                tg_enabled = v.strip().lower() == "true"
            elif k == "owner_ids" and not tg_owner:
                nums = re.findall(r'-?\d+', v)
                if nums:
                    tg_owner = nums[0]
    need_qq = 1 if backend in ("", "qq", "qq_onebot", "both") else 0
    need_tg = 1 if (backend in ("telegram", "tg", "both") or tg_enabled) else 0
    break
print(need_qq)
print(need_tg)
print(tg_owner)
PY
}

CONF_LINES="$(read_kovi_conf)"
MAIN_ADMIN="$(echo "$CONF_LINES" | sed -n '1p')"
OB_HOST="$(echo "$CONF_LINES" | sed -n '2p')"
WS_PORT="$(echo "$CONF_LINES" | sed -n '3p')"
OB_TOKEN="$(echo "$CONF_LINES" | sed -n '4p')"
HTTP_PORT="${ONEBOT_HTTP_PORT:-$((WS_PORT - 1))}"
OB_HTTP_URL="${ONEBOT_HTTP_URL:-http://${OB_HOST}:${HTTP_PORT}}"

CH_LINES="$(read_channel_flags)"
NEED_QQ="$(echo "$CH_LINES" | sed -n '1p')"
NEED_TG="$(echo "$CH_LINES" | sed -n '2p')"
TG_DEFAULT_OWNER="$(echo "$CH_LINES" | sed -n '3p')"

if [ "$NOTIFY_TYPE" = "telegram" ]; then
  if [ -z "$NOTIFY_TARGET" ] || [ "$NOTIFY_TARGET" = "auto" ]; then
    NOTIFY_TARGET="$TG_DEFAULT_OWNER"
  fi
elif [ -z "$NOTIFY_TARGET" ]; then
  NOTIFY_TARGET="$MAIN_ADMIN"
fi

send_qq() {
  local msg="$1"
  local i
  for i in 1 2 3; do
    if python3 - "$OB_HTTP_URL" "$OB_TOKEN" "$NOTIFY_TYPE" "$NOTIFY_TARGET" "$msg" <<'PY'
import json, sys, urllib.request

base_url, token, notify_type, target, msg = sys.argv[1:6]
if notify_type == "group":
    url = f"{base_url.rstrip('/')}/send_group_msg"
    payload = {"group_id": int(target), "message": msg}
else:
    url = f"{base_url.rstrip('/')}/send_private_msg"
    payload = {"user_id": int(target), "message": msg}

data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
req = urllib.request.Request(
    url,
    data=data,
    headers={
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}",
    },
    method="POST",
)
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
with opener.open(req, timeout=10) as resp:
    resp.read()
PY
    then
      log "QQ notification sent ($NOTIFY_TYPE -> $NOTIFY_TARGET)"
      return 0
    fi
    sleep 2
  done
  log "WARNING: Failed to send QQ notification after 3 attempts"
  return 1
}

send_telegram() {
  local msg="$1"
  local i
  for i in 1 2 3; do
    if python3 - "$PROJECT_DIR/madoka.toml" "$NOTIFY_TARGET" "$msg" <<'PY'
import json, os, pathlib, re, sys, urllib.request

def strip_comment(line: str) -> str:
    in_sq = in_dq = False
    out = []
    for ch in line:
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq:
            in_dq = not in_dq
        elif ch == "#" and not in_sq and not in_dq:
            break
        out.append(ch)
    return "".join(out).strip()

def unquote(val: str) -> str:
    val = val.strip()
    if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
        return val[1:-1]
    return val

cfg_path, target, msg = sys.argv[1], sys.argv[2].strip(), sys.argv[3]
token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
api_base = os.environ.get("TELEGRAM_API_BASE", "").strip() or "https://api.telegram.org"
proxy = os.environ.get("HTTPS_PROXY", "").strip() or os.environ.get("https_proxy", "").strip()

candidates = []
if os.environ.get("MADOKA_CONFIG"):
    candidates.append(pathlib.Path(os.environ["MADOKA_CONFIG"]).expanduser())
candidates.append(pathlib.Path(cfg_path))
candidates.append(pathlib.Path.home() / ".madoka" / "madoka.toml")
for cand in candidates:
    if not cand.is_file():
        continue
    section = ""
    for raw in cand.read_text(encoding="utf-8").splitlines():
        line = strip_comment(raw)
        if not line:
            continue
        m_sec = re.match(r'^\[([^\]]+)\]$', line)
        if m_sec:
            section = m_sec.group(1).strip()
            continue
        if "=" not in line:
            continue
        k, v = [x.strip() for x in line.split("=", 1)]
        if section == "" and k == "proxy_url" and not proxy:
            proxy = unquote(v)
        elif section == "telegram":
            if k == "bot_token" and not token:
                token = unquote(v)
            elif k == "api_base":
                val = unquote(v)
                if val:
                    api_base = val
            elif k == "owner_ids" and not target:
                nums = re.findall(r'-?\d+', v)
                if nums:
                    target = nums[0]
    break

if not token or not target:
    sys.exit(1)

url = f"{api_base.rstrip('/')}/bot{token}/sendMessage"
payload = json.dumps({"chat_id": int(target), "text": msg}).encode("utf-8")
req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
handlers = [urllib.request.ProxyHandler({"http": proxy, "https": proxy})] if proxy else []
opener = urllib.request.build_opener(*handlers)
with opener.open(req, timeout=15) as resp:
    body = json.loads(resp.read().decode("utf-8", errors="ignore"))
    if not body.get("ok"):
        sys.exit(1)
PY
    then
      log "Telegram notification sent (chat_id=$NOTIFY_TARGET)"
      return 0
    fi
    sleep 2
  done
  log "WARNING: Failed to send Telegram notification after 3 attempts"
  return 1
}

send_notify() {
  local msg="$1"
  if [ "$NOTIFY_TYPE" = "telegram" ]; then
    send_telegram "$msg"
  else
    send_qq "$msg"
  fi
}

_systemctl_cmd() {
  if [ "$RESOLVED_SYSTEMD_SCOPE" = "system" ]; then
    systemctl "$@"
  else
    systemctl --user "$@"
  fi
}

get_service_pid() {
  case "$SERVICE_MANAGER" in
    launchd)
      launchctl list "$SERVICE_LABEL" 2>/dev/null | awk -F'= ' '/"PID"/{gsub(/;/,"",$2); print $2}' || true
      ;;
    systemd)
      local mpid
      mpid="$(_systemctl_cmd show "$SYSTEMD_UNIT" -p MainPID --value 2>/dev/null || true)"
      if [ -n "$mpid" ] && [ "$mpid" != "0" ] && kill -0 "$mpid" 2>/dev/null; then
        printf '%s' "$mpid"
      fi
      ;;
    pidfile|*)
      if [ -f "$PID_FILE" ]; then
        local fpid
        fpid="$(tr -d '[:space:]' < "$PID_FILE" 2>/dev/null || true)"
        if [ -n "$fpid" ] && kill -0 "$fpid" 2>/dev/null; then
          printf '%s' "$fpid"
        fi
      fi
      ;;
  esac
}

atomic_swap_live_bin() {
  local target_bin="$1"
  mkdir -p "$BIN_DIR"
  local tmp_link="${LIVE_BIN}.next.$$"
  ln -s "$target_bin" "$tmp_link"
  mv -f "$tmp_link" "$LIVE_BIN"
  log "Swapped $LIVE_BIN -> $target_bin"
}

plist_uses_live_bin() {
  if [ "$SERVICE_MANAGER" != "launchd" ]; then
    return 0
  fi
  local cur_prog
  cur_prog="$(/usr/libexec/PlistBuddy -c 'Print :ProgramArguments:0' "$SERVICE_PLIST" 2>/dev/null || true)"
  [ "$cur_prog" = "$LIVE_BIN" ]
}

PLIST_MIGRATED=0
PLIST_BACKUP="$BACKUPS_DIR/${SERVICE_LABEL}.plist.pre-migrate"

ensure_plist_points_to_live_bin() {
  if [ "$SERVICE_MANAGER" != "launchd" ]; then
    return 0
  fi
  if plist_uses_live_bin; then
    return 0
  fi
  mkdir -p "$BACKUPS_DIR"
  cp -p "$SERVICE_PLIST" "$PLIST_BACKUP"
  /usr/libexec/PlistBuddy -c "Set :ProgramArguments:0 $LIVE_BIN" "$SERVICE_PLIST"
  PLIST_MIGRATED=1
  log "Migrated $SERVICE_PLIST ProgramArguments:0 -> $LIVE_BIN (backup at $PLIST_BACKUP)"
}

restore_plist_if_migrated() {
  if [ "$SERVICE_MANAGER" = "launchd" ] && [ "$PLIST_MIGRATED" -eq 1 ] && [ -f "$PLIST_BACKUP" ]; then
    cp -p "$PLIST_BACKUP" "$SERVICE_PLIST"
    log "Restored original plist from $PLIST_BACKUP"
  fi
}

drain_active_children() {
  # Wait for the triggering agy turn and ALL other in-flight child replies to finish cleanly,
  # INCLUDING multi-bubble [[split]] typing pauses after agy exits!
  # When DRAIN_SECS == 0 (default), never interrupt running replies; wait indefinitely until idle.
  local waited=0
  local quiet_streak=0
  local last_reply_count=""
  if [ -f "$STDERR_LOG" ]; then
    last_reply_count="$(grep -c '\[reply\]' "$STDERR_LOG" 2>/dev/null || echo 0)"
  fi
  sleep 1
  while [ "$DRAIN_SECS" -eq 0 ] || [ "$waited" -lt "$DRAIN_SECS" ]; do
    local active_trigger=0
    local active_children=""
    if [ -n "$TRIGGER_AGY_PID" ] && kill -0 "$TRIGGER_AGY_PID" 2>/dev/null; then
      active_trigger=1
    fi
    if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
      active_children="$(list_child_pids "$OLD_PID" | tr '\n' ' ' || true)"
    fi

    local cur_reply_count="$last_reply_count"
    if [ -f "$STDERR_LOG" ]; then
      cur_reply_count="$(grep -c '\[reply\]' "$STDERR_LOG" 2>/dev/null || echo 0)"
    fi

    if [ "$active_trigger" -eq 0 ] && [ -z "${active_children// /}" ]; then
      if [ "$cur_reply_count" != "$last_reply_count" ]; then
        last_reply_count="$cur_reply_count"
        quiet_streak=0
      else
        quiet_streak=$((quiet_streak + 1))
      fi
      if [ "$quiet_streak" -ge 6 ]; then
        log "All active child processes and reply bubbles drained cleanly after ${waited}s."
        return 0
      fi
    else
      last_reply_count="$cur_reply_count"
      quiet_streak=0
      if [ "$waited" -gt 0 ] && [ $((waited % 30)) -eq 0 ]; then
        log "Waiting for active replies to finish (${waited}s elapsed, trigger_alive=${active_trigger}, child_pids=${active_children:-none})..."
      fi
    fi

    sleep 1
    waited=$((waited + 1))
  done

  log "Explicit drain timeout (${DRAIN_SECS}s) reached; stopping lingering child processes..."
  if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
    local cpids
    cpids="$(list_child_pids "$OLD_PID")"
    if [ -n "$cpids" ]; then
      kill -TERM $cpids 2>/dev/null || true
      sleep 3
      for c in $cpids; do
        if kill -0 "$c" 2>/dev/null; then
          kill -KILL "$c" 2>/dev/null || true
        fi
      done
    fi
  fi
}

restart_service() {
  local need_reload="$1"
  case "$SERVICE_MANAGER" in
    launchd)
      if [ "$need_reload" -eq 1 ]; then
        log "Reloading $SERVICE_LABEL via bootout + bootstrap..."
        launchctl bootout "gui/${UID_NUM}/${SERVICE_LABEL}" >/dev/null 2>&1 || true
        local b=0
        while [ "$b" -lt 8 ] && launchctl list "$SERVICE_LABEL" >/dev/null 2>&1; do
          sleep 1
          b=$((b + 1))
        done
        local ok=0
        local attempt
        for attempt in 1 2 3; do
          if launchctl bootstrap "gui/${UID_NUM}" "$SERVICE_PLIST"; then
            ok=1
            break
          fi
          log "bootstrap attempt $attempt failed, retrying..."
          sleep 1
        done
        if [ "$ok" -ne 1 ]; then
          log "ERROR: launchctl bootstrap failed after 3 attempts!"
          return 1
        fi
        launchctl kickstart -k "gui/${UID_NUM}/${SERVICE_LABEL}" >/dev/null 2>&1 || true
      else
        log "Restarting $SERVICE_LABEL via launchctl kickstart -k..."
        launchctl kickstart -k "gui/${UID_NUM}/${SERVICE_LABEL}"
      fi
      ;;
    systemd)
      log "Restarting $SYSTEMD_UNIT via systemctl ($RESOLVED_SYSTEMD_SCOPE)..."
      _systemctl_cmd restart "$SYSTEMD_UNIT"
      ;;
    pidfile|*)
      log "Restarting madoka via pidfile manager ($PID_FILE)..."
      local cur_pid
      cur_pid="$(get_service_pid)"
      if [ -n "$cur_pid" ] && kill -0 "$cur_pid" 2>/dev/null; then
        kill -TERM "$cur_pid" 2>/dev/null || true
        local w=0
        while [ "$w" -lt 8 ] && kill -0 "$cur_pid" 2>/dev/null; do
          sleep 1
          w=$((w + 1))
        done
        if kill -0 "$cur_pid" 2>/dev/null; then
          kill -KILL "$cur_pid" 2>/dev/null || true
        fi
      fi
      mkdir -p "$STATE_DIR"
      python3 - "$LIVE_BIN" "$PROJECT_DIR" "$STDOUT_LOG" "$STDERR_LOG" "$PID_FILE" <<'PY'
import subprocess, sys
bin_path, cwd, out_log, err_log, pid_file = sys.argv[1:6]
with open(out_log, "ab") as fout, open(err_log, "ab") as ferr:
    proc = subprocess.Popen(
        [bin_path],
        cwd=cwd,
        stdin=subprocess.DEVNULL,
        stdout=fout,
        stderr=ferr,
        start_new_session=True,
        close_fds=True,
    )
with open(pid_file, "w", encoding="utf-8") as pf:
    pf.write(f"{proc.pid}\n")
PY
      ;;
  esac

  # Ensure old PID is actually gone
  if [ -n "$OLD_PID" ]; then
    local w=0
    while [ "$w" -lt 8 ] && kill -0 "$OLD_PID" 2>/dev/null; do
      sleep 1
      w=$((w + 1))
    done
    if kill -0 "$OLD_PID" 2>/dev/null; then
      log "Old PID $OLD_PID still alive, sending SIGKILL"
      kill -KILL "$OLD_PID" 2>/dev/null || true
    fi
  fi
  return 0
}

HEALTH_ERROR=""
NEW_PID=""
HEALTH_TIMEOUT_SECS="${MADOKA_HEALTH_TIMEOUT_SECS:-35}"

health_check() {
  local log_offset="$1"
  local prev_pid="$2"
  HEALTH_ERROR=""
  NEW_PID=""

  # Phase 1: wait up to HEALTH_TIMEOUT_SECS (default 35s, accommodates launchd ThrottleInterval
  # + proxy TLS handshake for Telegram getMe) for a new PID to start and enabled channels to connect.
  local i qq_ok=0 tg_ok=0
  [ "$NEED_QQ" -eq 0 ] && qq_ok=1
  [ "$NEED_TG" -eq 0 ] && tg_ok=1

  for i in $(seq 1 "$HEALTH_TIMEOUT_SECS"); do
    local pid
    pid="$(get_service_pid)"
    if [ -n "$pid" ] && [ "$pid" != "$prev_pid" ] && kill -0 "$pid" 2>/dev/null; then
      NEW_PID="$pid"
      if [ "$qq_ok" -eq 0 ] && [ -n "$WS_PORT" ]; then
        if port_is_connected "$pid" "$WS_PORT"; then
          qq_ok=1
          log "New PID $NEW_PID established OneBot WS connection on port $WS_PORT (${i}s)"
        fi
      fi
      if [ "$tg_ok" -eq 0 ] && [ -f "$STDERR_LOG" ]; then
        local recent_logs
        recent_logs="$(tail -c +"$((log_offset + 1))" "$STDERR_LOG" 2>/dev/null || true)"
        if echo "$recent_logs" | grep -q '\[telegram\] connected as @'; then
          tg_ok=1
          log "New PID $NEW_PID established Telegram Bot API connection (${i}s)"
        fi
      fi
      if [ "$qq_ok" -eq 1 ] && [ "$tg_ok" -eq 1 ]; then
        break
      fi
    fi
    # Fail fast if fatal startup panic/config error already appeared in stderr
    if [ -f "$STDERR_LOG" ]; then
      local early_logs
      early_logs="$(tail -c +"$((log_offset + 1))" "$STDERR_LOG" 2>/dev/null || true)"
      if echo "$early_logs" | grep -qE 'panicked at|Failed to load madoka config|Failed to load kovi|\[telegram\] fatal error'; then
        HEALTH_ERROR="启动日志检测到致命报错"
        return 1
      fi
    fi
    sleep 1
  done

  if [ -z "$NEW_PID" ]; then
    HEALTH_ERROR="新进程 ${HEALTH_TIMEOUT_SECS} 秒内未成功拉起"
    return 1
  fi
  if [ "$qq_ok" -ne 1 ]; then
    HEALTH_ERROR="新进程 (PID $NEW_PID) ${HEALTH_TIMEOUT_SECS} 秒内未建立 OneBot WS 连接 (port $WS_PORT)"
    return 1
  fi
  if [ "$tg_ok" -ne 1 ]; then
    HEALTH_ERROR="新进程 (PID $NEW_PID) ${HEALTH_TIMEOUT_SECS} 秒内未建立 Telegram Bot 连接"
    return 1
  fi

  # Phase 2: stability window (6s) - ensure no crash-loop or fatal panic in new logs
  local s
  for s in $(seq 1 6); do
    sleep 1
    local cur_pid
    cur_pid="$(get_service_pid)"
    if [ "$cur_pid" != "$NEW_PID" ] || ! kill -0 "$NEW_PID" 2>/dev/null; then
      HEALTH_ERROR="新进程启动后异常退出或重启循环 (原 PID $NEW_PID -> 当前 ${cur_pid:-none})"
      return 1
    fi
    if [ "$NEED_QQ" -eq 1 ] && [ -n "$WS_PORT" ]; then
      if ! port_is_connected "$NEW_PID" "$WS_PORT"; then
        HEALTH_ERROR="新进程 (PID $NEW_PID) 的 OneBot WS 连接在稳定期断开"
        return 1
      fi
    fi
  done

  if [ -f "$STDERR_LOG" ]; then
    local new_logs
    new_logs="$(tail -c +"$((log_offset + 1))" "$STDERR_LOG" 2>/dev/null || true)"
    if echo "$new_logs" | grep -qE 'panicked at|Failed to load madoka config|Failed to load kovi|\[telegram\] fatal error'; then
      HEALTH_ERROR="启动日志检测到致命报错"
      return 1
    fi
  fi

  return 0
}

prune_old_releases() {
  local keep_good=""
  if [ -L "$RELEASES_DIR/last_good" ]; then
    keep_good="$(basename "$(readlink "$RELEASES_DIR/last_good")")"
  fi
  local count=0
  local name
  for name in $(ls -1t "$RELEASES_DIR" 2>/dev/null | grep -v '^last_good$' || true); do
    count=$((count + 1))
    if [ "$count" -gt 6 ] && [ "$name" != "$keep_good" ]; then
      rm -rf "$RELEASES_DIR/$name"
      log "Pruned old release: $name"
    fi
  done
}

GIT_REPORT=""

run_git_push_safe() {
  local remote_url gh_user
  remote_url="$(git -C "$PROJECT_DIR" remote get-url origin 2>/dev/null || true)"
  gh_user="${MADOKA_GIT_GH_USER:-}"
  if [ -z "$gh_user" ]; then
    if [[ "$remote_url" =~ ^https://github\.com/([^/]+)/ ]]; then
      gh_user="${BASH_REMATCH[1]}"
    fi
  fi

  if [ -n "$gh_user" ] && command -v gh >/dev/null 2>&1 && gh auth token -u "$gh_user" >/dev/null 2>&1; then
    log "Pushing to origin via isolated gh credential for account '$gh_user'"
    git -C "$PROJECT_DIR" \
      -c credential.helper= \
      -c "credential.helper=!f() { [ \"\$1\" = get ] && printf 'username=x-access-token\npassword=%s\n' \"\$(gh auth token -u '$gh_user')\"; }; f" \
      push
  else
    log "Pushing to origin via default git credentials"
    git -C "$PROJECT_DIR" push
  fi
}

auto_git_commit_and_push() {
  GIT_REPORT=""
  if [ "$ACTION" != "upgrade" ] || [ "$AUTO_GIT_PUSH" != "true" ]; then
    return 0
  fi
  if ! git -C "$PROJECT_DIR" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    log "Skipping git auto-commit: $PROJECT_DIR is not a git repo"
    return 0
  fi

  local committed_sha=""
  if [ -n "$(git -C "$PROJECT_DIR" status --porcelain 2>/dev/null || true)" ]; then
    if [ -z "${COMMIT_MSG// /}" ]; then
      log "WARNING: Uncommitted changes exist but commit_msg is empty; skipping auto-commit"
      GIT_REPORT="跳过自动提交（未提供 commit message）"
      return 0
    fi

    git -C "$PROJECT_DIR" add -A

    if [ -f "$SECRET_GUARD" ]; then
      if ! python3 "$SECRET_GUARD" --repo "$PROJECT_DIR" --mode staged; then
        log "ERROR: secret-guard blocked staged commit! Unstaging changes."
        git -C "$PROJECT_DIR" reset -q
        GIT_REPORT="防泄漏门禁拦住了本次自动提交（已自动取消暂存，请排查 reincarnate-worker.log）"
        return 0
      fi
    fi

    if git -C "$PROJECT_DIR" commit -m "$COMMIT_MSG"; then
      committed_sha="$(git -C "$PROJECT_DIR" rev-parse --short HEAD 2>/dev/null || true)"
      log "Auto-committed changes as $committed_sha: $COMMIT_MSG"
    else
      log "ERROR: git commit failed"
      GIT_REPORT="自动 git commit 失败（服务本身已正常上线，请查看 reincarnate-worker.log）"
      return 0
    fi
  fi

  local ahead_count
  ahead_count="$(git -C "$PROJECT_DIR" rev-list --count '@{u}..HEAD' 2>/dev/null || echo 0)"
  if [ "${ahead_count:-0}" -gt 0 ]; then
    if run_git_push_safe; then
      local head_sha
      head_sha="${committed_sha:-$(git -C "$PROJECT_DIR" rev-parse --short HEAD 2>/dev/null || true)}"
      log "Auto-push succeeded (HEAD=$head_sha)"
      if [ -n "$committed_sha" ]; then
        GIT_REPORT="已自动提交并推送到远端（${head_sha}：${COMMIT_MSG}）"
      else
        GIT_REPORT="已自动推送本地待推提交到远端（${head_sha}）"
      fi
    else
      log "ERROR: git push failed"
      if [ -n "$committed_sha" ]; then
        GIT_REPORT="已本地提交（${committed_sha}），但自动推送远端失败，请稍后手动检查网络或凭据"
      else
        GIT_REPORT="自动推送远端失败，请查看 reincarnate-worker.log"
      fi
    fi
  elif [ -n "$committed_sha" ]; then
    GIT_REPORT="已本地提交（${committed_sha}，当前分支未配置远端上游）"
  fi
}

drop_wakeup_json() {
  local dst="$1"
  local tmp="${dst}.tmp"
  shift
  python3 - "$tmp" "$@" <<'PY'
import json, sys
tmp_path = sys.argv[1]
payload = {}
for kv in sys.argv[2:]:
    k, typ, v = kv.split(":", 2)
    if typ == "int":
        payload[k] = int(v)
    else:
        payload[k] = v
with open(tmp_path, "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False, indent=2)
    f.write("\n")
PY
  mv -f "$tmp" "$dst"
}

drop_self_wakeup() {
  local wake_id="$1"
  local wake_title="$2"
  local wake_prompt="$3"

  if [ "$NOTIFY_TYPE" = "telegram" ]; then
    local wakeups_dir="$STATE_DIR/wakeups/telegram"
    mkdir -p "$wakeups_dir"
    local target_id="${NOTIFY_TARGET:-$TG_DEFAULT_OWNER}"
    [ -z "$target_id" ] && return 1
    local wake_dst="$wakeups_dir/${wake_id}.json"
    local tg_chat_key="tg:owner:private:${target_id}"
    if [ "${target_id:-0}" -lt 0 ] 2>/dev/null; then
      tg_chat_key="tg:owner:group:${target_id}"
    fi
    drop_wakeup_json "$wake_dst" \
      "id:str:${wake_id}" \
      "chat_key:str:${tg_chat_key}" \
      "chat_id:int:${target_id}" \
      "source:str:reincarnate" \
      "title:str:${wake_title}" \
      "prompt:str:${wake_prompt}"
    log "Dropped Telegram self-wakeup event: $wake_dst"
    return 0
  else
    local wakeups_dir="$STATE_DIR/wakeups"
    mkdir -p "$wakeups_dir"
    local target_id="${NOTIFY_TARGET:-$MAIN_ADMIN}"
    [ -z "$target_id" ] && return 1
    local wake_dst="$wakeups_dir/${wake_id}.json"
    if [ "$NOTIFY_TYPE" = "group" ]; then
      drop_wakeup_json "$wake_dst" \
        "id:str:${wake_id}" \
        "chat_key:str:owner:group:${target_id}" \
        "group_id:int:${target_id}" \
        "source:str:reincarnate" \
        "title:str:${wake_title}" \
        "prompt:str:${wake_prompt}"
    else
      drop_wakeup_json "$wake_dst" \
        "id:str:${wake_id}" \
        "chat_key:str:owner:private:${target_id}" \
        "target_qq:int:${target_id}" \
        "source:str:reincarnate" \
        "title:str:${wake_title}" \
        "prompt:str:${wake_prompt}"
    fi
    log "Dropped QQ self-wakeup event: $wake_dst"
    return 0
  fi
}

cooldown_allows() {
  local stamp_file="$1"
  local min_secs="$2"
  local now
  now="$(date +%s)"
  if [ -f "$stamp_file" ]; then
    local prev
    prev="$(tr -d '[:space:]' < "$stamp_file" 2>/dev/null || echo 0)"
    if [ -n "$prev" ] && [ $((now - prev)) -lt "$min_secs" ]; then
      return 1
    fi
  fi
  printf '%s\n' "$now" > "$stamp_file"
  return 0
}

spawn_offline_rescue_agent() {
  local diag_prompt="$1"
  local agy_bin="${AGY_BIN:-$(command -v agy 2>/dev/null || echo "$USER_HOME/.local/bin/agy")}"
  if [ "${MADOKA_FAIL_AUTO_AGY:-1}" = "0" ] || [ ! -x "$agy_bin" ]; then
    return 1
  fi
  local rescue_log="$STATE_DIR/reincarnate-rescue-agent.log"
  log "Service appears offline after rollback; launching one-shot detached AI rescue via $agy_bin"
  python3 - "$agy_bin" "$PROJECT_DIR" "$rescue_log" "$diag_prompt" <<'PY'
import subprocess, sys
agy_bin, cwd, log_path, prompt = sys.argv[1:5]
with open(log_path, "ab") as logf:
    subprocess.Popen(
        [agy_bin, "-p", prompt, "--output-format", "json", "--dangerously-skip-permissions"],
        cwd=cwd,
        stdin=subprocess.DEVNULL,
        stdout=logf,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        close_fds=True,
    )
PY
}

# --- Main Execution ---
if [ ! -x "$STAGED_BIN" ]; then
  log "ERROR: Staged binary not executable: $STAGED_BIN"
  send_notify "没找到要切过去的新版本文件，我先维持原样没动"
  exit 1
fi

# Step 1: Drain in-flight turns so pre-restart reply reaches QQ/Telegram cleanly
drain_active_children

# Step 2: Capture stderr log byte offset before swap
LOG_OFFSET="$(file_size_bytes "$STDERR_LOG")"

# Step 3: Atomic binary swap + plist migration if needed (macOS launchd only)
atomic_swap_live_bin "$STAGED_BIN"
ensure_plist_points_to_live_bin

# Step 4: Restart service & run health check
RESTART_OK=0
if restart_service "$PLIST_MIGRATED" && health_check "$LOG_OFFSET" "$OLD_PID"; then
  RESTART_OK=1
fi

NOW_TS="$(date +%s)"
ELAPSED=$((NOW_TS - STARTED_AT))

if [ "$RESTART_OK" -eq 1 ]; then
  if [ -d "$RELEASES_DIR/$RELEASE_ID" ]; then
    ln -sfn "$RELEASES_DIR/$RELEASE_ID" "$RELEASES_DIR/last_good"
  fi
  prune_old_releases
  log "SUCCESS: Reincarnation complete ($OLD_PID -> $NEW_PID, release=$RELEASE_ID, elapsed=${ELAPSED}s)"

  auto_git_commit_and_push

  if [ "$ACTION" = "rollback" ]; then
    send_notify "退回上一条时间线啦，这边没事的"
  else
    send_notify "我回来了
这一次，会是我期许的轮回吗"
  fi

  if [ -n "$RESUME_PROMPT" ]; then
    WAKE_ID="reincarnate-${RELEASE_ID:-$(date +%s)}"
    FULL_WAKE_PROMPT="[轮回后自动唤醒通知]
刚刚已完成安全轮回并切换到新版本 ${RELEASE_ID}（原因：${REASON}，耗时 ${ELAPSED}s${GIT_REPORT:+；Git：${GIT_REPORT}}）。
请直接继续推进轮回前交代的后续事项：
${RESUME_PROMPT}"
    drop_self_wakeup "$WAKE_ID" "轮回后自唤醒（${RELEASE_ID}）" "$FULL_WAKE_PROMPT" || true
  fi
  exit 0
fi

# --- Automatic Rollback & AI Self-Diagnosis Path ---
ORIG_ERROR="$HEALTH_ERROR"
log "FAILURE: $ORIG_ERROR. Initiating automatic rollback to $BACKUP_BIN"
ERR_TAIL=""
if [ -f "$STDERR_LOG" ]; then
  ERR_TAIL="$(tail -c +"$((LOG_OFFSET + 1))" "$STDERR_LOG" 2>/dev/null | tail -n 15 | tr '\r' ' ' || true)"
fi

ROLLBACK_OK=0
ROLLBACK_ERROR=""
if [ -n "$BACKUP_BIN" ] && [ -x "$BACKUP_BIN" ]; then
  atomic_swap_live_bin "$BACKUP_BIN"
  restore_plist_if_migrated
  FAILED_PID="$(get_service_pid)"
  RB_OFFSET="$(file_size_bytes "$STDERR_LOG")"
  if restart_service "$PLIST_MIGRATED" && health_check "$RB_OFFSET" "$FAILED_PID"; then
    ROLLBACK_OK=1
    log "ROLLBACK SUCCESS: restored $BACKUP_BIN (PID $NEW_PID)"
  else
    ROLLBACK_ERROR="$HEALTH_ERROR"
    log "CRITICAL: Rollback health check failed: $ROLLBACK_ERROR"
  fi
fi

WORKER_TAIL=""
if [ -f "$STATE_DIR/reincarnate-worker.log" ]; then
  WORKER_TAIL="$(tail -n 20 "$STATE_DIR/reincarnate-worker.log" 2>/dev/null | tr '\r' ' ' || true)"
fi

ALIVE_PID="$(get_service_pid)"
FAIL_DIAG_ID="reincarnate-fail-${RELEASE_ID:-$(date +%s)}-$(date +%H%M%S)"
FAIL_DIAG_PROMPT="[轮回失败自动自检通知]
刚才执行轮回未通过健康检查，系统已自动把问题交给你来排查（不要让管理员手动翻日志）：
- 动作：${ACTION} | 目标版本：${RELEASE_ID} | 原因：${REASON}
- 原始失败原因：${ORIG_ERROR}
- 自动回退状态：ROLLBACK_OK=${ROLLBACK_OK}${ROLLBACK_ERROR:+（回退检查报错：${ROLLBACK_ERROR}）} | 当前存活 PID：${ALIVE_PID:-none}
- 未触发 git commit/push
- Worker 日志：${STATE_DIR}/reincarnate-worker.log
- 服务日志：${STDERR_LOG}

最近 stderr 日志：
${ERR_TAIL:-（无）}

最近 worker 日志：
${WORKER_TAIL:-（无）}

请你立即：
1. 根据上述日志和实际代码查明真正根因（不要猜）。
2. 如果根因明确且修复安全（例如脚本/配置/健康检查或小代码 bug），直接修好、验证并决定是否重新安全轮回；如果根因存在风险或连续失败超过一次，请先停止自动重试并把精准根因与建议方案用自然口语告诉管理员。"

DIAG_TRIGGERED=0
if [ -n "$ALIVE_PID" ] && kill -0 "$ALIVE_PID" 2>/dev/null; then
  if cooldown_allows "$STATE_DIR/last-reincarnate-fail-diag.ts" 90; then
    if drop_self_wakeup "$FAIL_DIAG_ID" "轮回失败自动自检（${RELEASE_ID}）" "$FAIL_DIAG_PROMPT"; then
      DIAG_TRIGGERED=1
    fi
  else
    log "Skipping duplicate failure self-diagnosis wakeup (within 90s cooldown)"
  fi
else
  # Process truly did not come back up: drop wakeup for later AND try one-shot detached AI rescue
  drop_self_wakeup "$FAIL_DIAG_ID" "轮回失败自动自检（${RELEASE_ID}）" "$FAIL_DIAG_PROMPT" || true
  if cooldown_allows "$STATE_DIR/last-reincarnate-dead-rescue.ts" 300; then
    NOTIFY_FLAG="--notify-qq"
    if [ "$NOTIFY_TYPE" = "telegram" ]; then
      NOTIFY_FLAG="--notify-tg"
    elif [ "$NOTIFY_TYPE" = "group" ]; then
      NOTIFY_FLAG="--notify-group"
    fi
    OFFLINE_PROMPT="${FAIL_DIAG_PROMPT}

注意：当前主进程未存活，请排查完后用 ${SCRIPT_DIR}/reincarnate.sh notify ${NOTIFY_FLAG} ${NOTIFY_TARGET} --message \"...\" 向管理员汇报结果，切勿陷入死循环。"
    if spawn_offline_rescue_agent "$OFFLINE_PROMPT"; then
      DIAG_TRIGGERED=1
    fi
  else
    log "Skipping offline AI rescue (within 300s cooldown)"
  fi
fi

if [ "$ROLLBACK_OK" -eq 1 ]; then
  if [ "$DIAG_TRIGGERED" -eq 1 ]; then
    MSG="刚才切进新一轮时卡了一下（${ORIG_ERROR}），我已经先退回上一版稳住了，也没动 git，正在自己读日志查原因，一会儿直接告诉你结果"
  else
    MSG="刚才切进新一轮时出了点意外（${ORIG_ERROR}），已经退回上一版稳住了（近期刚触发过一次自检，先暂停自动重查避免循环）"
  fi
elif [ "$DIAG_TRIGGERED" -eq 1 ]; then
  MSG="刚才切进新一轮没通过健康检查（${ORIG_ERROR}），我已经自动拉起自检去查日志定位了，有结果马上跟你说"
else
  MSG="刚才切进新一轮没成功（${ORIG_ERROR}），回退检查也没过，而且已在冷却期内停止自动重试了，可能得麻烦你看一眼 ${STATE_DIR}/reincarnate-worker.log"
fi

send_notify "$MSG"
exit 1
