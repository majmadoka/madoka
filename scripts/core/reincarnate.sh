#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="${MADOKA_PROJECT_DIR:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
_resolve_real_home() {
  if [ -n "${MADOKA_REAL_HOME:-}" ] && [ -d "$MADOKA_REAL_HOME" ]; then
    printf '%s' "$MADOKA_REAL_HOME"
    return
  fi
  # Shared-group owner turns run under guest_home as HOME so the CLI can access
  # the shared conversation DB; resolve the real account home from passwd so
  # LaunchAgents lookup, cargo/gh config, and secret-guard local rules still work.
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
RELEASES_DIR="$STATE_DIR/releases"
BACKUPS_DIR="$STATE_DIR/backups"
BIN_DIR="$PROJECT_DIR/bin"
LIVE_BIN="$BIN_DIR/madoka"
LOCK_DIR="$STATE_DIR/reincarnate.lock"
JOB_FILE="$STATE_DIR/reincarnate-job.json"
PID_FILE="${MADOKA_PID_FILE:-$STATE_DIR/madoka.pid}"
WORKER_SCRIPT="$SCRIPT_DIR/reincarnate-worker.sh"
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
SYSTEMD_SCOPE="${MADOKA_SYSTEMD_SCOPE:-auto}"
WORKER_LABEL="${SERVICE_LABEL}.reincarnate"
WORKER_PLIST="$STATE_DIR/${WORKER_LABEL}.plist"
UID_NUM="$(id -u)"

_detect_systemd_scope() {
  if [ "$SYSTEMD_SCOPE" = "user" ] || [ "$SYSTEMD_SCOPE" = "system" ]; then
    printf '%s' "$SYSTEMD_SCOPE"
    return
  fi
  if command -v systemctl >/dev/null 2>&1; then
    local st
    st="$(systemctl --user show "$SYSTEMD_UNIT" -p LoadState --value 2>/dev/null || true)"
    if [ "$st" = "loaded" ]; then
      printf '%s' "user"
      return
    fi
    st="$(systemctl show "$SYSTEMD_UNIT" -p LoadState --value 2>/dev/null || true)"
    if [ "$st" = "loaded" ]; then
      printf '%s' "system"
      return
    fi
  fi
  printf '%s' "user"
}

_detect_service_manager() {
  if [ -n "${MADOKA_SERVICE_MANAGER:-}" ]; then
    printf '%s' "$MADOKA_SERVICE_MANAGER"
    return
  fi
  if [ "$OS_NAME" = "Darwin" ] && command -v launchctl >/dev/null 2>&1; then
    if [ -f "$SERVICE_PLIST" ] || launchctl list "$SERVICE_LABEL" >/dev/null 2>&1; then
      printf '%s' "launchd"
      return
    fi
  fi
  if [ "$OS_NAME" = "Linux" ] && command -v systemctl >/dev/null 2>&1; then
    local st
    st="$(systemctl --user show "$SYSTEMD_UNIT" -p LoadState --value 2>/dev/null || true)"
    if [ "$st" = "loaded" ]; then
      printf '%s' "systemd"
      return
    fi
    st="$(systemctl show "$SYSTEMD_UNIT" -p LoadState --value 2>/dev/null || true)"
    if [ "$st" = "loaded" ]; then
      printf '%s' "systemd"
      return
    fi
  fi
  printf '%s' "pidfile"
}

SERVICE_MANAGER="$(_detect_service_manager)"
RESOLVED_SYSTEMD_SCOPE="$(_detect_systemd_scope)"

mkdir -p "$STATE_DIR" "$RELEASES_DIR" "$BACKUPS_DIR" "$BIN_DIR"

usage() {
  cat <<'EOF'
Usage: reincarnate.sh <command> [options]

Cross-platform service managers (auto-detected, override with MADOKA_SERVICE_MANAGER):
  - launchd  (macOS LaunchAgent plist)
  - systemd  (Linux systemd user/system unit; MADOKA_SYSTEMD_UNIT=madoka.service)
  - pidfile  (generic Linux/BSD/WSL/container background process via madoka.pid)

Commands:
  status
      Show running madoka PID, service manager, live binary target, OneBot connection, and recent releases.

  guard [--mode worktree|staged|all]
      Run open-source leak / secret guard scan against the repository.

  build [--skip-tests] [--skip-guard]
      Run secret-guard precheck, snapshot current known-good binary, run cargo test &
      cargo build --release, stage into releases/<id>/madoka, and run --check.
      Zero impact on live service. Prints RELEASE_ID=<id> on success.

  launch [--release <id>] [--reason <text>] [--commit-msg|-m <msg>] [--no-git]
         [--notify-qq <qq> | --notify-group <gid> | --notify-tg <chat_id|auto>]
         [--resume <prompt>] [--drain-secs <n>]
      Hand off atomic switch + graceful drain + restart + healthcheck + auto-rollback +
      post-success secret-checked git commit & push + QQ/Telegram notify to a detached
      worker (launchd / systemd-run / detached background process). Returns immediately.
      Note: when the git working tree has uncommitted changes, --commit-msg / -m is required
      unless --no-git is explicitly passed.

  rollback [--to <release_id>] [--reason <text>]
           [--notify-qq <qq> | --notify-group <gid> | --notify-tg <chat_id|auto>]
           [--drain-secs <n>]
      Roll back live binary to last_good (or specified release_id) via detached worker.

  stop-children [--grace <secs>]
      Gracefully stop child processes (e.g. hung agy workers) of current madoka without restarting madoka.

  notify --message <text> [--notify-qq <qq> | --notify-group <gid> | --notify-tg <chat_id|auto>]
      Send a plain-text notification via OneBot HTTP API (QQ) or Telegram Bot API.
EOF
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

get_configured_program() {
  case "$SERVICE_MANAGER" in
    launchd)
      if [ -x /usr/libexec/PlistBuddy ] && [ -f "$SERVICE_PLIST" ]; then
        /usr/libexec/PlistBuddy -c 'Print :ProgramArguments:0' "$SERVICE_PLIST" 2>/dev/null || true
      fi
      ;;
    systemd)
      local raw
      raw="$(_systemctl_cmd show "$SYSTEMD_UNIT" -p ExecStart --value 2>/dev/null || true)"
      if [[ "$raw" =~ path=([^[:space:];]+) ]]; then
        printf '%s' "${BASH_REMATCH[1]}"
      fi
      ;;
    pidfile|*)
      if [ -L "$LIVE_BIN" ] || [ -x "$LIVE_BIN" ]; then
        printf '%s' "$LIVE_BIN"
      fi
      ;;
  esac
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

find_ancestor_agy_pid() {
  local p="$$"
  while [ -n "$p" ] && [ "$p" -gt 1 ]; do
    local cmd
    cmd="$(ps -o command= -p "$p" 2>/dev/null || ps -o args= -p "$p" 2>/dev/null || true)"
    if [[ "$cmd" == *"/agy "* ]] || [[ "$cmd" == *"/agy" ]]; then
      echo "$p"
      return 0
    fi
    p="$(ps -o ppid= -p "$p" 2>/dev/null | tr -d ' ' || true)"
  done
  echo ""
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

read_tg_default_owner() {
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

candidates = []
if os.environ.get("MADOKA_CONFIG"):
    candidates.append(pathlib.Path(os.environ["MADOKA_CONFIG"]).expanduser())
candidates.append(pathlib.Path(sys.argv[1]))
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
        if section == "telegram" and "=" in line:
            k, v = [x.strip() for x in line.split("=", 1)]
            if k == "owner_ids":
                nums = re.findall(r'-?\d+', v)
                if nums:
                    print(nums[0])
                    sys.exit(0)
    break
PY
}

send_tg_notify() {
  local msg="$1"
  local chat_id="${2:-}"
  python3 - "$PROJECT_DIR/madoka.toml" "$chat_id" "$msg" <<'PY'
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

cfg_path, raw_chat_id, msg = sys.argv[1], sys.argv[2].strip(), sys.argv[3]
token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
api_base = os.environ.get("TELEGRAM_API_BASE", "").strip() or "https://api.telegram.org"
proxy = os.environ.get("HTTPS_PROXY", "").strip() or os.environ.get("https_proxy", "").strip()
default_owner = ""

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
            elif k == "owner_ids" and not default_owner:
                nums = re.findall(r'-?\d+', v)
                if nums:
                    default_owner = nums[0]
    break

target = default_owner if (not raw_chat_id or raw_chat_id == "auto") else raw_chat_id
if not token or not target:
    sys.stderr.write("ERROR: Missing Telegram bot_token or target chat_id\n")
    sys.exit(1)

url = f"{api_base.rstrip('/')}/bot{token}/sendMessage"
payload = json.dumps({"chat_id": int(target), "text": msg}).encode("utf-8")
req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
handlers = [urllib.request.ProxyHandler({"http": proxy, "https": proxy})] if proxy else []
opener = urllib.request.build_opener(*handlers)
with opener.open(req, timeout=15) as resp:
    body = json.loads(resp.read().decode("utf-8", errors="ignore"))
    if not body.get("ok"):
        sys.stderr.write(f"ERROR: Telegram sendMessage failed: {body}\n")
        sys.exit(1)
PY
}

send_qq_notify() {
  local msg="$1"
  local notify_type="${2:-private}"
  local notify_target="${3:-}"

  local conf_lines
  conf_lines="$(read_kovi_conf)"
  local main_admin host ws_port token
  main_admin="$(echo "$conf_lines" | sed -n '1p')"
  host="$(echo "$conf_lines" | sed -n '2p')"
  ws_port="$(echo "$conf_lines" | sed -n '3p')"
  token="$(echo "$conf_lines" | sed -n '4p')"

  local http_port="${ONEBOT_HTTP_PORT:-$((ws_port - 1))}"
  local base_url="${ONEBOT_HTTP_URL:-http://${host}:${http_port}}"
  if [ -z "$notify_target" ]; then
    notify_target="$main_admin"
  fi

  python3 - "$base_url" "$token" "$notify_type" "$notify_target" "$msg" <<'PY'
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
}

run_secret_guard() {
  local mode="${1:-worktree}"
  if [ ! -f "$SECRET_GUARD" ]; then
    echo "WARNING: secret-guard.py not found at $SECRET_GUARD, skipping." >&2
    return 0
  fi
  echo "[guard] Running open-source leak check (mode=$mode)..."
  python3 "$SECRET_GUARD" --repo "$PROJECT_DIR" --mode "$mode"
}

git_has_changes() {
  if ! git -C "$PROJECT_DIR" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    return 1
  fi
  [ -n "$(git -C "$PROJECT_DIR" status --porcelain 2>/dev/null || true)" ]
}

check_lock_not_active() {
  if [ -d "$LOCK_DIR" ]; then
    local lock_pid=""
    if [ -f "$LOCK_DIR/pid" ]; then
      lock_pid="$(cat "$LOCK_DIR/pid" 2>/dev/null || true)"
    fi
    if [ -n "$lock_pid" ] && kill -0 "$lock_pid" 2>/dev/null; then
      echo "ERROR: Another reincarnation worker is already running (PID $lock_pid)." >&2
      exit 1
    else
      rm -rf "$LOCK_DIR"
    fi
  fi
}

cmd_guard() {
  local mode="worktree"
  while [ $# -gt 0 ]; do
    case "$1" in
      --mode) mode="$2"; shift 2 ;;
      *) echo "Unknown guard option: $1" >&2; exit 2 ;;
    esac
  done
  run_secret_guard "$mode"
}

cmd_status() {
  local pid configured_prog
  pid="$(get_service_pid)"
  configured_prog="$(get_configured_program)"
  echo "platform=$OS_NAME"
  echo "service_manager=$SERVICE_MANAGER"
  if [ "$SERVICE_MANAGER" = "systemd" ]; then
    echo "service_unit=$SYSTEMD_UNIT ($RESOLVED_SYSTEMD_SCOPE)"
  elif [ "$SERVICE_MANAGER" = "launchd" ]; then
    echo "service_label=$SERVICE_LABEL"
  else
    echo "pid_file=$PID_FILE"
  fi
  echo "service_pid=${pid:-NOT_RUNNING}"
  if [ -L "$LIVE_BIN" ]; then
    echo "live_bin=$LIVE_BIN -> $(readlink "$LIVE_BIN")"
  elif [ -f "$LIVE_BIN" ]; then
    echo "live_bin=$LIVE_BIN (regular file)"
  else
    echo "live_bin=UNSET"
  fi
  echo "configured_program=${configured_prog:-UNKNOWN}"
  if [ -L "$RELEASES_DIR/last_good" ]; then
    echo "last_good=$(readlink "$RELEASES_DIR/last_good")"
  else
    echo "last_good=NONE"
  fi
  if [ -n "$pid" ]; then
    local ws_port
    ws_port="$(read_kovi_conf | sed -n '3p')"
    if [ -n "$ws_port" ] && port_is_connected "$pid" "$ws_port"; then
      echo "onebot_ws=CONNECTED (port $ws_port)"
    else
      echo "onebot_ws=DISCONNECTED (port ${ws_port:-unset})"
    fi
    local children
    children="$(list_child_pids "$pid" | tr '\n' ' ' || true)"
    echo "child_pids=${children:-none}"
  fi
  if [ -d "$LOCK_DIR" ]; then
    echo "reincarnate_lock=ACTIVE (pid=$(cat "$LOCK_DIR/pid" 2>/dev/null || echo '?'))"
  else
    echo "reincarnate_lock=IDLE"
  fi
  echo "recent_releases:"
  ls -1t "$RELEASES_DIR" 2>/dev/null | grep -v '^last_good$' | head -n 6 | sed 's/^/  - /' || true
}

cmd_build() {
  local skip_tests=0
  local skip_guard=0
  while [ $# -gt 0 ]; do
    case "$1" in
      --skip-tests) skip_tests=1; shift ;;
      --skip-guard) skip_guard=1; shift ;;
      *) echo "Unknown build option: $1" >&2; exit 2 ;;
    esac
  done

  check_lock_not_active

  if [ "$skip_guard" -eq 0 ]; then
    run_secret_guard worktree
  fi

  # Ensure current live binary is backed up BEFORE cargo build touches target/release/madoka
  local current_prog
  current_prog="$(get_configured_program)"
  if [ -z "$current_prog" ]; then
    current_prog="$PROJECT_DIR/target/release/madoka"
  fi
  if [ ! -L "$RELEASES_DIR/last_good" ] && [ -x "$current_prog" ]; then
    local seed_id="baseline-$(date +%Y%m%d-%H%M%S)"
    local seed_dir="$RELEASES_DIR/$seed_id"
    mkdir -p "$seed_dir"
    cp -p "$current_prog" "$seed_dir/madoka"
    cp -p "$PROJECT_DIR/madoka.toml" "$seed_dir/madoka.toml" 2>/dev/null || true
    cp -p "$PROJECT_DIR/kovi.conf.toml" "$seed_dir/kovi.conf.toml" 2>/dev/null || true
    ln -sfn "$seed_dir" "$RELEASES_DIR/last_good"
    echo "Seeded baseline release: $seed_id"
  fi

  cd "$PROJECT_DIR"
  if [ "$skip_tests" -eq 0 ]; then
    echo "[build] Running cargo test..."
    cargo test
  fi

  echo "[build] Running cargo build --release..."
  cargo build --release

  local release_id="rel-$(date +%Y%m%d-%H%M%S)"
  local release_dir="$RELEASES_DIR/$release_id"
  mkdir -p "$release_dir"
  cp -p "$PROJECT_DIR/target/release/madoka" "$release_dir/madoka"
  chmod +x "$release_dir/madoka"
  cp -p "$PROJECT_DIR/madoka.toml" "$release_dir/madoka.toml" 2>/dev/null || true
  cp -p "$PROJECT_DIR/kovi.conf.toml" "$release_dir/kovi.conf.toml" 2>/dev/null || true

  echo "[build] Running binary self-check (--check)..."
  (cd "$PROJECT_DIR" && "$release_dir/madoka" --check)

  echo "RELEASE_ID=$release_id"
  echo "STAGED_BIN=$release_dir/madoka"
}

write_worker_plist() {
  local bash_bin
  bash_bin="$(command -v bash || echo /bin/bash)"
  cat > "$WORKER_PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${WORKER_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>${bash_bin}</string>
    <string>${WORKER_SCRIPT}</string>
    <string>${JOB_FILE}</string>
  </array>
  <key>WorkingDirectory</key>
  <string>${PROJECT_DIR}</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>HOME</key>
    <string>${USER_HOME}</string>
    <key>PATH</key>
    <string>${PATH}</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <false/>
  <key>StandardOutPath</key>
  <string>${STATE_DIR}/reincarnate-worker.log</string>
  <key>StandardErrorPath</key>
  <string>${STATE_DIR}/reincarnate-worker.log</string>
</dict>
</plist>
EOF
}

spawn_detached_worker() {
  local worker_log="$STATE_DIR/reincarnate-worker.log"
  if [ "$SERVICE_MANAGER" = "launchd" ] && command -v launchctl >/dev/null 2>&1; then
    write_worker_plist
    launchctl bootout "gui/${UID_NUM}/${WORKER_LABEL}" >/dev/null 2>&1 || true
    launchctl bootstrap "gui/${UID_NUM}" "$WORKER_PLIST"
    return 0
  fi

  if [ "$SERVICE_MANAGER" = "systemd" ] && command -v systemd-run >/dev/null 2>&1; then
    local unit_name="madoka-reincarnate-$(date +%s)"
    local sd_args=(--unit "$unit_name" --collect --working-directory "$PROJECT_DIR" -p "StandardOutput=append:${worker_log}" -p "StandardError=append:${worker_log}")
    if [ "$RESOLVED_SYSTEMD_SCOPE" = "user" ]; then
      if systemd-run --user "${sd_args[@]}" /usr/bin/env bash "$WORKER_SCRIPT" "$JOB_FILE" >/dev/null 2>&1; then
        return 0
      fi
    else
      if systemd-run "${sd_args[@]}" /usr/bin/env bash "$WORKER_SCRIPT" "$JOB_FILE" >/dev/null 2>&1; then
        return 0
      fi
    fi
  fi

  # Universal POSIX detached fallback (survives parent shell & service exit)
  python3 - "$WORKER_SCRIPT" "$JOB_FILE" "$PROJECT_DIR" "$worker_log" <<'PY'
import os, subprocess, sys
worker_script, job_file, cwd, log_path = sys.argv[1:5]
with open(log_path, "ab") as logf:
    subprocess.Popen(
        ["bash", worker_script, job_file],
        cwd=cwd,
        stdin=subprocess.DEVNULL,
        stdout=logf,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        close_fds=True,
    )
PY
}

launch_worker_job() {
  local action="$1"
  local release_id="$2"
  local staged_bin="$3"
  local backup_bin="$4"
  local reason="$5"
  local notify_type="$6"
  local notify_target="$7"
  local drain_secs="$8"
  local resume_prompt="${9:-}"
  local commit_msg="${10:-}"
  local auto_git_push="${11:-false}"

  check_lock_not_active

  local old_pid trigger_agy_pid started_at
  old_pid="$(get_service_pid)"
  trigger_agy_pid="$(find_ancestor_agy_pid)"
  started_at="$(date +%s)"

  if [ "$notify_type" = "telegram" ]; then
    if [ -z "$notify_target" ] || [ "$notify_target" = "auto" ]; then
      notify_target="$(read_tg_default_owner)"
    fi
    if [ -z "$notify_target" ]; then
      echo "ERROR: Telegram notify target not specified and [telegram].owner_ids is empty." >&2
      exit 1
    fi
  elif [ -z "$notify_target" ]; then
    notify_target="$(read_kovi_conf | sed -n '1p')"
  fi

  python3 - "$JOB_FILE" \
    "$action" "$release_id" "$staged_bin" "$backup_bin" \
    "$old_pid" "$trigger_agy_pid" "$reason" "$notify_type" \
    "$notify_target" "$resume_prompt" "$commit_msg" \
    "$auto_git_push" "$drain_secs" "$started_at" \
    "$SERVICE_MANAGER" "$RESOLVED_SYSTEMD_SCOPE" <<'PY'
import json, sys

(
    job_file,
    action,
    release_id,
    staged_bin,
    backup_bin,
    old_pid,
    trigger_agy_pid,
    reason,
    notify_type,
    notify_target,
    resume_prompt,
    commit_msg,
    auto_git_push,
    drain_secs,
    started_at,
    service_manager,
    systemd_scope,
) = sys.argv[1:18]

payload = {
    "action": action,
    "release_id": release_id,
    "staged_bin": staged_bin,
    "backup_bin": backup_bin,
    "old_pid": old_pid,
    "trigger_agy_pid": trigger_agy_pid,
    "reason": reason,
    "notify_type": notify_type,
    "notify_target": notify_target,
    "resume_prompt": resume_prompt,
    "commit_msg": commit_msg,
    "auto_git_push": auto_git_push.lower() == "true",
    "drain_secs": int(drain_secs or 0),
    "started_at": int(started_at or 0),
    "service_manager": service_manager,
    "systemd_scope": systemd_scope,
}
with open(job_file, "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False, indent=2)
    f.write("\n")
PY

  spawn_detached_worker

  echo "REINCARNATE_LAUNCHED=true"
  echo "SERVICE_MANAGER=$SERVICE_MANAGER"
  echo "ACTION=$action"
  echo "RELEASE_ID=$release_id"
  echo "NOTIFY=${notify_type}:${notify_target}"
  echo "AUTO_GIT_PUSH=$auto_git_push"
  echo "OLD_PID=${old_pid:-none}"
  echo "TRIGGER_AGY_PID=${trigger_agy_pid:-none}"
  echo "WORKER_LOG=$STATE_DIR/reincarnate-worker.log"
}

cmd_launch() {
  local release_id=""
  local reason="常规更新"
  local notify_type="private"
  local notify_target=""
  local drain_secs=0
  local resume_prompt=""
  local commit_msg=""
  local no_git=0

  while [ $# -gt 0 ]; do
    case "$1" in
      --release) release_id="$2"; shift 2 ;;
      --reason) reason="$2"; shift 2 ;;
      --commit-msg|-m) commit_msg="$2"; shift 2 ;;
      --no-git) no_git=1; shift ;;
      --notify-qq) notify_type="private"; notify_target="$2"; shift 2 ;;
      --notify-group) notify_type="group"; notify_target="$2"; shift 2 ;;
      --notify-tg|--notify-telegram) notify_type="telegram"; notify_target="$2"; shift 2 ;;
      --drain-secs) drain_secs="$2"; shift 2 ;;
      --resume) resume_prompt="$2"; shift 2 ;;
      *) echo "Unknown launch option: $1" >&2; exit 2 ;;
    esac
  done

  if [ -z "$release_id" ]; then
    release_id="$(ls -1t "$RELEASES_DIR" 2>/dev/null | grep '^rel-' | head -n 1 || true)"
  fi
  if [ -z "$release_id" ] || [ ! -x "$RELEASES_DIR/$release_id/madoka" ]; then
    echo "ERROR: Valid staged release not found ($release_id). Run 'reincarnate.sh build' first." >&2
    exit 1
  fi

  local auto_git_push="false"
  if [ "$no_git" -eq 0 ]; then
    if git_has_changes; then
      if [ -z "${commit_msg// /}" ]; then
        echo "ERROR: Uncommitted repository changes detected. Provide --commit-msg \"<msg>\" (or -m \"<msg>\") for post-reincarnation commit+push, or pass --no-git to skip git automation." >&2
        exit 2
      fi
      run_secret_guard worktree
      auto_git_push="true"
    elif [ -n "${commit_msg// /}" ]; then
      # Clean tree with explicit commit_msg: still allow worker to push unpushed commits if any
      auto_git_push="true"
    fi
  fi

  local staged_bin="$RELEASES_DIR/$release_id/madoka"
  local backup_bin=""
  if [ -L "$RELEASES_DIR/last_good" ] && [ -x "$RELEASES_DIR/last_good/madoka" ]; then
    backup_bin="$(readlink "$RELEASES_DIR/last_good")/madoka"
  elif [ -L "$LIVE_BIN" ] && [ -x "$LIVE_BIN" ]; then
    backup_bin="$(readlink "$LIVE_BIN")"
  else
    backup_bin="$(get_configured_program)"
    if [ -z "$backup_bin" ]; then
      backup_bin="$PROJECT_DIR/target/release/madoka"
    fi
  fi

  launch_worker_job "upgrade" "$release_id" "$staged_bin" "$backup_bin" "$reason" "$notify_type" "$notify_target" "$drain_secs" "$resume_prompt" "$commit_msg" "$auto_git_push"
}

cmd_rollback() {
  local target_rel=""
  local reason="手动回退"
  local notify_type="private"
  local notify_target=""
  local drain_secs=0

  while [ $# -gt 0 ]; do
    case "$1" in
      --to) target_rel="$2"; shift 2 ;;
      --reason) reason="$2"; shift 2 ;;
      --notify-qq) notify_type="private"; notify_target="$2"; shift 2 ;;
      --notify-group) notify_type="group"; notify_target="$2"; shift 2 ;;
      --notify-tg|--notify-telegram) notify_type="telegram"; notify_target="$2"; shift 2 ;;
      --drain-secs) drain_secs="$2"; shift 2 ;;
      *) echo "Unknown rollback option: $1" >&2; exit 2 ;;
    esac
  done

  local target_bin=""
  if [ -n "$target_rel" ]; then
    target_bin="$RELEASES_DIR/$target_rel/madoka"
  elif [ -L "$RELEASES_DIR/last_good" ]; then
    target_rel="$(basename "$(readlink "$RELEASES_DIR/last_good")")"
    target_bin="$(readlink "$RELEASES_DIR/last_good")/madoka"
  fi

  if [ -z "$target_bin" ] || [ ! -x "$target_bin" ]; then
    echo "ERROR: Rollback target binary not found ($target_bin)." >&2
    exit 1
  fi

  launch_worker_job "rollback" "$target_rel" "$target_bin" "$target_bin" "$reason" "$notify_type" "$notify_target" "$drain_secs" "" "" "false"
}

cmd_stop_children() {
  local grace=5
  while [ $# -gt 0 ]; do
    case "$1" in
      --grace) grace="$2"; shift 2 ;;
      *) echo "Unknown stop-children option: $1" >&2; exit 2 ;;
    esac
  done

  local pid self_agy
  pid="$(get_service_pid)"
  self_agy="$(find_ancestor_agy_pid)"
  if [ -z "$pid" ]; then
    echo "madoka is not running."
    return 0
  fi

  local targets=()
  for cpid in $(list_child_pids "$pid"); do
    if [ "$cpid" != "$self_agy" ]; then
      targets+=("$cpid")
    fi
  done

  if [ "${#targets[@]}" -eq 0 ]; then
    echo "No other child processes found under madoka (PID $pid)."
    return 0
  fi

  echo "Sending SIGTERM to child PIDs: ${targets[*]}"
  kill -TERM "${targets[@]}" 2>/dev/null || true
  sleep "$grace"
  for cpid in "${targets[@]}"; do
    if kill -0 "$cpid" 2>/dev/null; then
      echo "Force killing lingering child PID $cpid"
      kill -KILL "$cpid" 2>/dev/null || true
    fi
  done
  echo "Done."
}

cmd_notify() {
  local msg=""
  local notify_type="private"
  local notify_target=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --message) msg="$2"; shift 2 ;;
      --notify-qq) notify_type="private"; notify_target="$2"; shift 2 ;;
      --notify-group) notify_type="group"; notify_target="$2"; shift 2 ;;
      --notify-tg|--notify-telegram) notify_type="telegram"; notify_target="$2"; shift 2 ;;
      *) echo "Unknown notify option: $1" >&2; exit 2 ;;
    esac
  done
  if [ -z "$msg" ]; then
    echo "ERROR: --message is required." >&2
    exit 2
  fi
  if [ "$notify_type" = "telegram" ]; then
    send_tg_notify "$msg" "$notify_target"
  else
    send_qq_notify "$msg" "$notify_type" "$notify_target"
  fi
  echo "Notification sent."
}

main() {
  local sub="${1:-}"
  shift || true
  case "$sub" in
    status) cmd_status "$@" ;;
    guard) cmd_guard "$@" ;;
    build) cmd_build "$@" ;;
    launch) cmd_launch "$@" ;;
    rollback) cmd_rollback "$@" ;;
    stop-children) cmd_stop_children "$@" ;;
    notify) cmd_notify "$@" ;;
    -h|--help|"") usage ;;
    *) echo "Unknown command: $sub" >&2; usage; exit 2 ;;
  esac
}

main "$@"
