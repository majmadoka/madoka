#!/usr/bin/env python3
"""Pre-commit / pre-reincarnation leak scanner for open-source Madoka repos.

Scans staged or working-tree repository files for:
1. Forbidden private config / secret / runtime filenames.
2. High-confidence generic secret patterns (API keys, bot tokens, private keys,
   hardcoded personal home directories).
3. Optional local private pattern file (outside git):
   $MADOKA_SECRET_PATTERNS_FILE or ~/.madoka/secret-guard-patterns.txt

Exit code 0 = clean, 1 = leak(s) detected, 2 = usage/runtime error.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass

ALLOW_MARKER = "secret-guard: allow"

FORBIDDEN_EXACT_NAMES = {
    "madoka.toml",
    "kovi.conf.toml",
    "kovi.plugin.toml",
    ".env",
    "credentials.json",
    "credential.json",
    "token.json",
    "telegram_access.json",
    "id_rsa",
    "id_ed25519",
    "id_ecdsa",
}

FORBIDDEN_EXTENSIONS = {
    ".pem",
    ".key",
    ".p12",
    ".pfx",
    ".db",
    ".sqlite",
    ".sqlite3",
    ".log",
}

FORBIDDEN_TOP_DIRS = {
    "data",
    "guest_home",
    "bin",
    ".madoka",
}

# Placeholder snippets explicitly allowed in docs/examples/tests.
PLACEHOLDER_HINTS = (
    "your_",
    "your-",
    "replace_me",
    "replace-me",
    "changeme",
    "change-me",
    "change_me",
    "example",
    "placeholder",
    "dummy",
    "fake",
    "abcdef",
    "123456789:aah_abcdef",
    "<your",
    "${",
    "{{",
    "/users/your",
    "/users/<",
    "/users/alice",
    "/users/bob",
    "/users/user",
    "/users/example",
)

GENERIC_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("private-key-block", re.compile(r"-----BEGIN (?:RSA |OPENSSH |EC |DSA |PGP )?PRIVATE KEY-----")),
    ("telegram-bot-token", re.compile(r"\b\d{8,12}:[A-Za-z0-9_-]{30,55}\b")),
    ("anthropic-api-key", re.compile(r"\bsk-ant-[A-Za-z0-9_-]{20,}\b")),
    ("openai-api-key", re.compile(r"\bsk-(?:proj-|live-|svcacct-)?[A-Za-z0-9_-]{24,}\b")),
    ("google-api-key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
    ("github-token", re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b")),
    ("aws-access-key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("slack-token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b")),
    ("personal-macos-home-path", re.compile(r"/Users/[A-Za-z0-9._-]{2,}/")),
    (
        "hardcoded-secret-assignment",
        re.compile(
            r"""(?i)\b(?:bot_token|access_token|api_key|secret_key|private_key|password)\s*[:=]\s*["']([^"'\s]{12,})["']"""
        ),
    ),
]


@dataclass
class Finding:
    path: str
    line: int
    rule: str
    detail: str


@dataclass
class LocalRule:
    label: str
    mode: str  # "literal", "iliteral", "regex"
    value: str
    compiled: re.Pattern[str] | None = None


def is_placeholder_context(line: str, matched: str) -> bool:
    low_match = matched.lower()
    low_line = line.lower()
    if any(h in low_match for h in PLACEHOLDER_HINTS) or matched.endswith("..."):
        return True
    if "example" in low_line and ("token" in low_line or "key" in low_line) and (
        "..." in matched or "xxx" in low_match or "0000" in low_match
    ):
        return True
    return False


def check_forbidden_path(rel_path: str) -> str | None:
    p = pathlib.PurePosixPath(rel_path.replace("\\", "/"))
    parts = p.parts
    if not parts:
        return None
    if parts[0] in FORBIDDEN_TOP_DIRS:
        return f"forbidden runtime directory '{parts[0]}/'"
    name = p.name
    lower_name = name.lower()
    if lower_name in FORBIDDEN_EXACT_NAMES:
        return f"forbidden private file '{name}'"
    if lower_name.startswith(".env.") and lower_name not in {".env.example", ".env.sample", ".env.template"}:
        return f"forbidden env file '{name}'"
    if lower_name.endswith(".env") and lower_name not in {"example.env", "sample.env"}:
        return f"forbidden env file '{name}'"
    if p.suffix.lower() in FORBIDDEN_EXTENSIONS:
        return f"forbidden secret/state extension '{p.suffix}'"
    return None


def _real_home_dir() -> pathlib.Path:
    env_home = os.environ.get("MADOKA_REAL_HOME", "").strip()
    if env_home:
        return pathlib.Path(env_home).expanduser()
    try:
        import pwd

        pw_dir = pwd.getpwuid(os.getuid()).pw_dir
        if pw_dir:
            return pathlib.Path(pw_dir)
    except Exception:
        pass
    return pathlib.Path.home()


def default_local_patterns_path() -> pathlib.Path:
    env_p = os.environ.get("MADOKA_SECRET_PATTERNS_FILE", "").strip()
    if env_p:
        return pathlib.Path(env_p).expanduser()
    return _real_home_dir() / ".madoka" / "secret-guard-patterns.txt"


def load_local_rules(path: pathlib.Path) -> list[LocalRule]:
    if not path.is_file():
        return []
    rules: list[LocalRule] = []
    for idx, raw in enumerate(path.read_text(encoding="utf-8", errors="ignore").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        label = f"local-rule#{idx}"
        body = line
        if "::" in line and not line.startswith(("regex:", "lit:", "literal:", "il:", "iliteral:")):
            maybe_label, rest = line.split("::", 1)
            if maybe_label.strip() and rest.strip():
                label = f"local:{maybe_label.strip()}"
                body = rest.strip()
        if body.startswith("regex:"):
            expr = body[len("regex:") :].strip()
            if expr:
                rules.append(LocalRule(label=label, mode="regex", value=expr, compiled=re.compile(expr)))
        elif body.startswith("il:"):
            val = body[3:].strip()
            if val:
                rules.append(LocalRule(label=label, mode="iliteral", value=val.lower()))
        elif body.startswith("iliteral:"):
            val = body[len("iliteral:") :].strip()
            if val:
                rules.append(LocalRule(label=label, mode="iliteral", value=val.lower()))
        elif body.startswith("lit:"):
            val = body[4:].strip()
            if val:
                rules.append(LocalRule(label=label, mode="literal", value=val))
        elif body.startswith("literal:"):
            val = body[len("literal:") :].strip()
            if val:
                rules.append(LocalRule(label=label, mode="literal", value=val))
        else:
            rules.append(LocalRule(label=label, mode="literal", value=body))
    return rules


def scan_text(rel_path: str, content: str, local_rules: list[LocalRule]) -> list[Finding]:
    findings: list[Finding] = []
    for lineno, line in enumerate(content.splitlines(), start=1):
        if ALLOW_MARKER in line:
            continue
        for rule_name, pat in GENERIC_PATTERNS:
            m = pat.search(line)
            if not m:
                continue
            matched = m.group(1) if (rule_name == "hardcoded-secret-assignment" and m.lastindex) else m.group(0)
            if is_placeholder_context(line, matched):
                continue
            redacted = matched[:4] + "..." + matched[-2:] if len(matched) > 10 else "***"
            findings.append(Finding(rel_path, lineno, rule_name, f"matched pattern ({redacted})"))

        low_line = line.lower()
        for lr in local_rules:
            hit = False
            if lr.mode == "literal":
                hit = lr.value in line
            elif lr.mode == "iliteral":
                hit = lr.value in low_line
            elif lr.mode == "regex" and lr.compiled is not None:
                hit = bool(lr.compiled.search(line))
            if hit:
                findings.append(
                    Finding(rel_path, lineno, lr.label, "matched private local guard rule (value redacted)")
                )
    return findings


def git_run(repo: pathlib.Path, args: list[str]) -> bytes:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        check=True,
    )
    return proc.stdout


def collect_target_files(repo: pathlib.Path, mode: str) -> list[str]:
    if mode == "staged":
        out = git_run(repo, ["diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z"])
        return [p for p in out.decode("utf-8", errors="ignore").split("\0") if p]
    if mode == "all":
        out = git_run(repo, ["ls-files", "-z"])
        return [p for p in out.decode("utf-8", errors="ignore").split("\0") if p]
    # worktree: modified/staged tracked files + untracked non-ignored files
    tracked = git_run(repo, ["diff", "--name-only", "--diff-filter=ACMR", "HEAD", "-z"])
    untracked = git_run(repo, ["ls-files", "--others", "--exclude-standard", "-z"])
    seen: dict[str, None] = {}
    for raw in (tracked, untracked):
        for p in raw.decode("utf-8", errors="ignore").split("\0"):
            if p:
                seen[p] = None
    return list(seen.keys())


def read_file_bytes(repo: pathlib.Path, rel_path: str, mode: str) -> bytes | None:
    if mode == "staged":
        try:
            return git_run(repo, ["show", f":{rel_path}"])
        except subprocess.CalledProcessError:
            return None
    full = repo / rel_path
    if not full.is_file():
        return None
    try:
        return full.read_bytes()
    except OSError:
        return None


def scan_repo(repo: pathlib.Path, mode: str, local_rules: list[LocalRule]) -> list[Finding]:
    findings: list[Finding] = []
    files = collect_target_files(repo, mode)
    for rel in files:
        bad_path = check_forbidden_path(rel)
        if bad_path:
            findings.append(Finding(rel, 0, "forbidden-path", bad_path))
            continue
        data = read_file_bytes(repo, rel, mode)
        if data is None or b"\x00" in data[:8192]:
            continue
        # Skip scanning secret-guard.py itself for regex definition lines while still enforcing local rules.
        text = data.decode("utf-8", errors="ignore")
        if rel.endswith("scripts/core/secret-guard.py"):
            for lineno, line in enumerate(text.splitlines(), start=1):
                if ALLOW_MARKER in line:
                    continue
                low_line = line.lower()
                for lr in local_rules:
                    hit = (
                        (lr.mode == "literal" and lr.value in line)
                        or (lr.mode == "iliteral" and lr.value in low_line)
                        or (lr.mode == "regex" and lr.compiled is not None and bool(lr.compiled.search(line)))
                    )
                    if hit:
                        findings.append(
                            Finding(rel, lineno, lr.label, "matched private local guard rule (value redacted)")
                        )
            continue
        findings.extend(scan_text(rel, text, local_rules))
    return findings


def self_test() -> int:
    with tempfile.TemporaryDirectory(prefix="secret-guard-test-") as td:
        p = pathlib.Path(td) / "patterns.txt"
        p.write_text("owner_qq::9988776655\nil:SecretNickName\nregex:corp-[0-9]{4}\n", encoding="utf-8")
        rules = load_local_rules(p)
        assert len(rules) == 3

        assert check_forbidden_path("madoka.toml") is not None
        assert check_forbidden_path("madoka.example.toml") is None
        assert check_forbidden_path(".env.prod") is not None
        assert check_forbidden_path(".env.example") is None
        assert check_forbidden_path("data/state.json") is not None

        f1 = scan_text("src/demo.rs", 'let tok = "123456789:AAH_real_secret_token_payload_987654321";', rules)
        assert any(f.rule == "telegram-bot-token" for f in f1), f1

        f2 = scan_text("src/demo.rs", 'let tok = "123456789:AAH_abcdefghijklmnopqrstuvwxyz123";', rules)
        assert not f2, f2

        f3 = scan_text("src/demo.rs", 'let id = "9988776655";\nlet x = "secretnickname";\nlet c = "corp-2026";', rules)
        assert len(f3) == 3, f3

        f4 = scan_text("src/demo.rs", 'let p = "/Users/alice/project";', rules)
        assert not f4, f4

        f5 = scan_text("src/demo.rs", 'let p = "/Users/realperson/project";', rules)
        assert any(f.rule == "personal-macos-home-path" for f in f5), f5

        f6 = scan_text("src/demo.rs", 'let p = "/Users/realperson/project"; // secret-guard: allow', rules)
        assert not f6, f6

    print("SECRET_GUARD_SELF_TEST_PASS")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Open-source leak guard for Madoka repo")
    parser.add_argument("--repo", default=".", help="Git repository root")
    parser.add_argument(
        "--mode",
        choices=("worktree", "staged", "all"),
        default="worktree",
        help="Scan modified+untracked worktree files, staged files, or all tracked files",
    )
    parser.add_argument("--patterns-file", help="Override local private patterns file")
    parser.add_argument("--self-test", action="store_true", help="Run built-in self-test")
    args = parser.parse_args()

    if args.self_test:
        return self_test()

    repo = pathlib.Path(args.repo).resolve()
    patterns_path = pathlib.Path(args.patterns_file).expanduser() if args.patterns_file else default_local_patterns_path()
    local_rules = load_local_rules(patterns_path)

    try:
        findings = scan_repo(repo, args.mode, local_rules)
    except subprocess.CalledProcessError as exc:
        print(f"ERROR: git command failed: {exc}", file=sys.stderr)
        return 2

    if findings:
        print(f"SECRET_GUARD_FAILED: found {len(findings)} potential leak(s):", file=sys.stderr)
        for f in findings:
            loc = f"{f.path}:{f.line}" if f.line > 0 else f.path
            print(f"  - [{f.rule}] {loc} — {f.detail}", file=sys.stderr)
        return 1

    print(
        f"SECRET_GUARD_PASS (mode={args.mode}, local_rules={len(local_rules)})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
