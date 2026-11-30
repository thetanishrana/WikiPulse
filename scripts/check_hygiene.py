"""Repo hygiene checks, run in CI and as local git hooks. Standard library only.

  python scripts/check_hygiene.py files            tracked files: no AI-tool files, no secrets
  python scripts/check_hygiene.py staged           same, for what is about to be committed
  python scripts/check_hygiene.py message FILE     one commit message file
  python scripts/check_hygiene.py log BASE HEAD    every commit message in BASE..HEAD
                                                   (BASE empty or all zeros = whole history)

Exits 1 and prints every problem if anything fails.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

# Files that belong to AI coding tools must stay local (they are in .gitignore).
AI_PATH = re.compile(
    r"(^|/)("
    r"claude\.md|agents\.md|gemini\.md|\.claude/|\.cursor/|\.cursorrules|\.windsurfrules|"
    r"\.codex/|\.aider[^/]*|\.github/copilot-instructions\.md"
    r")",
    re.IGNORECASE,
)
# AI attribution in commit messages.
AI_MESSAGE = re.compile(
    r"co-authored-by:.*(claude|anthropic|copilot|openai|chatgpt|gemini)"
    r"|generated (with|by) \[?(claude|chatgpt|copilot|gemini)"
    r"|noreply@anthropic\.com|🤖",
    re.IGNORECASE,
)
# Files that must never be tracked.
SECRET_PATH = re.compile(r"(^|/)(\.env|id_rsa[^/]*|[^/]+\.(pem|key|p12|pfx))$")
SECRET_PATH_OK = re.compile(r"(^|/)\.env\.example$")
# Obvious credentials inside tracked files.
SECRET_CONTENT = re.compile(
    r"AKIA[0-9A-Z]{16}"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----"
    r"|gh[pousr]_[A-Za-z0-9]{36,}"
    r"|xox[abprs]-[A-Za-z0-9-]{10,}"
    r"|WIKIPULSE_SALT\s*=\s*[0-9a-fA-F]{16,}"
)
SKIP_CONTENT_SUFFIXES = {".parquet", ".png", ".jpg", ".gif", ".pdf", ".zip", ".gz"}


def check_paths(paths: list[str]) -> list[str]:
    problems = []
    for p in paths:
        if AI_PATH.search(p):
            problems.append(f"AI tool file must not be committed: {p}")
        if SECRET_PATH.search(p) and not SECRET_PATH_OK.search(p):
            problems.append(f"secret-looking file must not be committed: {p}")
    return problems


def check_contents(files: dict[str, str]) -> list[str]:
    return [
        f"possible secret in {path}: {m.group(0)[:12]}…"
        for path, text in files.items()
        if (m := SECRET_CONTENT.search(text))
    ]


def check_message(message: str, label: str = "commit message") -> list[str]:
    return [f"AI attribution in {label}: {m.group(0)!r}" for m in AI_MESSAGE.finditer(message)]


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def _read_all(paths: list[str]) -> dict[str, str]:
    out = {}
    for p in paths:
        f = Path(p)
        if f.suffix.lower() in SKIP_CONTENT_SUFFIXES or not f.is_file():
            continue
        try:
            out[p] = f.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
    return out


def main(argv: list[str]) -> int:
    cmd = argv[1] if len(argv) > 1 else ""
    problems: list[str] = []
    if cmd in {"files", "staged"}:
        listing = _git("ls-files") if cmd == "files" else _git("diff", "--cached", "--name-only", "--diff-filter=AM")
        paths = [p for p in listing.splitlines() if p]
        problems += check_paths(paths)
        problems += check_contents(_read_all(paths))
    elif cmd == "message" and len(argv) == 3:
        problems += check_message(Path(argv[2]).read_text(encoding="utf-8"))
    elif cmd == "log" and len(argv) == 4:
        base, head = argv[2], argv[3]
        rng = head if not base or set(base) == {"0"} else f"{base}..{head}"
        for sha in _git("rev-list", rng).split():
            problems += check_message(_git("log", "-1", "--format=%B", sha), f"commit {sha[:8]}")
    else:
        print(__doc__)
        return 2
    for p in problems:
        print(f"FAIL: {p}")
    if not problems:
        print(f"hygiene ok ({cmd})")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
