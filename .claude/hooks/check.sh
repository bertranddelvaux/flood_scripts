#!/usr/bin/env bash
# Stop hook: compile changed Python files, then run the unit tests (~5s).
# Skips when the working tree is unchanged since the last passing check.
# Exit 2 + stderr blocks the stop so Claude sees and fixes the failure.
set -u
cd "$(git rev-parse --show-toplevel)" || exit 0
PY=.venv/bin/python
[ -x "$PY" ] || exit 0

# Tracked .py changed vs HEAD, plus untracked (not ignored) .py files.
changed=$( { git diff --name-only HEAD -- '*.py'; git ls-files --others --exclude-standard -- '*.py'; } | sort -u)

# Fingerprint of the whole tree state vs HEAD (the repo always has untracked noise,
# so "nothing changed" means "same state as the last passing check").
stamp_file="$(git rev-parse --git-dir)/claude-check.stamp"
fp=$( { git rev-parse HEAD; git diff HEAD; git status --porcelain;
        for f in $changed; do [ -f "$f" ] && stat -f '%m %N' "$f"; done; } | shasum | cut -d' ' -f1)
[ -f "$stamp_file" ] && [ "$(cat "$stamp_file")" = "$fp" ] && exit 0

if [ -n "$changed" ]; then
  # compile() in memory: checks syntax without writing .pyc files
  echo "$changed" | "$PY" -c '
import sys
bad = 0
for f in filter(None, sys.stdin.read().split()):
    try:
        compile(open(f, "rb").read(), f, "exec")
    except FileNotFoundError:
        pass
    except SyntaxError as e:
        print(f"{f}:{e.lineno}: {e.msg}", file=sys.stderr); bad = 1
sys.exit(bad)' || exit 2
fi

out=$("$PY" -m pytest tests -q -x -p no:cacheprovider 2>&1) || { echo "$out" | tail -40 >&2; exit 2; }
echo "$fp" > "$stamp_file"
exit 0
