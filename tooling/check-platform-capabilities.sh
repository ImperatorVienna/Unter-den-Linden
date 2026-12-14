#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"

# The shipped service: a chat-only platform builds it without default features, desktop with them.
chat_tree="$(cargo tree --offline -p linden-server --no-default-features --edges normal,build --format '{p} {f}')"
desktop_tree="$(cargo tree --offline -p linden-server --edges normal,build --format '{p} {f}')"
# Desktop without code mode: the coding features alone.
coding_tree="$(cargo tree --offline -p linden-server --no-default-features --features coding,local-mcp --edges normal,build --format '{p} {f}')"

reject_chat() {
  local pattern="$1"
  local label="$2"
  if rg -q "$pattern" <<< "$chat_tree"; then
    printf 'chat unexpectedly includes %s\n' "$label" >&2
    exit 1
  fi
}
require_desktop() {
  local pattern="$1"
  local label="$2"
  if ! rg -q "$pattern" <<< "$desktop_tree"; then
    printf 'desktop is missing %s\n' "$label" >&2
    exit 1
  fi
}
reject_desktop() {
  local pattern="$1"
  local label="$2"
  if rg -q "$pattern" <<< "$desktop_tree"; then
    printf 'desktop unexpectedly includes %s\n' "$label" >&2
    exit 1
  fi
}
reject_chat 'linden-code-mode v' 'code mode'
reject_chat 'rquickjs(-sys)? v' 'QuickJS'
reject_chat 'linden-desktop-tools v' 'desktop file tools'
reject_chat 'process-wrap v' 'process-wrap'
reject_chat 'rmcp v[^[:space:]]* .*transport-child-process' 'MCP child-process transport'
reject_chat 'tokio v[^[:space:]]* .*[, ]process([, ]|$)' 'tokio/process'
reject_chat 'portable-pty v' 'PTY support'

require_desktop 'linden-code-mode v' 'code mode'
require_desktop 'rquickjs(-sys)? v' 'QuickJS'
for pattern in 'linden-code-mode v' 'rquickjs(-sys)? v'; do
  if rg -q "$pattern" <<< "$coding_tree"; then
    printf 'desktop without code-mode unexpectedly includes %s\n' "$pattern" >&2
    exit 1
  fi
done

require_desktop 'linden-desktop-tools v' 'desktop file tools'
require_desktop 'process-wrap v' 'process-wrap'
require_desktop 'rmcp v[^[:space:]]* .*transport-child-process' 'MCP child-process transport'
require_desktop 'tokio v[^[:space:]]* .*[, ]process([, ]|$)' 'tokio/process'

printf 'chat and desktop without code-mode exclude linden-code-mode and QuickJS; desktop includes them. Desktop-only dependencies remain isolated.\n'
