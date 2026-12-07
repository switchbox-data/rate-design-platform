#!/usr/bin/env bash
# Install the Playwright MCP server on the dev server, so Claude Code can drive a
# headless browser (open pages, click, fill forms, take screenshots). Run as
# root; idempotent.
#   - first boot:       embedded into user-data.sh by Terraform
#   - existing server:  pushed over SSM by infra/dev-setup.sh
#
# What it installs, for every user:
#   - Node.js (NodeSource apt repo; Ubuntu 22.04's own node is v12, too old)
#   - @playwright/mcp, pinned, as a global npm package
#   - /usr/local/bin/switchbox-playwright-mcp, a launcher holding our flags.
#     Each user's Claude Code registers this launcher (infra/ensure-workspace.sh,
#     run by `just dev-login`), so flags can change here without touching
#     anyone's config.
#
# The browser is the Google Chrome that user-data.sh installs, so nobody has to
# download Playwright's own browsers.
#
# Environment:
#   PLAYWRIGHT_MCP_VERSION  @playwright/mcp version (default below)
#   NODE_MAJOR              Node.js major version (default below)

set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "install-playwright-mcp.sh must run as root" >&2
  exit 1
fi

PLAYWRIGHT_MCP_VERSION="${PLAYWRIGHT_MCP_VERSION:-0.0.86}"
NODE_MAJOR="${NODE_MAJOR:-24}"
LAUNCHER=/usr/local/bin/switchbox-playwright-mcp
export DEBIAN_FRONTEND=noninteractive

# Node.js
current_major=""
if command -v node >/dev/null 2>&1; then
  current_major="$(node -p 'process.versions.node.split(".")[0]' 2>/dev/null || true)"
fi
if [ "$current_major" != "$NODE_MAJOR" ]; then
  echo "Installing Node.js $NODE_MAJOR from NodeSource..."
  mkdir -p /etc/apt/keyrings
  curl -fsSL https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key |
    gpg --dearmor --yes -o /etc/apt/keyrings/nodesource.gpg
  chmod go+r /etc/apt/keyrings/nodesource.gpg
  echo "deb [signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_$NODE_MAJOR.x nodistro main" \
    >/etc/apt/sources.list.d/nodesource.list
  apt-get update -qq
  apt-get install -y -qq nodejs
fi
echo "Node.js: $(node --version)"

# Google Chrome is the browser. user-data.sh installs it; install it here too
# so this script also works on a server that predates that.
if [ ! -x /opt/google/chrome/chrome ]; then
  echo "Installing Google Chrome..."
  curl -fsSL https://dl.google.com/linux/linux_signing_key.pub |
    gpg --dearmor --yes -o /usr/share/keyrings/google-chrome.gpg
  echo "deb [arch=amd64 signed-by=/usr/share/keyrings/google-chrome.gpg] https://dl.google.com/linux/chrome/deb/ stable main" \
    >/etc/apt/sources.list.d/google-chrome.list
  apt-get update -qq
  apt-get install -y -qq google-chrome-stable
fi

# @playwright/mcp
installed_version="$(npm ls -g --depth=0 --json 2>/dev/null |
  node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{try{const d=JSON.parse(s).dependencies||{};console.log((d["@playwright/mcp"]||{}).version||"")}catch{console.log("")}})')"
if [ "$installed_version" != "$PLAYWRIGHT_MCP_VERSION" ]; then
  echo "Installing @playwright/mcp@$PLAYWRIGHT_MCP_VERSION..."
  npm install -g --no-fund --no-audit "@playwright/mcp@$PLAYWRIGHT_MCP_VERSION"
fi
echo "@playwright/mcp: $PLAYWRIGHT_MCP_VERSION"

# The launcher every user's Claude Code runs.
#   --headless   the server has no display
#   --browser chrome  the system Google Chrome
#   --isolated   in-memory profile per session, so two Claude sessions of the
#                same user never fight over one profile directory, and no
#                cookies or logins are left on disk
#   --output-dir screenshots and other unnamed files go to the user's temp
#                space on /ebs instead of the repo they are working in
cat >"$LAUNCHER" <<'LAUNCHER_SCRIPT'
#!/bin/sh
# Installed by infra/install-playwright-mcp.sh; registered with Claude Code by
# infra/ensure-workspace.sh. Edit the installer, not this file.
out="${TMPDIR:-/tmp}/playwright-mcp-$(id -un)"
mkdir -p "$out"
exec playwright-mcp --headless --browser chrome --isolated --output-dir "$out" "$@"
LAUNCHER_SCRIPT
chmod 755 "$LAUNCHER"
echo "Launcher: $LAUNCHER"
