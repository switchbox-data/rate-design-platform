#!/usr/bin/env bash
# Runs ON THE DEV SERVER, as the logged-in user. `infra/dev-login.sh` pipes it
# over SSH (`ssh rate-design-platform 'VAR=... bash -s' < ensure-workspace.sh`)
# on every login, so it must be idempotent and must never block a login: every
# step is best-effort and the script always exits 0.
#
# It makes the editor's remote window "just work" for any user, whether they are
# brand new or already have some of the repos:
#   1. clone any missing repo (rate-design-platform, reports2, claude-config) and
#      create the inbox
#   2. create ~/hp_rates.code-workspace, or add missing folders to an existing one
#   3. (Positron) default the remote terminal to zsh (Positron defaults to bash)
#   4. install any extension from the shared list that is not installed yet, and
#      uninstall retired ones
#   5. install the `claude` CLI; (Positron) register Positron's MCP server with
#      it, so Claude Code can see live Python/R sessions, and add a global
#      CLAUDE.md; register the server's Playwright MCP (headless browser);
#      pull ~/claude-config, link its "Clear reasoning" output style (turned on
#      unless the user picked another style) and import the user's About me
#   6. point Continue (local Tab autocomplete) at the server's Ollama
#
# Inputs (environment):
#   WORKSPACE_EDITOR      positron | vscode (default positron)
#   WORKSPACE_EXTENSIONS  space-separated extension IDs to ensure
#   WORKSPACE_RETIRED_EXTENSIONS  space-separated extension IDs to uninstall
#   WORKSPACE_GIT_BASE    git URL prefix; repos are <base>/<name>.git
#   SWITCHBOX_SOURCES_DIR parent of the inbox dir (default ~/.cache/switchbox_sources)
#   LOGIN_SHELL_OVERRIDE  test hook: pretend the login shell is this path
#   OLLAMA_URL            test hook: Ollama API base (default http://127.0.0.1:11434)
#   PLAYWRIGHT_MCP_LAUNCHER  test hook: launcher path (default
#                         /usr/local/bin/switchbox-playwright-mcp)

set -uo pipefail

EDITOR_CHOICE="${WORKSPACE_EDITOR:-positron}"
EXTENSIONS="${WORKSPACE_EXTENSIONS:-}"
RETIRED_EXTENSIONS="${WORKSPACE_RETIRED_EXTENSIONS:-}"
GIT_BASE="${WORKSPACE_GIT_BASE:-https://github.com/switchbox-data}"
SOURCES_DIR="${SWITCHBOX_SOURCES_DIR:-$HOME/.cache/switchbox_sources}"
INBOX_DIR="$SOURCES_DIR/inbox"
WORKSPACE_FILE="$HOME/hp_rates.code-workspace"
OLLAMA_URL="${OLLAMA_URL:-http://127.0.0.1:11434}"
# Installed for everyone by infra/install-playwright-mcp.sh (`just dev-setup`).
PLAYWRIGHT_MCP_LAUNCHER="${PLAYWRIGHT_MCP_LAUNCHER:-/usr/local/bin/switchbox-playwright-mcp}"
POSITRON_DATA="$HOME/.positron-server/data"
# Positron regenerates this launcher on every start, and since 2026.11 keeps it
# at a stable path across upgrades, so a registration pointing here survives them.
MCP_LAUNCHER="$POSITRON_DATA/User/globalStorage/positron.positron-supervisor/mcp/Positron MCP/positron-mcp"

say() { echo "   $*"; }

#-----------------------------------------------------------------------------
# 1. Repos and inbox
#-----------------------------------------------------------------------------
clone_if_missing() {
  local name="$1" dir="$HOME/$1"
  if [ -e "$dir" ]; then
    return 0
  fi
  if GIT_TERMINAL_PROMPT=0 git clone --quiet "$GIT_BASE/$name.git" "$dir" >/dev/null 2>&1; then
    say "Cloned $name"
  else
    rmdir "$dir" 2>/dev/null || true
    say "⚠️  Could not clone $name (is 'gh auth login' done?). Re-run 'just dev-login' to retry."
  fi
}

# claude-config is private (it holds each person's About me), so its clone needs
# the user's GitHub login; the others are public.
for repo in rate-design-platform reports2 claude-config; do
  clone_if_missing "$repo"
done
mkdir -p "$INBOX_DIR"

#-----------------------------------------------------------------------------
# 2. Workspace file (created, or merged without touching anything else in it)
#    Also defaults the console to reports2's Python: with no setting, Positron
#    starts the .venv of the first folder (rate-design-platform), but most
#    console work (EDA, notebooks) happens in reports2. A value the user set
#    is kept, and nothing is set until reports2/.venv exists.
#-----------------------------------------------------------------------------
python3 - "$WORKSPACE_FILE" "$HOME/reports2/.venv/bin/python" "$HOME/rate-design-platform" "$HOME/reports2" "$INBOX_DIR" <<'PY' || say "⚠️  Could not update $WORKSPACE_FILE"
import json
import os
import sys

ws_path, default_python, *wanted = sys.argv[1:]
ws_dir = os.path.dirname(ws_path)
wanted = [p for p in wanted if os.path.isdir(p)]

if os.path.exists(ws_path):
    try:
        with open(ws_path) as f:
            data = json.load(f)
    except ValueError:
        print(f"   {os.path.basename(ws_path)} has comments/trailing commas; left unchanged")
        sys.exit(0)
else:
    data = {"folders": [], "settings": {}}

folders = data.setdefault("folders", [])
have = {
    os.path.realpath(os.path.join(ws_dir, f["path"]))
    for f in folders
    if isinstance(f, dict) and "path" in f
}
added = []
for path in wanted:
    if os.path.realpath(path) not in have:
        folders.append({"path": os.path.relpath(path, ws_dir)})
        added.append(os.path.relpath(path, ws_dir))

settings = data.setdefault("settings", {})
if "python.defaultInterpreterPath" not in settings and os.path.exists(default_python):
    settings["python.defaultInterpreterPath"] = default_python
    added.append("default Python (reports2)")

if added or not os.path.exists(ws_path):
    tmp = ws_path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
        f.write("\n")
    os.replace(tmp, ws_path)
    print(f"   Workspace {os.path.basename(ws_path)}: added {', '.join(added) or 'folders'}")
PY

case "$EDITOR_CHOICE" in
positron)
  EDITOR_LABEL="Positron"
  SERVER_DIR="$HOME/.positron-server"
  ;;
vscode)
  EDITOR_LABEL="VS Code"
  SERVER_DIR="$HOME/.vscode-server"
  ;;
*)
  say "⚠️  Unknown editor '$EDITOR_CHOICE'; skipping editor setup"
  exit 0
  ;;
esac

#-----------------------------------------------------------------------------
# 3. Terminal shell: Positron defaults to bash even when the account uses zsh
#    (VS Code already follows the login shell)
#-----------------------------------------------------------------------------
login_shell="${LOGIN_SHELL_OVERRIDE:-$(getent passwd "$(id -un)" | cut -d: -f7)}"
if [ "$EDITOR_CHOICE" = "positron" ] && [ "$(basename "${login_shell:-}")" = "zsh" ]; then
  python3 - "$POSITRON_DATA/Machine/settings.json" <<'PY' || say "⚠️  Could not set the terminal shell to zsh"
import json
import os
import sys

path = sys.argv[1]
key = "terminal.integrated.defaultProfile.linux"
os.makedirs(os.path.dirname(path), exist_ok=True)
try:
    data = json.load(open(path)) if os.path.exists(path) else {}
except ValueError:
    print("   Machine settings.json has comments; left unchanged")
    sys.exit(0)
if key not in data:
    data[key] = "zsh"
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
        f.write("\n")
    print("   Set Positron terminal to zsh")
PY
fi

#-----------------------------------------------------------------------------
# 4. Catch-up extension install. The editor installs its Remote SSH
#    defaultExtensions only when it starts a NEW server, so an already-running
#    server (or a user who existed before the list grew) would otherwise never
#    get them. Retired extensions are uninstalled the same way.
#-----------------------------------------------------------------------------
sync_extensions() {
  local server installed id ext_dir="$SERVER_DIR/extensions"
  # Newest server binary. VS Code moved its servers under cli/servers/ in 2024;
  # the old bin/<commit>/ layout is still checked for long-running servers.
  server="$(ls -dt \
    "$SERVER_DIR"/bin/*/bin/positron-server \
    "$SERVER_DIR"/cli/servers/*/server/bin/code-server \
    "$SERVER_DIR"/bin/*/bin/code-server \
    2>/dev/null | head -1)"
  if [ -z "$server" ] || [ -z "$EXTENSIONS$RETIRED_EXTENSIONS" ]; then
    return 0
  fi
  # Pin the extensions dir and drop VSCODE_AGENT_FOLDER: when this runs from a
  # terminal inside another VS Code-family server (e.g. Cursor), that variable
  # would silently redirect installs into the other editor's directory.
  installed="$(env -u VSCODE_AGENT_FOLDER "$server" --extensions-dir "$ext_dir" --list-extensions 2>/dev/null | tr '[:upper:]' '[:lower:]')"
  for id in $EXTENSIONS; do
    if printf '%s\n' "$installed" | grep -qx "$(printf '%s' "$id" | tr '[:upper:]' '[:lower:]')"; then
      continue
    fi
    if timeout 180 env -u VSCODE_AGENT_FOLDER "$server" --extensions-dir "$ext_dir" --install-extension "$id" >/dev/null 2>&1; then
      say "Installed extension $id (reload the $EDITOR_LABEL window to activate)"
    else
      say "⚠️  Could not install extension $id"
    fi
  done
  for id in $RETIRED_EXTENSIONS; do
    if ! printf '%s\n' "$installed" | grep -qx "$(printf '%s' "$id" | tr '[:upper:]' '[:lower:]')"; then
      continue
    fi
    if timeout 180 env -u VSCODE_AGENT_FOLDER "$server" --extensions-dir "$ext_dir" --uninstall-extension "$id" >/dev/null 2>&1; then
      say "Uninstalled retired extension $id (reload the $EDITOR_LABEL window to drop it)"
    else
      say "⚠️  Could not uninstall retired extension $id"
    fi
  done
}
sync_extensions

#-----------------------------------------------------------------------------
# 5. Claude Code: CLI, plus (Positron) MCP registration and a global CLAUDE.md
#-----------------------------------------------------------------------------
# Positron's own "register with Claude Code" step shells out to `claude` and
# registers per directory (the workspace's first folder), so it is invisible to
# Claude Code started from the other folders of our multi-root workspace. We
# register once at user scope instead; the launcher picks the right Positron
# workspace from the working directory.
CLAUDE_BIN="$(command -v claude 2>/dev/null || true)"
if [ -z "$CLAUDE_BIN" ] && [ -x "$HOME/.local/bin/claude" ]; then
  CLAUDE_BIN="$HOME/.local/bin/claude"
fi
if [ -z "$CLAUDE_BIN" ]; then
  say "Installing Claude Code CLI..."
  install_log="$(mktemp)"
  if curl -fsSL https://claude.ai/install.sh | bash >"$install_log" 2>&1 && [ -x "$HOME/.local/bin/claude" ]; then
    CLAUDE_BIN="$HOME/.local/bin/claude"
  else
    say "⚠️  Claude Code CLI install failed (see $install_log)"
  fi
fi

if [ -n "$CLAUDE_BIN" ] && [ "$EDITOR_CHOICE" = "positron" ]; then
  if "$CLAUDE_BIN" mcp get positron >/dev/null 2>&1; then
    :
  elif "$CLAUDE_BIN" mcp add --scope user positron -- /bin/sh "$MCP_LAUNCHER" >/dev/null 2>&1; then
    say "Registered Positron MCP server with Claude Code (user scope)"
  else
    say "⚠️  Could not register Positron MCP with Claude Code; run 'Positron MCP: Add to Coding Agent' instead"
  fi
fi

# Playwright MCP: a headless Chrome Claude Code can drive, in either editor. The
# launcher holds the flags, so registering it once is enough. Skipped until the
# server has it (`just dev-setup`); the next login registers it.
if [ -n "$CLAUDE_BIN" ] && [ -x "$PLAYWRIGHT_MCP_LAUNCHER" ]; then
  if "$CLAUDE_BIN" mcp get playwright >/dev/null 2>&1; then
    :
  elif "$CLAUDE_BIN" mcp add --scope user playwright -- "$PLAYWRIGHT_MCP_LAUNCHER" >/dev/null 2>&1; then
    say "Registered Playwright MCP (headless browser) with Claude Code (user scope)"
  else
    say "⚠️  Could not register Playwright MCP with Claude Code"
  fi
fi

CLAUDE_MD="$HOME/.claude/CLAUDE.md"
# A managed block, rewritten on every login so guidance updates reach everyone.
# Anything outside the markers is the user's and is kept. A file that is still
# exactly the old unmarked template is replaced; any other unmarked file gets
# the block appended.
if [ "$EDITOR_CHOICE" = "positron" ]; then
  mkdir -p "$HOME/.claude"
  CLAUDE_MD_BLOCK="$(
    cat <<'MD'
# Positron conventions

Repo-specific conventions live in each repo's `AGENTS.md`, which its `CLAUDE.md`
symlinks to, so Claude Code loads them automatically.

- EDA (looking at data, profiling it, trying a chart) happens in a Positron
  session through the `positron` MCP tools, not with `uv run python -c` or
  throwaway scripts from the shell. The tools are often deferred: load them
  with ToolSearch (`select:mcp__positron__list_sessions,...`) first.
- `list_sessions` shows the live Python/R sessions. If none runs the right
  project's environment (usually reports2's), start one: `run_positron_command`
  with `workbench.action.language.runtime.getRegisteredRuntimes`, then
  `positron.languageRuntime.startNewAgentConsoleSession` with that runtime's id.
- `evaluate_code` inspects objects (DataFrame schema, `.head()`, row counts)
  without adding to the console history; `execute_code` runs code visibly in
  the console. Use `get_plot` to look at a figure you just made; it can lag one
  plot behind, so call it again if it shows the previous figure.
- Freestyle or notebook is your call: quick questions stay in the console;
  analysis that should persist goes in a Quarto notebook. Write the `.qmd`, run
  its chunks one at a time in the session with `execute_code`, and render once
  at the end as the clean top-to-bottom check.
- Print summaries (`head()`, shapes), never whole data frames: tool output is
  truncated at 32 KB.
- Quarto (`.qmd`): keep the YAML frontmatter and `#|` chunk options (`label`,
  `fig-cap`, ...) intact. When a chunk fails, inspect session state through MCP
  before running `quarto render`.
MD
  )"
  CLAUDE_MD_BLOCK="$CLAUDE_MD_BLOCK" python3 - "$CLAUDE_MD" <<'PY' || say "⚠️  Could not update ~/.claude/CLAUDE.md"
import os
import sys

path = sys.argv[1]
start = "<!-- switchbox:start (rewritten by just dev-login; edit outside these markers) -->"
end = "<!-- switchbox:end -->"
block = f"{start}\n{os.environ['CLAUDE_MD_BLOCK'].strip()}\n{end}\n"
legacy = """# Positron conventions

Repo-specific conventions live in each repo's `AGENTS.md`, which its `CLAUDE.md`
symlinks to, so Claude Code loads them automatically.

- In Positron, check the `positron` MCP tools before writing code that touches
  data. `list_sessions` shows the live Python/R sessions. `evaluate_code` inspects
  objects (DataFrame schema, `.head()`, row counts) without adding to the
  console history; `execute_code` runs code visibly in the console.
- Try data transformations and plot code in the live session through MCP rather
  than in throwaway scripts, so the objects stay inspectable in the IDE. Use
  `get_plot` to look at a figure you just made.
- Print summaries (`head()`, shapes), never whole data frames: tool output is
  truncated at 32 KB.
- Quarto (`.qmd`): keep the YAML frontmatter and `#|` chunk options (`label`,
  `fig-cap`, ...) intact. When a chunk fails, inspect session state through MCP
  before running `quarto render`."""

text = open(path).read() if os.path.exists(path) else ""
# Match the start marker by prefix, so rewording it later still finds old blocks.
prefix = start.split(" (", 1)[0]
if prefix in text and end in text:
    head, rest = text.split(prefix, 1)
    tail = rest.split(end, 1)[1].lstrip("\n")
    new = head + block + ("\n" + tail if tail else "")
elif not text.strip() or text.strip() == legacy.strip():
    new = block
else:
    new = text.rstrip("\n") + "\n\n" + block
if new != text:
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(new)
    os.replace(tmp, path)
    print("   Updated ~/.claude/CLAUDE.md (Positron conventions)")
PY
fi

# Claude Code config from the private claude-config repo, in either editor:
# - the team's "Clear reasoning" output style is linked into ~/.claude, so a pull
#   updates it; "outputStyle" is set only when the user has not set it
# - the user's About me (claude-config/about/<name>.md) is imported into
#   ~/.claude/CLAUDE.md through a managed block of its own
# Nothing here exists only on this server, so a rebuilt server gets it all back.
CLAUDE_CONFIG_DIR="$HOME/claude-config"
if [ -d "$CLAUDE_CONFIG_DIR/.git" ]; then
  if ! GIT_TERMINAL_PROMPT=0 git -C "$CLAUDE_CONFIG_DIR" pull --quiet --ff-only >/dev/null 2>&1; then
    say "⚠️  Could not update ~/claude-config (local changes, another branch, or no GitHub login); using it as is"
  fi
  python3 - "$HOME/.claude" "$CLAUDE_CONFIG_DIR" "$(id -un)" <<'PY' || say "⚠️  Could not set up Claude Code from ~/claude-config"
import json
import os
import sys

claude_dir, config_dir, user = sys.argv[1:]
name = user.removesuffix("_switch_box")

style = os.path.join(config_dir, "output-styles", "clear-reasoning.md")
if os.path.isfile(style):
    link = os.path.join(claude_dir, "output-styles", "clear-reasoning.md")
    os.makedirs(os.path.dirname(link), exist_ok=True)
    if not (os.path.islink(link) and os.readlink(link) == style):
        if os.path.lexists(link):
            os.remove(link)
        os.symlink(style, link)
        print("   Linked the Claude Code output style (Clear reasoning) from ~/claude-config")

    settings_path = os.path.join(claude_dir, "settings.json")
    try:
        data = json.load(open(settings_path)) if os.path.exists(settings_path) else {}
    except ValueError:
        print("   ~/.claude/settings.json does not parse; output style not turned on")
        data = None
    if isinstance(data, dict) and "outputStyle" not in data:
        data["outputStyle"] = "Clear reasoning"
        tmp = settings_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f, indent=2)
            f.write("\n")
        os.replace(tmp, settings_path)
        print('   Turned on the "Clear reasoning" output style (set "outputStyle" to "default" to turn it off)')

about = os.path.join(config_dir, "about", f"{name}.md")
if not os.path.isfile(about):
    print(
        f"   Tip: add an About me at ~/claude-config/about/{name}.md (ask Claude to interview you),"
        " then commit and push it; the next login links it"
    )
    sys.exit(0)

claude_md = os.path.join(claude_dir, "CLAUDE.md")
start = "<!-- switchbox-about:start (rewritten by just dev-login; edit the imported file) -->"
end = "<!-- switchbox-about:end -->"
block = f"{start}\n@~/claude-config/about/{name}.md\n{end}\n"
text = open(claude_md).read() if os.path.exists(claude_md) else ""
prefix = start.split(" (", 1)[0]
if prefix in text and end in text:
    head, rest = text.split(prefix, 1)
    tail = rest.split(end, 1)[1].lstrip("\n")
    new = head + block + ("\n" + tail if tail else "")
elif not text.strip():
    new = block
else:
    new = text.rstrip("\n") + "\n\n" + block
if new != text:
    os.makedirs(claude_dir, exist_ok=True)
    tmp = claude_md + ".tmp"
    with open(tmp, "w") as f:
        f.write(new)
    os.replace(tmp, claude_md)
    print(f"   Imported your About me (~/claude-config/about/{name}.md) into ~/.claude/CLAUDE.md")
PY
fi

#-----------------------------------------------------------------------------
# 6. Continue: local Tab autocomplete through the server's Ollama
#-----------------------------------------------------------------------------
CONTINUE_CONFIG="$HOME/.continue/config.yaml"
# Continue writes an empty "Main Config" the first time it activates, which can
# happen before we get here. That pristine stub is ours to replace; anything the
# user edited is not.
continue_config_is_stub() {
  [ -e "$CONTINUE_CONFIG" ] && grep -q '^name: Main Config$' "$CONTINUE_CONFIG" &&
    grep -q '^models: \[\]$' "$CONTINUE_CONFIG" && [ "$(wc -l <"$CONTINUE_CONFIG")" -le 6 ]
}
if [ ! -e "$CONTINUE_CONFIG" ] || continue_config_is_stub; then
  model="$(curl -fsS --max-time 3 "$OLLAMA_URL/api/tags" 2>/dev/null |
    python3 -c '
import json, sys
names = [m["name"] for m in json.load(sys.stdin).get("models", [])]
coders = [n for n in names if n.startswith("qwen2.5-coder")]
print(coders[0] if coders else "")
' 2>/dev/null || true)"
  if [ -n "$model" ]; then
    mkdir -p "$HOME/.continue"
    cat >"$CONTINUE_CONFIG" <<YAML
name: Dev Server Local Config
version: 1.0.0
schema: v1

models:
  - name: Local autocomplete ($model)
    provider: ollama
    model: $model
    apiBase: $OLLAMA_URL
    roles:
      - autocomplete
      - edit
      - chat
YAML
    say "Wrote ~/.continue/config.yaml ($model)"
  fi
fi

exit 0
