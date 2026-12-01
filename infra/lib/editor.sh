#!/usr/bin/env bash
# Laptop-side helpers for `infra/dev-login.sh`: pick an editor (Cursor or
# Positron), find its CLI, and keep Positron's local settings in a state where
# Remote SSH over our AWS SSM tunnel just works.
#
# This file is sourced, not executed, so tests can exercise each function
# against a temporary HOME. It must stay portable to macOS bash 3.2 and Linux.

# Sets EDITOR_LABEL and EDITOR_CLI_NAME for a valid editor; returns 1 otherwise.
editor_validate() {
  case "$1" in
  cursor)
    EDITOR_LABEL="Cursor"
    EDITOR_CLI_NAME="cursor"
    ;;
  positron)
    EDITOR_LABEL="Positron"
    EDITOR_CLI_NAME="positron"
    ;;
  *) return 1 ;;
  esac
}

# Prints the path of the editor's CLI launcher, or nothing if it is not found.
# Lookup order: <EDITOR>_BIN override, PATH, then the launcher inside the app
# bundle so users do not have to run "Install 'positron' command in PATH".
# Positron's bundled launcher is named `code`, not `positron`.
editor_find_cli() {
  local editor="$1" override_var candidate
  override_var="$(printf '%s_BIN' "$editor" | tr '[:lower:]' '[:upper:]')"
  candidate="${!override_var:-}"
  if [ -n "$candidate" ] && [ -x "$candidate" ]; then
    printf '%s\n' "$candidate"
    return 0
  fi
  if candidate="$(command -v "$editor" 2>/dev/null)" && [ -n "$candidate" ]; then
    printf '%s\n' "$candidate"
    return 0
  fi
  local app_name bundle_bins
  case "$editor" in
  positron)
    app_name="Positron.app"
    bundle_bins="code positron"
    ;;
  cursor)
    app_name="Cursor.app"
    bundle_bins="cursor"
    ;;
  *) return 1 ;;
  esac
  local root bin
  for root in "/Applications" "$HOME/Applications"; do
    for bin in $bundle_bins; do
      candidate="$root/$app_name/Contents/Resources/app/bin/$bin"
      if [ -x "$candidate" ]; then
        printf '%s\n' "$candidate"
        return 0
      fi
    done
  done
  return 1
}

# Path of Positron's local (laptop) user settings file.
positron_settings_file() {
  if [ "$(uname -s)" = "Darwin" ]; then
    printf '%s\n' "$HOME/Library/Application Support/Positron/User/settings.json"
  else
    printf '%s\n' "${XDG_CONFIG_HOME:-$HOME/.config}/Positron/User/settings.json"
  fi
}

# ensure_json_setting FILE KEY JSON_VALUE
# Adds "KEY": JSON_VALUE to a VS Code settings file only if KEY is not already
# mentioned in it. Never overrides an existing value. Works on JSONC (comments,
# trailing commas) by inserting text after the opening brace instead of
# re-serialising, and keeps a one-time backup at FILE.bak-dev-login.
# Returns 0 if added, 1 if the key was already present, 2 on error.
ensure_json_setting() {
  local file="$1" key="$2" value="$3"
  mkdir -p "$(dirname "$file")" || return 2
  if [ ! -s "$file" ]; then
    printf '{\n  "%s": %s\n}\n' "$key" "$value" >"$file" || return 2
    return 0
  fi
  if grep -q "\"$key\"" "$file"; then
    return 1
  fi
  if ! grep -q '^[[:space:]]*{' "$file"; then
    return 2
  fi
  [ -e "$file.bak-dev-login" ] || cp "$file" "$file.bak-dev-login" || return 2
  # Insert after the first line-leading "{". An immediately closed "{}" gets no
  # trailing comma. KEY and VALUE go through the environment so quoting in the
  # value cannot break the perl program.
  KEY="$key" VALUE="$value" perl -0pi -e '
    s/^([ \t]*)\{([ \t]*\n?)([ \t]*)(\}?)/
      $4 eq "}"
        ? "$1\{\n  \"$ENV{KEY}\": $ENV{VALUE}\n$1\}"
        : "$1\{\n  \"$ENV{KEY}\": $ENV{VALUE},$2$3"
    /me' "$file" || return 2
  return 0
}

# Prints the extension IDs in FILE (one per line; blank lines and # comments
# ignored) as a JSON array on one line, e.g. ["a.b","c.d"].
extension_ids_json() {
  local file="$1"
  grep -v '^[[:space:]]*#' "$file" | awk 'NF {printf "%s\"%s\"", sep, $1; sep=","} END {print ""}' |
    sed 's/^/[/; s/$/]/'
}

# Prints the extension IDs in FILE, space separated, for passing over SSH.
extension_ids_words() {
  local file="$1"
  grep -v '^[[:space:]]*#' "$file" | awk 'NF {printf "%s%s", sep, $1; sep=" "} END {print ""}'
}

# positron_ensure_local_settings EXTENSIONS_FILE
# Makes sure the three laptop-side Positron settings we depend on exist, never
# overriding a value the user already chose. Prints one line per outcome.
#   remoteSSH.transport = native
#       Positron's built-in SSH client cannot start our AWS SSM ProxyCommand
#       ("cannot establish connection"); the system OpenSSH client can.
#   security.workspace.trust.enabled = false
#       Matches Cursor's default and removes the trust dialog and Restricted
#       Mode banner on every new remote folder.
#   remoteSSH.defaultExtensions = [...]
#       Extensions Positron installs on the server when it starts.
#   ai.enabled / ai.mcp.enabled = true
#       Positron's built-in MCP server (experimental, off by default) is what
#       lets Claude Code see and run code in live Python/R sessions. Positron
#       only starts it when BOTH are on.
positron_ensure_local_settings() {
  local extensions_file="$1" file ids rc key value
  file="$(positron_settings_file)"
  ids="$(extension_ids_json "$extensions_file")"
  for key in "remoteSSH.transport" "security.workspace.trust.enabled" "remoteSSH.defaultExtensions" "ai.enabled" "ai.mcp.enabled"; do
    case "$key" in
    remoteSSH.transport) value='"native"' ;;
    security.workspace.trust.enabled) value='false' ;;
    remoteSSH.defaultExtensions) value="$ids" ;;
    ai.enabled | ai.mcp.enabled) value='true' ;;
    esac
    rc=0
    ensure_json_setting "$file" "$key" "$value" || rc=$?
    case "$rc" in
    0) echo "   Set $key in Positron settings" ;;
    1) echo "   $key already in Positron settings (left as is)" ;;
    *) echo "   ⚠️  Could not update Positron settings ($file); set $key=$value by hand" ;;
    esac
  done
}
