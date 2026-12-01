#!/usr/bin/env bash
# Laptop-side helpers for `infra/dev-login.sh`: pick an editor (VS Code or
# Positron), find its CLI, and keep the editor's local settings in a state where
# Remote SSH over our AWS SSM tunnel just works.
#
# This file is sourced, not executed, so tests can exercise each function
# against a temporary HOME. It must stay portable to macOS bash 3.2 and Linux.

# Sets EDITOR_LABEL and EDITOR_CLI_NAME for a valid editor; returns 1 otherwise.
editor_validate() {
  case "$1" in
  vscode)
    EDITOR_LABEL="VS Code"
    EDITOR_CLI_NAME="code"
    ;;
  positron)
    EDITOR_LABEL="Positron"
    EDITOR_CLI_NAME="positron"
    ;;
  *) return 1 ;;
  esac
}

# Prints the path of the editor's CLI launcher, or nothing if it is not found.
# Lookup order: <EDITOR>_BIN override (VSCODE_BIN, POSITRON_BIN), PATH, then the
# launcher inside the app bundle so users do not have to run "Install '<cli>'
# command in PATH". Positron's bundled launcher is named `code`, not `positron`,
# which is why Positron is never looked up as `code` on PATH.
editor_find_cli() {
  local editor="$1" override_var candidate cli_name app_name bundle_bins
  case "$editor" in
  vscode)
    cli_name="code"
    app_name="Visual Studio Code.app"
    bundle_bins="code"
    ;;
  positron)
    cli_name="positron"
    app_name="Positron.app"
    bundle_bins="code positron"
    ;;
  *) return 1 ;;
  esac
  override_var="$(printf '%s_BIN' "$editor" | tr '[:lower:]' '[:upper:]')"
  candidate="${!override_var:-}"
  if [ -n "$candidate" ] && [ -x "$candidate" ]; then
    printf '%s\n' "$candidate"
    return 0
  fi
  if candidate="$(command -v "$cli_name" 2>/dev/null)" && [ -n "$candidate" ]; then
    printf '%s\n' "$candidate"
    return 0
  fi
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

# editor_settings_file EDITOR
# Path of the editor's local (laptop) user settings file.
editor_settings_file() {
  local dir
  case "$1" in
  vscode) dir="Code" ;;
  positron) dir="Positron" ;;
  *) return 1 ;;
  esac
  if [ "$(uname -s)" = "Darwin" ]; then
    printf '%s\n' "$HOME/Library/Application Support/$dir/User/settings.json"
  else
    printf '%s\n' "${XDG_CONFIG_HOME:-$HOME/.config}/$dir/User/settings.json"
  fi
}

# editor_extension_files EDITOR INFRA_DIR
# Prints the extension list files for EDITOR, one per line: the shared list,
# plus vscode-extensions.txt for VS Code (what Positron bundles but VS Code lacks).
editor_extension_files() {
  printf '%s\n' "$2/editor-extensions.txt"
  if [ "$1" = "vscode" ]; then
    printf '%s\n' "$2/vscode-extensions.txt"
  fi
}

# editor_default_extensions_key EDITOR
# The Remote SSH setting that lists extensions to install on a new server.
editor_default_extensions_key() {
  case "$1" in
  vscode) echo "remote.SSH.defaultExtensions" ;;
  positron) echo "remoteSSH.defaultExtensions" ;;
  *) return 1 ;;
  esac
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

# Prints the extension IDs in FILE... (one per line; blank lines, # comments
# and retired `-id` lines ignored) as a JSON array on one line, e.g. ["a.b","c.d"].
extension_ids_json() {
  cat "$@" | grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*-' |
    awk 'NF {printf "%s\"%s\"", sep, $1; sep=","} END {print ""}' |
    sed 's/^/[/; s/$/]/'
}

# Prints the extension IDs in FILE..., space separated, for passing over SSH.
extension_ids_words() {
  cat "$@" | grep -v -e '^[[:space:]]*#' -e '^[[:space:]]*-' |
    awk 'NF {printf "%s%s", sep, $1; sep=" "} END {print ""}'
}

# Prints the retired extension IDs in FILE... (lines starting with `-`, dash
# stripped), space separated.
retired_extension_ids_words() {
  { cat "$@" | grep '^[[:space:]]*-' || true; } |
    sed 's/^[[:space:]]*-[[:space:]]*//' |
    awk 'NF {printf "%s%s", sep, $1; sep=" "} END {print ""}'
}

# prune_default_extensions FILE KEY "ID ..."
# Removes the given IDs (case-insensitively) from the KEY array (the editor's
# Remote SSH defaultExtensions) in a settings file, so a retired extension is
# not reinstalled the next time the editor starts a server. Only touches the
# one-line array that editor_ensure_local_settings writes; an array the user
# reformatted across several lines is left alone. Returns 0 if something was
# removed, 1 if not.
prune_default_extensions() {
  local file="$1" key="$2" retired="$3" before
  [ -f "$file" ] && [ -n "$retired" ] || return 1
  before="$(cat "$file")"
  KEY="$key" RETIRED="$retired" perl -pi -e '
    if (/^(\s*"\Q$ENV{KEY}\E"\s*:\s*\[)([^\]]*)(\].*)$/) {
      my ($head, $body, $tail) = ($1, $2, $3);
      my %drop = map { lc($_) => 1 } split " ", $ENV{RETIRED};
      my @keep = grep {
        (my $id = $_) =~ s/^\s*"?|"?\s*$//g;
        !$drop{lc $id}
      } split /,/, $body;
      $_ = $head . join(",", @keep) . $tail . "\n";
    }
  ' "$file" || return 1
  [ "$(cat "$file")" != "$before" ]
}

# editor_ensure_local_settings EDITOR EXTENSIONS_FILE...
# Makes sure the laptop-side settings we depend on exist, never overriding a
# value the user already chose. Prints one line per outcome.
# Both editors:
#   security.workspace.trust.enabled = false
#       Removes the trust dialog and Restricted Mode banner on every new
#       remote folder.
#   remote.SSH.defaultExtensions (VS Code) / remoteSSH.defaultExtensions (Positron)
#       Extensions the editor installs on the server when it starts. Unlike the
#       other keys, retired IDs are pruned from an existing value.
#   chat.disableAIFeatures = true
#       Hides the GitHub Copilot chat view that appears after signing in to
#       GitHub. In Positron, the MCP server below keeps working (tested).
#   github.copilot.enable = {"*": false}
#       Turns off Copilot's ghost-text completions so they do not compete with
#       Continue, which serves Tab completions from the server's Ollama. Our
#       GitHub Team for Nonprofits plan includes no Copilot seats.
# Positron only:
#   remoteSSH.transport = native
#       Positron's built-in SSH client cannot start our AWS SSM ProxyCommand
#       ("cannot establish connection"); the system OpenSSH client can.
#   ai.enabled / ai.mcp.enabled = true
#       Positron's built-in MCP server (experimental, off by default) is what
#       lets Claude Code see and run code in live Python/R sessions. Positron
#       only starts it when BOTH are on.
editor_ensure_local_settings() {
  local editor="$1" file ids rc key value ext_key label keys
  shift
  file="$(editor_settings_file "$editor")" || return 1
  ext_key="$(editor_default_extensions_key "$editor")"
  editor_validate "$editor"
  label="$EDITOR_LABEL"
  ids="$(extension_ids_json "$@")"
  keys="security.workspace.trust.enabled $ext_key chat.disableAIFeatures github.copilot.enable"
  if [ "$editor" = "positron" ]; then
    keys="remoteSSH.transport $keys ai.enabled ai.mcp.enabled"
  fi
  for key in $keys; do
    case "$key" in
    remoteSSH.transport) value='"native"' ;;
    security.workspace.trust.enabled) value='false' ;;
    "$ext_key") value="$ids" ;;
    ai.enabled | ai.mcp.enabled | chat.disableAIFeatures) value='true' ;;
    github.copilot.enable) value='{"*": false}' ;;
    esac
    rc=0
    ensure_json_setting "$file" "$key" "$value" || rc=$?
    case "$rc" in
    0) echo "   Set $key in $label settings" ;;
    1) echo "   $key already in $label settings (left as is)" ;;
    *) echo "   ⚠️  Could not update $label settings ($file); set $key=$value by hand" ;;
    esac
  done
  if prune_default_extensions "$file" "$ext_key" "$(retired_extension_ids_words "$@")"; then
    echo "   Removed retired extensions from $ext_key"
  fi
}
