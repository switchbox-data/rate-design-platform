#!/bin/bash
# Runs on the box (piped over SSH by dev-login.sh on every login, as the dev user).
# Installs/refreshes the SB Quarto preview extension from the user's reports2 checkout
# into Positron. Never fails the login: every missing prerequisite is a quiet skip.
#
# The extension installer needs Positron's server on the box, which exists only after
# Positron has connected once, so a brand-new user gets the extension on their second
# login. It also only installs what is already checked out; pull reports2 to get a new one.

REPORTS2="$HOME/reports2"

if [ ! -d "$REPORTS2/tools/sb-quarto" ]; then
  echo "ℹ️  SB Quarto extension: no $REPORTS2/tools/sb-quarto (clone or update reports2); skipping"
  exit 0
fi

cd "$REPORTS2" || exit 0
python3 -m lib.just.install_extension || echo "⚠️  SB Quarto extension install failed (non-fatal); try: cd ~/reports2 && just install-editor-extension"
exit 0
