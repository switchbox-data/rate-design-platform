#!/usr/bin/env bash
set -euo pipefail

# User login (run by any authorized user). Run from repo root:
#   infra/dev-login.sh [--editor positron|vscode]
# or, normally, `just dev-login [--editor vscode]`.

# Resolve script dir (infra/) for first-login.sh path
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
# shellcheck source=lib/editor.sh
source "$SCRIPT_DIR/lib/editor.sh"

# Editor to open: --editor flag, else $DEV_LOGIN_EDITOR, else Positron.
EDITOR_CHOICE="${DEV_LOGIN_EDITOR:-positron}"
while [ $# -gt 0 ]; do
  case "$1" in
  --editor)
    EDITOR_CHOICE="${2:-}"
    shift $(($# > 1 ? 2 : 1))
    ;;
  --editor=*)
    EDITOR_CHOICE="${1#--editor=}"
    shift
    ;;
  -h | --help)
    echo "Usage: just dev-login [--editor positron|vscode]"
    echo "  --editor   Editor to open on the dev server (default: positron,"
    echo "             or \$DEV_LOGIN_EDITOR)."
    exit 0
    ;;
  *)
    echo "❌ Unknown argument: $1 (try --help)" >&2
    exit 1
    ;;
  esac
done
if ! editor_validate "$EDITOR_CHOICE"; then
  echo "❌ Unknown editor '$EDITOR_CHOICE'. Use: positron or vscode." >&2
  exit 1
fi

# When run via `just dev-login`, `aws` already ran (Justfile dependency).

# Use same region as Terraform (infra/variables.tf default) so we find the instance
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-west-2}"

# Check for Session Manager plugin (required for SSM sessions)
if ! command -v session-manager-plugin >/dev/null 2>&1; then
  echo "📦 Session Manager plugin not found. Installing from AWS..."
  echo ""

  ARCH=$(uname -m)
  if [ "$ARCH" = "arm64" ]; then
    DOWNLOAD_URL="https://s3.amazonaws.com/session-manager-downloads/plugin/latest/mac_arm64/session-manager-plugin.pkg"
    echo "   Detected Apple Silicon (arm64)"
  else
    DOWNLOAD_URL="https://s3.amazonaws.com/session-manager-downloads/plugin/latest/mac/session-manager-plugin.pkg"
    echo "   Detected Intel (x86_64)"
  fi

  TEMP_DIR=$(mktemp -d)
  PKG_FILE="$TEMP_DIR/session-manager-plugin.pkg"

  echo "   Downloading from AWS..."
  curl -sSL "$DOWNLOAD_URL" -o "$PKG_FILE"

  if [ ! -f "$PKG_FILE" ] || [ ! -s "$PKG_FILE" ]; then
    echo "❌ ERROR: Failed to download Session Manager plugin" >&2
    rm -rf "$TEMP_DIR"
    exit 1
  fi

  echo "   Installing (requires sudo)..."
  sudo installer -pkg "$PKG_FILE" -target / >/dev/null 2>&1

  if [ ! -f /usr/local/bin/session-manager-plugin ]; then
    sudo mkdir -p /usr/local/bin
    sudo ln -sf /usr/local/sessionmanagerplugin/bin/session-manager-plugin /usr/local/bin/session-manager-plugin
  fi

  rm -rf "$TEMP_DIR"

  if ! command -v session-manager-plugin >/dev/null 2>&1; then
    echo "❌ ERROR: Failed to install Session Manager plugin" >&2
    echo "" >&2
    echo "   Please install manually:" >&2
    echo "     https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html" >&2
    echo "" >&2
    exit 1
  fi

  echo "✅ Session Manager plugin installed successfully"
  echo ""
fi

# Get AWS IAM username (handle both IAM users and SSO)
IAM_USERNAME=$(aws sts get-caller-identity --query User.UserName --output text 2>/dev/null || echo "")
if [ -z "$IAM_USERNAME" ] || [ "$IAM_USERNAME" = "None" ]; then
  IAM_USERNAME=$(aws sts get-caller-identity --query Identity.UserName --output text 2>/dev/null || echo "")
fi
if [ -z "$IAM_USERNAME" ] || [ "$IAM_USERNAME" = "None" ]; then
  ARN=$(aws sts get-caller-identity --query Arn --output text 2>/dev/null || echo "")
  if [ -n "$ARN" ]; then
    IAM_USERNAME=$(echo "$ARN" | awk -F'/' '{print $NF}')
  fi
fi
if [ -z "$IAM_USERNAME" ] || [ "$IAM_USERNAME" = "None" ]; then
  echo "❌ ERROR: Could not get AWS IAM username" >&2
  echo "   Got: $(aws sts get-caller-identity --output json 2>/dev/null || echo 'unknown')" >&2
  exit 1
fi

LINUX_USERNAME=$(echo "$IAM_USERNAME" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]/_/g')

echo "🔐 Logging in as: $LINUX_USERNAME"
echo

PROJECT_NAME="${PROJECT_NAME:-rate-design-platform}"

echo "🔍 Looking for EC2 instance..."
INSTANCE_ID=$(aws ec2 describe-instances \
  --filters "Name=tag:Project,Values=$PROJECT_NAME" "Name=instance-state-name,Values=running" \
  --query 'Reservations[0].Instances[0].InstanceId' \
  --output text 2>/dev/null || echo "")

if [ -z "$INSTANCE_ID" ] || [ "$INSTANCE_ID" = "None" ]; then
  # Check if instance exists but is stopped (e.g. auto-idle stop)
  INSTANCE_ID=$(aws ec2 describe-instances \
    --filters "Name=tag:Project,Values=$PROJECT_NAME" "Name=instance-state-name,Values=stopped" \
    --query 'Reservations[0].Instances[0].InstanceId' \
    --output text 2>/dev/null || echo "")

  if [ -z "$INSTANCE_ID" ] || [ "$INSTANCE_ID" = "None" ]; then
    echo "❌ ERROR: Instance not found. Run 'just dev-setup' first." >&2
    exit 1
  fi

  echo "💤 Instance is stopped (auto-idle). Starting it up..."
  aws ec2 start-instances --instance-ids "$INSTANCE_ID" >/dev/null
  echo "⏳ Waiting for instance to start..."
  aws ec2 wait instance-running --instance-ids "$INSTANCE_ID"
  echo "✅ Instance is running"
  echo
fi

AVAILABILITY_ZONE=$(aws ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].Placement.AvailabilityZone' \
  --output text 2>/dev/null || echo "")

PUBLIC_IP=$(aws ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' \
  --output text 2>/dev/null || echo "")

PRIVATE_IP=$(aws ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PrivateIpAddress' \
  --output text 2>/dev/null || echo "")

if [ -z "$PUBLIC_IP" ]; then
  CONNECT_IP="$PRIVATE_IP"
  echo "⚠️  Instance has no public IP, using private IP (ensure you're connected via VPN/bastion)"
else
  CONNECT_IP="$PUBLIC_IP"
fi

echo "⏳ Waiting for SSM agent to be ready..."
SSM_READY=false
for i in {1..120}; do
  if aws ssm describe-instance-information \
    --filters "Key=InstanceIds,Values=$INSTANCE_ID" \
    --query 'InstanceInformationList[0].PingStatus' \
    --output text 2>/dev/null | grep -q "Online"; then
    echo "✅ SSM agent is ready"
    SSM_READY=true
    break
  fi
  if [ $((i % 10)) -eq 0 ]; then
    echo "   Still waiting... ($i/120)"
  fi
  sleep 2
done

if [ "$SSM_READY" = false ]; then
  echo "⚠️  SSM agent not ready after 4 minutes" >&2
  echo "   The instance may need more time to start the SSM agent." >&2
  echo "   You can check status with: aws ssm describe-instance-information --filters 'Key=InstanceIds,Values=$INSTANCE_ID'" >&2
  exit 1
fi
echo

USER_HOME="/ebs/home/$LINUX_USERNAME"
REPO_DIR="$USER_HOME/rate-design-platform"
SETUP_MARKER="$USER_HOME/.dev-login-$INSTANCE_ID"
REPO_CLONED=false

# Fast path: marker on EBS is per-instance; new instance after teardown has a new ID and no marker.
echo "🔍 Checking if this instance is already set up..."
NEEDS_SETUP=true
MARKER_CHECK_CMD=$(aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name "AWS-RunShellScript" \
  --parameters "commands=[\"if [ -f \\\"$SETUP_MARKER\\\" ]; then echo DEV_LOGIN_MARKER_OK; else echo DEV_LOGIN_MARKER_MISSING; fi\"]" \
  --query 'Command.CommandId' \
  --output text 2>/dev/null || echo "")

if [ -n "$MARKER_CHECK_CMD" ]; then
  for _ in {1..30}; do
    MSTATUS=$(aws ssm get-command-invocation \
      --command-id "$MARKER_CHECK_CMD" \
      --instance-id "$INSTANCE_ID" \
      --query 'Status' \
      --output text 2>/dev/null || echo "InProgress")
    if [ "$MSTATUS" = "Success" ]; then
      MOUT=$(aws ssm get-command-invocation \
        --command-id "$MARKER_CHECK_CMD" \
        --instance-id "$INSTANCE_ID" \
        --query 'StandardOutputContent' \
        --output text 2>/dev/null || echo "")
      if echo "$MOUT" | grep -q "DEV_LOGIN_MARKER_OK"; then
        NEEDS_SETUP=false
        echo "   ✅ Fast path: this instance was set up already (marker present)"
      fi
      break
    elif [ "$MSTATUS" = "Failed" ] || [ "$MSTATUS" = "Cancelled" ]; then
      break
    fi
    sleep 1
  done
fi
echo

# Local SSH keypair (needed for the editor's Remote SSH / ProxyCommand on every login)
SSH_KEY_NAME="rate_design_platform_ec2"
SSH_KEY=~/.ssh/${SSH_KEY_NAME}.pub
SSH_KEY_PRIVATE=~/.ssh/${SSH_KEY_NAME}
SSH_KEY_HOST=$(hostname -s 2>/dev/null || hostname)
SSH_KEY_HOST=${SSH_KEY_HOST%%.*}
SSH_KEY_HOST=$(printf '%s' "$SSH_KEY_HOST" | tr -c 'A-Za-z0-9._-' '-')
SSH_KEY_HOST=${SSH_KEY_HOST:-unknown-host}
if [ ! -f "$SSH_KEY" ] || [ ! -f "$SSH_KEY_PRIVATE" ]; then
  echo "🔑 Generating dedicated SSH keypair for EC2 access..."
  mkdir -p ~/.ssh
  chmod 700 ~/.ssh
  ssh-keygen -t ed25519 -f "$SSH_KEY_PRIVATE" -N "" \
    -C "rate-design-platform-ec2-${SSH_KEY_HOST}-$(date +%Y%m%d)" >/dev/null 2>&1
  echo "   SSH keypair: $SSH_KEY_PRIVATE"
  echo ""
elif [ -f "$SSH_KEY" ] && [ -f "$SSH_KEY_PRIVATE" ]; then
  # Relabel an existing key so authorized_keys can tell laptops apart. Does not
  # change key material, so other machines' keys are unaffected.
  OLD_COMMENT=$(awk '{print $3}' "$SSH_KEY" 2>/dev/null || true)
  if [ -n "$OLD_COMMENT" ] && [[ "$OLD_COMMENT" != *"$SSH_KEY_HOST"* ]]; then
    OLD_DATE=$(printf '%s' "$OLD_COMMENT" | grep -oE '[0-9]{8}' | tail -1 || true)
    ssh-keygen -c -f "$SSH_KEY_PRIVATE" \
      -C "rate-design-platform-ec2-${SSH_KEY_HOST}-${OLD_DATE:-$(date +%Y%m%d)}" >/dev/null 2>&1 || true
  fi
fi

if [ "$NEEDS_SETUP" = true ]; then
  # Create/setup user account via SSM
  echo "👤 Setting up user account..."
  echo "   User: $LINUX_USERNAME"
  echo "   Home: $USER_HOME"
  TEMP_SCRIPT=$(mktemp)
  printf '#!/bin/bash\nset -eu\nUSER_HOME="%s"\nLINUX_USERNAME="%s"\nif ! id "$LINUX_USERNAME" &>/dev/null; then\n  echo "Creating user account: $LINUX_USERNAME"\n  mkdir -p "$USER_HOME"\n  useradd -d "$USER_HOME" -s /bin/bash "$LINUX_USERNAME"\n  usermod -aG sudo "$LINUX_USERNAME"\n  chown -R "$LINUX_USERNAME:$LINUX_USERNAME" "$USER_HOME"\n  chmod 755 "$USER_HOME"\n  echo "User created and added to sudo group"\nelse\n  echo "User account already exists: $LINUX_USERNAME"\n  usermod -aG sudo "$LINUX_USERNAME" 2>/dev/null || true\n  echo "Ensured user is in sudo group"\nfi\n' "$USER_HOME" "$LINUX_USERNAME" >"$TEMP_SCRIPT"
  SCRIPT_B64=$(base64 <"$TEMP_SCRIPT" | tr -d '\n')
  rm -f "$TEMP_SCRIPT"
  echo "   Script encoded (length: ${#SCRIPT_B64} chars)"
  echo "   Sending SSM command..."
  COMMAND_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[\"echo $SCRIPT_B64 | base64 -d | bash\"]" \
    --query 'Command.CommandId' \
    --output text 2>/dev/null)

  if [ -z "$COMMAND_ID" ]; then
    echo "   ERROR: Failed to send SSM command" >&2
    exit 1
  fi

  echo "   Command ID: $COMMAND_ID"
  echo "   Waiting for user creation to complete..."

  USER_CREATED=false
  for i in {1..60}; do
    STATUS=$(aws ssm get-command-invocation \
      --command-id "$COMMAND_ID" \
      --instance-id "$INSTANCE_ID" \
      --query 'Status' \
      --output text 2>/dev/null || echo "InProgress")

    if [ "$STATUS" = "Success" ]; then
      OUTPUT=$(aws ssm get-command-invocation \
        --command-id "$COMMAND_ID" \
        --instance-id "$INSTANCE_ID" \
        --query 'StandardOutputContent' \
        --output text 2>/dev/null || echo "")
      if [ -n "$OUTPUT" ]; then
        echo "   $OUTPUT"
      fi
      USER_CREATED=true
      break
    elif [ "$STATUS" = "Failed" ] || [ "$STATUS" = "Cancelled" ]; then
      ERROR_OUTPUT=$(aws ssm get-command-invocation \
        --command-id "$COMMAND_ID" \
        --instance-id "$INSTANCE_ID" \
        --query 'StandardErrorContent' \
        --output text 2>/dev/null || echo "")
      echo "   ERROR: User creation command failed!" >&2
      if [ -n "$ERROR_OUTPUT" ]; then
        echo "   $ERROR_OUTPUT" >&2
      fi
      exit 1
    fi
    if [ $((i % 10)) -eq 0 ]; then
      echo "   Still waiting for user creation... ($i/60)"
    fi
    sleep 2
  done

  if [ "$USER_CREATED" = false ]; then
    echo "   ERROR: User creation timed out after 2 minutes" >&2
    echo "   The instance may still be running user-data (first boot). Wait a minute and re-run." >&2
    exit 1
  fi

  # Set up oh-my-zsh for this user
  echo "🐚 Setting up oh-my-zsh for $LINUX_USERNAME..."
  OMZ_TEMP=$(mktemp)
  printf '#!/bin/bash\nset -eu\nfor i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24; do\n  [ -x /usr/local/bin/setup-ohmyzsh-for-user.sh ] && break\n  sleep 5\ndone\nrunuser -u %s -- /usr/local/bin/setup-ohmyzsh-for-user.sh %s\n' "$LINUX_USERNAME" "$USER_HOME" >"$OMZ_TEMP"
  OMZ_B64=$(base64 <"$OMZ_TEMP" | tr -d '\n')
  rm -f "$OMZ_TEMP"
  OMZ_CMD_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[\"echo $OMZ_B64 | base64 -d | bash\"]" \
    --query 'Command.CommandId' \
    --output text 2>/dev/null) || true
  OMZ_OK=false
  if [ -n "$OMZ_CMD_ID" ]; then
    for _ in 1 2 3 4 5 6 7 8 9 10 11 12; do
      STATUS=$(aws ssm get-command-invocation --command-id "$OMZ_CMD_ID" --instance-id "$INSTANCE_ID" --query 'Status' --output text 2>/dev/null || echo "InProgress")
      [ "$STATUS" = "Success" ] && OMZ_OK=true && break
      [ "$STATUS" = "Failed" ] && break
      sleep 10
    done
  fi
  if [ "$OMZ_OK" = true ]; then
    aws ssm send-command \
      --instance-ids "$INSTANCE_ID" \
      --document-name "AWS-RunShellScript" \
      --parameters "commands=[\"chsh -s /usr/bin/zsh $LINUX_USERNAME 2>/dev/null || true\"]" \
      --output text >/dev/null
  fi
  sleep 2

  # Ensure user is in sudo group, configure passwordless sudo, and ensure S3 mount
  echo "🔧 Configuring user access..."
  aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[
        'bash -c \"set -eu; usermod -aG sudo \\\"$LINUX_USERNAME\\\" 2>/dev/null || true; echo \\\"$LINUX_USERNAME ALL=(ALL) NOPASSWD:ALL\\\" > /etc/sudoers.d/$LINUX_USERNAME; chmod 440 /etc/sudoers.d/$LINUX_USERNAME; mountpoint -q /data.sb || mount /data.sb 2>/dev/null || true\"'
    ]" \
    --output text >/dev/null
  sleep 2

  # Forward local git config to remote instance
  LOCAL_GIT_EMAIL=$(git config --global user.email 2>/dev/null || echo "")
  LOCAL_GIT_NAME=$(git config --global user.name 2>/dev/null || echo "")
  if [ -n "$LOCAL_GIT_EMAIL" ] || [ -n "$LOCAL_GIT_NAME" ]; then
    echo "🔧 Forwarding local git config..."
    aws ssm send-command \
      --instance-ids "$INSTANCE_ID" \
      --document-name "AWS-RunShellScript" \
      --parameters "commands=[
            'bash -c \"set -eu; LINUX_USERNAME=\\\"$LINUX_USERNAME\\\"; USER_HOME=\\\"$USER_HOME\\\"; GIT_EMAIL=\\\"$LOCAL_GIT_EMAIL\\\"; GIT_NAME=\\\"$LOCAL_GIT_NAME\\\"; if [ -n \\\"\\\$GIT_EMAIL\\\" ]; then runuser -u \\\"\\\$LINUX_USERNAME\\\" -- git config --global user.email \\\"\\\$GIT_EMAIL\\\"; echo \\\"   git user.email: \\\$GIT_EMAIL\\\"; fi; if [ -n \\\"\\\$GIT_NAME\\\" ]; then runuser -u \\\"\\\$LINUX_USERNAME\\\" -- git config --global user.name \\\"\\\$GIT_NAME\\\"; echo \\\"   git user.name: \\\$GIT_NAME\\\"; fi\"'
        ]" \
      --output text >/dev/null
    echo "   ✅ Git config synced from local machine"
  fi
  echo

  # Clone repo on first login
  echo "📦 Setting up development environment..."
  REPO_URL="https://github.com/switchbox-data/rate-design-platform.git"
  REPO_COMMAND_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[
        'bash -c \"set -eu; REPO_DIR=\\\"$REPO_DIR\\\"; REPO_URL=\\\"$REPO_URL\\\"; LINUX_USERNAME=\\\"$LINUX_USERNAME\\\"; if [ -d \\\"\\\$REPO_DIR/.git\\\" ]; then echo \\\"Repository already exists\\\"; else echo \\\"Cloning repository...\\\"; runuser -u \\\"\\\$LINUX_USERNAME\\\" -- git clone \\\"\\\$REPO_URL\\\" \\\"\\\$REPO_DIR\\\"; echo \\\"Repository cloned. Run: gh auth login && uv sync --python 3.13\\\"; fi\"'
    ]" \
    --query 'Command.CommandId' \
    --output text 2>/dev/null)

  if [ -n "$REPO_COMMAND_ID" ]; then
    echo "   Waiting for repository setup..."
    for i in {1..60}; do
      STATUS=$(aws ssm get-command-invocation \
        --command-id "$REPO_COMMAND_ID" \
        --instance-id "$INSTANCE_ID" \
        --query 'Status' \
        --output text 2>/dev/null || echo "Pending")

      if [ "$STATUS" = "Success" ]; then
        OUTPUT=$(aws ssm get-command-invocation \
          --command-id "$REPO_COMMAND_ID" \
          --instance-id "$INSTANCE_ID" \
          --query 'StandardOutputContent' \
          --output text 2>/dev/null || echo "")
        if echo "$OUTPUT" | grep -q "already exists"; then
          echo "   ✅ Repository ready"
          REPO_CLONED=false
        else
          echo "   ✅ Repository cloned"
          REPO_CLONED=true
        fi
        break
      elif [ "$STATUS" = "Failed" ] || [ "$STATUS" = "Cancelled" ]; then
        echo "   ❌ Repository setup failed!"
        AWS_PAGER="" aws ssm get-command-invocation \
          --command-id "$REPO_COMMAND_ID" \
          --instance-id "$INSTANCE_ID" \
          --query 'StandardErrorContent' \
          --output text 2>/dev/null || true
        break
      fi
      sleep 2
    done
  fi

  echo ""

  # Verify user exists
  echo "   Verifying user account exists..."
  USER_EXISTS=false
  MAX_RETRIES=20

  for i in $(seq 1 $MAX_RETRIES); do
    VERIFY_COMMAND_ID=$(aws ssm send-command \
      --instance-ids "$INSTANCE_ID" \
      --document-name "AWS-RunShellScript" \
      --parameters "commands=['bash -c \"if id \\\"$LINUX_USERNAME\\\" >/dev/null 2>&1; then echo EXISTS; else echo NOT_EXISTS; fi\"']" \
      --query 'Command.CommandId' \
      --output text 2>/dev/null)

    if [ -n "$VERIFY_COMMAND_ID" ]; then
      sleep 3
      OUTPUT=$(aws ssm get-command-invocation \
        --command-id "$VERIFY_COMMAND_ID" \
        --instance-id "$INSTANCE_ID" \
        --query 'StandardOutputContent' \
        --output text 2>/dev/null || echo "")

      if echo "$OUTPUT" | grep -q "EXISTS"; then
        USER_EXISTS=true
        echo "   User account verified"
        break
      else
        if [ $i -lt $MAX_RETRIES ]; then
          echo "   User not found yet, retrying... ($i/$MAX_RETRIES)"
        fi
      fi
    fi

    sleep 2
  done

  if [ "$USER_EXISTS" = false ]; then
    echo "   ERROR: User account '$LINUX_USERNAME' does not exist after $MAX_RETRIES attempts" >&2
    echo "   The user creation may have failed. Check the SSM command output." >&2
    exit 1
  fi
  echo

  # Remediation: if user has no .zshrc, run oh-my-zsh setup now
  REMEDIATE_CMD_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[\"if [ ! -f $USER_HOME/.zshrc ] && [ -x /usr/local/bin/setup-ohmyzsh-for-user.sh ]; then runuser -u $LINUX_USERNAME -- /usr/local/bin/setup-ohmyzsh-for-user.sh $USER_HOME; chsh -s /usr/bin/zsh $LINUX_USERNAME 2>/dev/null || true; fi\"]" \
    --query 'Command.CommandId' \
    --output text 2>/dev/null) || true
  if [ -n "$REMEDIATE_CMD_ID" ]; then
    for _ in 1 2 3 4 5; do
      RSTATUS=$(aws ssm get-command-invocation --command-id "$REMEDIATE_CMD_ID" --instance-id "$INSTANCE_ID" --query 'Status' --output text 2>/dev/null || echo "InProgress")
      [ "$RSTATUS" = "Success" ] || [ "$RSTATUS" = "Failed" ] && break
      sleep 5
    done
  fi

  echo "   Writing instance setup marker (fast path next time)..."
  MARKER_TOUCH_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[\"runuser -u $LINUX_USERNAME -- touch \\\"$SETUP_MARKER\\\"\"]" \
    --query 'Command.CommandId' \
    --output text 2>/dev/null || echo "")
  if [ -n "$MARKER_TOUCH_ID" ]; then
    for _ in {1..15}; do
      MTSTATUS=$(aws ssm get-command-invocation \
        --command-id "$MARKER_TOUCH_ID" \
        --instance-id "$INSTANCE_ID" \
        --query 'Status' \
        --output text 2>/dev/null || echo "InProgress")
      [ "$MTSTATUS" = "Success" ] && break
      [ "$MTSTATUS" = "Failed" ] || [ "$MTSTATUS" = "Cancelled" ] && break
      sleep 1
    done
  fi

fi

# Push public key to instance on every login. The home dir lives on the persistent
# EBS volume, so a stale authorized_keys survives instance teardown and the setup
# marker; if the local keypair is ever regenerated, only re-pushing every time
# keeps the editor's SSH working (the interactive SSM session below does not use
# SSH, so a key mismatch is otherwise invisible).
echo "🔑 Setting up SSH access for $EDITOR_LABEL..."
echo "   Using SSH keypair: $SSH_KEY_PRIVATE"
if [ -f "$SSH_KEY" ]; then
  KEY_PUSH_TEMP=$(mktemp)
  {
    echo '#!/bin/bash'
    echo 'set -eu'
    printf 'USER_HOME=%q\n' "$USER_HOME"
    printf 'LINUX_USERNAME=%q\n' "$LINUX_USERNAME"
    printf 'SSH_KEY=%q\n' "$(cat "$SSH_KEY")"
    cat <<'EOF'
mkdir -p "$USER_HOME/.ssh"
chmod 700 "$USER_HOME/.ssh"
AK="$USER_HOME/.ssh/authorized_keys"
touch "$AK"
KEY_ID=$(printf '%s\n' "$SSH_KEY" | awk '{print $1 " " $2}')
if grep -qF "$KEY_ID" "$AK" 2>/dev/null; then
  TMP=$(mktemp)
  awk -v id="$KEY_ID" -v line="$SSH_KEY" '$1 " " $2 == id { print line; next } { print }' "$AK" >"$TMP"
  mv "$TMP" "$AK"
  echo "key already present"
else
  echo "$SSH_KEY" >>"$AK"
  echo "key added"
fi
chmod 600 "$AK"
chown -R "$LINUX_USERNAME:$LINUX_USERNAME" "$USER_HOME/.ssh"
EOF
  } >"$KEY_PUSH_TEMP"
  KEY_PUSH_B64=$(base64 <"$KEY_PUSH_TEMP" | tr -d '\n')
  rm -f "$KEY_PUSH_TEMP"
  KEY_PUSH_ID=$(aws ssm send-command \
    --instance-ids "$INSTANCE_ID" \
    --document-name "AWS-RunShellScript" \
    --parameters "commands=[\"echo $KEY_PUSH_B64 | base64 -d | bash\"]" \
    --query 'Command.CommandId' \
    --output text 2>/dev/null || echo "")
  if [ -n "$KEY_PUSH_ID" ]; then
    for _ in {1..20}; do
      KSTATUS=$(aws ssm get-command-invocation \
        --command-id "$KEY_PUSH_ID" \
        --instance-id "$INSTANCE_ID" \
        --query 'Status' \
        --output text 2>/dev/null || echo "InProgress")
      [ "$KSTATUS" = "InProgress" ] || [ "$KSTATUS" = "Pending" ] || break
      sleep 2
    done
    if [ "${KSTATUS:-}" = "Success" ]; then
      echo "   ✅ SSH key configured on instance"
    else
      echo "   ⚠️  Could not confirm SSH key install (status: ${KSTATUS:-unknown})"
    fi
  else
    echo "   ⚠️  Failed to send SSH key install command"
  fi
fi
echo

# Configure SSH config with SSM ProxyCommand (replaces port-forwarding, which
# had a busy-polling loop that macOS killed under load via CPU wake limits)
if [ -f "$SSH_KEY" ]; then
  mkdir -p ~/.ssh
  chmod 700 ~/.ssh

  if grep -q "Host rate-design-platform" ~/.ssh/config 2>/dev/null; then
    if [[ "$OSTYPE" == "darwin"* ]]; then
      sed -i '' '/^Host rate-design-platform$/,/^$/d' ~/.ssh/config 2>/dev/null || true
    else
      sed -i.bak '/^Host rate-design-platform$/,/^$/d' ~/.ssh/config 2>/dev/null || true
    fi
  fi

  {
    echo "Host rate-design-platform"
    echo "    HostName $INSTANCE_ID"
    echo "    User $LINUX_USERNAME"
    echo "    IdentityFile $SSH_KEY_PRIVATE"
    echo "    StrictHostKeyChecking no"
    echo "    UserKnownHostsFile /dev/null"
    echo "    ProxyCommand aws ssm start-session --target %h --document-name AWS-StartSSHSession --parameters 'portNumber=%p'"
    echo ""
  } >>~/.ssh/config
  chmod 600 ~/.ssh/config
  echo "   SSH config updated (SSM ProxyCommand → $INSTANCE_ID)"
fi

echo "🔍 Verifying SSH connection..."
SSH_TEST_SUCCESS=false
for i in {1..10}; do
  if ssh -o ConnectTimeout=10 rate-design-platform "echo test" >/dev/null 2>&1; then
    SSH_TEST_SUCCESS=true
    echo "   ✅ SSH connection verified"
    break
  else
    if [ $i -lt 10 ]; then
      echo "   Waiting for SSH to be ready... ($i/10)"
      sleep 2
    fi
  fi
done

if [ "$SSH_TEST_SUCCESS" = false ]; then
  echo "   ⚠️  SSH connection test failed, but continuing..."
  echo "   $EDITOR_LABEL's remote connection will likely fail too (the interactive"
  echo "   session below uses SSM, not SSH, so it may still work)."
  echo "   Diagnose with: ssh -v rate-design-platform"
fi
echo ""

# Run first-login setup script via SSH only if repo was just cloned
if [ "$SSH_TEST_SUCCESS" = true ] && [ "${REPO_CLONED:-false}" = true ]; then
  FIRST_LOGIN_SCRIPT="$SCRIPT_DIR/first-login.sh"
  if [ -f "$FIRST_LOGIN_SCRIPT" ]; then
    echo "🚀 Running first-login setup (gh auth + uv sync)..."
    ssh -t rate-design-platform 'bash -s' <"$FIRST_LOGIN_SCRIPT"
    echo ""
  fi
fi

# The editor needs a few settings on THIS machine: the extensions to install on
# the server, Copilot off, and (Positron) what it takes to connect through the
# SSM tunnel. See lib/editor.sh.
EXTENSION_FILES=()
while IFS= read -r f; do EXTENSION_FILES+=("$f"); done < <(editor_extension_files "$EDITOR_CHOICE" "$SCRIPT_DIR")
echo "⚙️  Configuring $EDITOR_LABEL on this machine..."
editor_ensure_local_settings "$EDITOR_CHOICE" "${EXTENSION_FILES[@]}"
EXTENSION_IDS="$(extension_ids_words "${EXTENSION_FILES[@]}")"
RETIRED_EXTENSION_IDS="$(retired_extension_ids_words "${EXTENSION_FILES[@]}")"
echo ""

# Open a multi-root workspace (rate-design-platform + reports2 + sources inbox)
# rather than just the repo. ensure-workspace.sh clones whatever the user is
# missing and creates or extends ~/hp_rates.code-workspace on the server, so
# this works for new users and for users who already have some of the folders.
OPEN_TARGET="$REPO_DIR"
WORKSPACE_FILE="$USER_HOME/hp_rates.code-workspace"
# The team's Claude Code output style travels with the script as base64, so its
# text needs no shell quoting. `tr` drops the line wrapping GNU base64 adds.
CLAUDE_OUTPUT_STYLE_B64=""
if [ -f "$SCRIPT_DIR/claude/clear-reasoning.md" ]; then
  CLAUDE_OUTPUT_STYLE_B64="$(base64 <"$SCRIPT_DIR/claude/clear-reasoning.md" | tr -d '\n')"
fi
if [ "$SSH_TEST_SUCCESS" = true ]; then
  echo "🗂️  Preparing workspace on the server..."
  if ssh -T rate-design-platform \
    "WORKSPACE_EDITOR='$EDITOR_CHOICE' WORKSPACE_EXTENSIONS='$EXTENSION_IDS' WORKSPACE_RETIRED_EXTENSIONS='$RETIRED_EXTENSION_IDS' CLAUDE_OUTPUT_STYLE_B64='$CLAUDE_OUTPUT_STYLE_B64' bash -s; test -f '$WORKSPACE_FILE'" \
    <"$SCRIPT_DIR/ensure-workspace.sh"; then
    OPEN_TARGET="$WORKSPACE_FILE"
  else
    echo "   ⚠️  Could not prepare the workspace; opening just the repo instead"
  fi
  echo ""
fi

# Try to open the editor on the remote workspace
EDITOR_CLI="$(editor_find_cli "$EDITOR_CHOICE" || true)"
if [ -n "$EDITOR_CLI" ] && [ -f "$SSH_KEY" ]; then
  # VS Code, unlike Positron, does not ship Remote SSH; install it locally.
  if [ "$EDITOR_CHOICE" = "vscode" ] &&
    ! "$EDITOR_CLI" --list-extensions 2>/dev/null | grep -qix "ms-vscode-remote.remote-ssh"; then
    echo "📦 Installing the Remote - SSH extension in VS Code..."
    "$EDITOR_CLI" --install-extension ms-vscode-remote.remote-ssh >/dev/null 2>&1 ||
      echo "   ⚠️  Could not install it; install 'Remote - SSH' from the Extensions view"
  fi
  echo "Opening $EDITOR_LABEL with remote workspace..."
  if "$EDITOR_CLI" --remote ssh-remote+rate-design-platform "$OPEN_TARGET" 2>/dev/null; then
    echo "   ✅ $EDITOR_LABEL opened successfully"
    echo "   Extensions install on first connect; if any are missing, reload the window."
    echo "   Claude Code: open its sidebar icon and sign in once (per user)."
  else
    echo "   ⚠️  Could not open $EDITOR_LABEL remotely"
    echo "   You can manually connect in $EDITOR_LABEL to: ssh-remote+rate-design-platform"
    echo "   and open $OPEN_TARGET"
  fi
else
  echo ""
  echo "📋 To connect $EDITOR_LABEL manually:"
  echo ""
  echo "   In $EDITOR_LABEL, connect to: ssh-remote+rate-design-platform"
  echo "   then open $OPEN_TARGET"
  echo ""
  if [ -z "$EDITOR_CLI" ]; then
    case "$EDITOR_CHOICE" in
    vscode)
      echo "💡 Tip: install VS Code from https://code.visualstudio.com/download, or set"
      echo "   VSCODE_BIN to its launcher (…/Visual Studio Code.app/Contents/Resources/app/bin/code)."
      ;;
    positron)
      echo "💡 Tip: install Positron from https://positron.posit.co/download, or set"
      echo "   POSITRON_BIN to its launcher (…/Positron.app/Contents/Resources/app/bin/code)."
      ;;
    esac
    echo ""
  fi
fi
echo ""

# Install/refresh the SB Quarto preview extension (reports2) into the server-side
# Positron. Runs every login after the editor is launched, so the server exists on all
# but a user's very first login; the script is a no-op when already current or when
# reports2 is not cloned. Non-fatal.
if [ "$SSH_TEST_SUCCESS" = true ]; then
  INSTALL_EXT_SCRIPT="$SCRIPT_DIR/install-editor-extension.sh"
  if [ -f "$INSTALL_EXT_SCRIPT" ]; then
    echo "🧩 Checking the SB Quarto editor extension..."
    ssh -o BatchMode=yes rate-design-platform 'bash -s' <"$INSTALL_EXT_SCRIPT" ||
      echo "   ⚠️  Could not check the SB Quarto extension (non-fatal)"
    echo ""
  fi
fi

# Open interactive SSM session
echo "Opening interactive session..."
echo "   (Press Ctrl+D to exit)"
echo ""
aws ssm start-session \
  --target "$INSTANCE_ID" \
  --document-name "AWS-StartInteractiveCommand" \
  --parameters "{\"command\":[\"sudo -i -u $LINUX_USERNAME\"]}"
