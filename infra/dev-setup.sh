#!/usr/bin/env bash
set -euo pipefail

# Set up EC2 instance (run once by admin). Idempotent: safe to run multiple times.
# Run from repo root: infra/dev-setup.sh (or from infra: ./dev-setup.sh)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Use same profile/config as `just aws` (script runs in a new process, so we must load it here)
CONFIG_FILE="$REPO_ROOT/.secrets/aws-sso-config.sh"
if [ -f "$CONFIG_FILE" ]; then
  # shellcheck source=.secrets/aws-sso-config.sh
  . "$CONFIG_FILE"
fi

# When run via `just dev-setup`, `aws` already ran (Justfile dependency). When run
# directly, export_aws_creds below will prompt for SSO login if needed.

# Use same region as Terraform (infra/variables.tf default)
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-west-2}"

# Export credentials so Terraform (and child processes) see them; Terraform's
# provider doesn't use the same SSO cache as the CLI without this.
export_aws_creds() {
  eval "$(aws configure export-credentials --format env 2>/dev/null)"
}
if [ -z "${AWS_ACCESS_KEY_ID:-}" ]; then
  if ! export_aws_creds || [ -z "${AWS_ACCESS_KEY_ID:-}" ]; then
    echo "⚠️  Credentials not exported (SSO may be expired). Running 'aws sso login'..."
    aws sso login || true
    if ! export_aws_creds || [ -z "${AWS_ACCESS_KEY_ID:-}" ]; then
      echo "❌ Could not export AWS credentials for Terraform. Run 'just aws' to log in, then run 'just dev-setup' again." >&2
      exit 1
    fi
  fi
fi

echo "🚀 Setting up EC2 instance..."
echo

cd "$SCRIPT_DIR"

# Initialize Terraform if needed
if [ ! -d ".terraform" ]; then
  echo "📦 Initializing Terraform..."
  terraform init
  echo
fi

# Apply Terraform configuration
echo "🏗️  Applying Terraform configuration..."
terraform apply -auto-approve
echo

# Get instance information
INSTANCE_ID=$(terraform output -raw instance_id)
AVAILABILITY_ZONE=$(terraform output -raw availability_zone)
PUBLIC_IP=$(terraform output -raw instance_public_ip 2>/dev/null || echo "")

echo "⏳ Waiting for instance to be ready..."
aws ec2 wait instance-status-ok --instance-ids "$INSTANCE_ID"
echo "✅ Instance is ready"
echo

# Wait for SSM agent to be ready (no SSH keys needed - uses AWS SSO!)
echo "⏳ Waiting for SSM agent to be ready..."
for i in {1..30}; do
  if aws ssm describe-instance-information \
    --filters "Key=InstanceIds,Values=$INSTANCE_ID" \
    --query 'InstanceInformationList[0].PingStatus' \
    --output text 2>/dev/null | grep -q "Online"; then
    echo "✅ SSM agent is ready"
    break
  fi
  if [ $i -eq 30 ]; then
    echo "⚠️  SSM agent not ready yet, but continuing..."
  fi
  sleep 2
done
echo

# Connect via SSM and set up tools (no SSH keys needed!)
# Quarto .deb version (amd64). Keep in sync with QUARTO_VERSION in infra/user-data.sh.
QUARTO_VERSION="1.9.36"

echo "🔧 Installing just, uv, gh, AWS CLI, Quarto, LibreOffice, and setting up shared directories..."
SETUP_CMD_ID=$(aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name "AWS-RunShellScript" \
  --parameters 'commands=[
        "bash -c \"set -eu; apt-get update; if [ ! -x /usr/local/bin/just ]; then curl --proto =https --tlsv1.2 -sSf https://just.systems/install.sh | bash -s -- --to /usr/local/bin; fi; if [ ! -x /usr/local/bin/uv ]; then curl -LsSf https://astral.sh/uv/install.sh | sh && cp /root/.cargo/bin/uv /usr/local/bin/uv && chmod +x /usr/local/bin/uv; fi; if [ ! -f /etc/apt/sources.list.d/github-cli.list ]; then curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg | dd of=/usr/share/keyrings/githubcli-archive-keyring.gpg && chmod go+r /usr/share/keyrings/githubcli-archive-keyring.gpg && echo \\\"deb [arch=amd64 signed-by=/usr/share/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main\\\" > /etc/apt/sources.list.d/github-cli.list && apt-get update; fi; apt-get install -y gh; if ! command -v aws >/dev/null 2>&1; then apt-get install -y awscli; fi; if ! command -v quarto >/dev/null 2>&1; then curl -fsSL https://github.com/quarto-dev/quarto-cli/releases/download/v'"$QUARTO_VERSION"'/quarto-'"$QUARTO_VERSION"'-linux-amd64.deb -o /tmp/quarto.deb && (dpkg -i /tmp/quarto.deb || apt-get install -f -y) && rm -f /tmp/quarto.deb; fi; if ! command -v soffice >/dev/null 2>&1; then apt-get install -y --no-install-recommends libreoffice-writer fonts-liberation; fi; mkdir -p /data/home /data/shared; chmod 755 /data/home; chmod 777 /data/shared\""
    ]' \
  --query 'Command.CommandId' \
  --output text 2>/dev/null)

# Wait for setup command to complete
echo "   Waiting for tools installation to complete..."
for i in {1..60}; do
  STATUS=$(aws ssm get-command-invocation \
    --command-id "$SETUP_CMD_ID" \
    --instance-id "$INSTANCE_ID" \
    --query 'Status' \
    --output text 2>/dev/null || echo "InProgress")

  if [ "$STATUS" = "Success" ]; then
    echo "   ✅ Tools installed successfully"
    break
  elif [ "$STATUS" = "Failed" ]; then
    echo "   ⚠️  Tool installation had issues, but continuing..."
    break
  fi
  sleep 2
done

# Idle auto-stop (stops the instance after idle_minutes with no SSH/SSM sessions
# and low CPU). Pushed as a base64 script so it is the same
# install-idle-shutdown.sh that user-data.sh embeds; this is how an existing
# instance gets it, since Terraform ignores user-data changes on a live instance.
IDLE_MINUTES=$(terraform output -raw idle_minutes)
IDLE_CPU_THRESHOLD=$(terraform output -raw idle_cpu_threshold)
echo "💤 Installing idle auto-stop ($IDLE_MINUTES min with no sessions and CPU under $IDLE_CPU_THRESHOLD%)..."
IDLE_B64=$(base64 <"$SCRIPT_DIR/install-idle-shutdown.sh" | tr -d '\n')
IDLE_CMD_ID=$(aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name "AWS-RunShellScript" \
  --parameters "commands=[\"echo $IDLE_B64 | base64 -d | IDLE_MINUTES=$IDLE_MINUTES IDLE_CPU_THRESHOLD=$IDLE_CPU_THRESHOLD bash\"]" \
  --query 'Command.CommandId' \
  --output text 2>/dev/null || echo "")
IDLE_STATUS="unknown"
if [ -n "$IDLE_CMD_ID" ]; then
  for _ in {1..30}; do
    IDLE_STATUS=$(aws ssm get-command-invocation \
      --command-id "$IDLE_CMD_ID" \
      --instance-id "$INSTANCE_ID" \
      --query 'Status' \
      --output text 2>/dev/null || echo "InProgress")
    [ "$IDLE_STATUS" = "InProgress" ] || [ "$IDLE_STATUS" = "Pending" ] || break
    sleep 2
  done
fi
if [ "$IDLE_STATUS" = "Success" ]; then
  echo "   ✅ Idle auto-stop installed"
else
  echo "   ⚠️  Idle auto-stop install did not finish (status: $IDLE_STATUS); re-run 'just dev-setup' to retry"
fi
echo

# Ollama + local autocomplete model (used by Continue in Positron). Pushed as a
# base64 script so it is the same install-ollama.sh that user-data.sh embeds.
echo "🧠 Installing Ollama and the local autocomplete model (can take several minutes)..."
OLLAMA_B64=$(base64 <"$SCRIPT_DIR/install-ollama.sh" | tr -d '\n')
OLLAMA_CMD_ID=$(aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name "AWS-RunShellScript" \
  --parameters "commands=[\"echo $OLLAMA_B64 | base64 -d | bash\"]" \
  --query 'Command.CommandId' \
  --output text 2>/dev/null || echo "")
OLLAMA_STATUS="unknown"
if [ -n "$OLLAMA_CMD_ID" ]; then
  for _ in {1..450}; do
    OLLAMA_STATUS=$(aws ssm get-command-invocation \
      --command-id "$OLLAMA_CMD_ID" \
      --instance-id "$INSTANCE_ID" \
      --query 'Status' \
      --output text 2>/dev/null || echo "InProgress")
    [ "$OLLAMA_STATUS" = "InProgress" ] || [ "$OLLAMA_STATUS" = "Pending" ] || break
    sleep 2
  done
fi
if [ "$OLLAMA_STATUS" = "Success" ]; then
  echo "   ✅ Ollama installed"
else
  echo "   ⚠️  Ollama install did not finish (status: $OLLAMA_STATUS); re-run 'just dev-setup' to retry"
fi

# Playwright MCP (headless browser for Claude Code). Same base64-over-SSM push as
# Ollama, so an existing server gets the installer that user-data.sh embeds.
echo "🌐 Installing Node.js and the Playwright MCP server..."
PLAYWRIGHT_B64=$(base64 <"$SCRIPT_DIR/install-playwright-mcp.sh" | tr -d '\n')
PLAYWRIGHT_CMD_ID=$(aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name "AWS-RunShellScript" \
  --parameters "commands=[\"echo $PLAYWRIGHT_B64 | base64 -d | bash\"]" \
  --query 'Command.CommandId' \
  --output text 2>/dev/null || echo "")
PLAYWRIGHT_STATUS="unknown"
if [ -n "$PLAYWRIGHT_CMD_ID" ]; then
  for _ in {1..150}; do
    PLAYWRIGHT_STATUS=$(aws ssm get-command-invocation \
      --command-id "$PLAYWRIGHT_CMD_ID" \
      --instance-id "$INSTANCE_ID" \
      --query 'Status' \
      --output text 2>/dev/null || echo "InProgress")
    [ "$PLAYWRIGHT_STATUS" = "InProgress" ] || [ "$PLAYWRIGHT_STATUS" = "Pending" ] || break
    sleep 2
  done
fi
if [ "$PLAYWRIGHT_STATUS" = "Success" ]; then
  echo "   ✅ Playwright MCP installed (users get it registered on their next 'just dev-login')"
else
  echo "   ⚠️  Playwright MCP install did not finish (status: $PLAYWRIGHT_STATUS); re-run 'just dev-setup' to retry"
fi

echo "✅ Setup complete!"
echo
echo "Instance ID: $INSTANCE_ID"
echo "Public IP: $PUBLIC_IP"
echo "Availability Zone: $AVAILABILITY_ZONE"
echo
echo "Users can now connect with: just dev-login"
